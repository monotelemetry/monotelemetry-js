/**
 * Store events in a local database with `@duckdb/node-api`.
 * @packageDocumentation
 */

import type { Sink } from "./index.js";
import { setTimeout as delay } from "node:timers/promises";
import type { DuckDBConnection } from "@duckdb/node-api";
import {
  BatchSink,
  jsonArray,
  tableName,
  setupTable,
  type CreateOptions,
  schemaSQL,
  type DatabaseSinkOptions,
} from "./batch.js";
import { warn } from "./diagnostics.js";

/** Batch event records for a DuckDB table. New files need storage_compatibility_version v1.5.0 or later for VARIANT columns. */
export class DuckDBSink extends BatchSink implements Sink {
  readonly #target: string;

  /**
   * Set autoCreateTable to create a missing table before the sink is returned.
   * Existing tables keep their definitions. By default, the first write can fail
   * if the table is missing. Setup errors reject the promise.
   *
   * @example
   * ```ts
   * import type { DuckDBConnection } from "@duckdb/node-api";
   * import { DuckDBSink } from "@monotelemetry/node/duckdb";
   * async function recordUpload(connection: DuckDBConnection) {
   *   const sink = await DuckDBSink.create(connection, { autoCreateTable: true });
   *   await sink.shutdown();
   * }
   * ```
   */
  static async create(connection: DuckDBConnection, options: CreateOptions = {}): Promise<DuckDBSink> {
    const { autoCreateTable = false, ...settings } = options;
    const sink = new DuckDBSink(connection, settings);
    await setupTable(autoCreateTable, async () => {
      const target = sink.#target;
      const exists = async () => {
        try {
          (await connection.run(`SELECT * FROM ${target} LIMIT 0`)).closeSync();
          return true;
        } catch (error) {
          if (!(error instanceof Error) || !error.message.startsWith("Catalog Error:")) throw error;
          return false;
        }
      };
      if (await exists()) return;
      const ddl = await schemaSQL("duckdb", target);
      (await connection.run("BEGIN TRANSACTION")).closeSync();
      try {
        (await connection.run(ddl)).closeSync();
      } catch (error) {
        (await connection.run("ROLLBACK")).closeSync();
        if (!(error instanceof Error) || !/already exists|Catalog write-write conflict/.test(error.message))
          throw error;
        for (const wait of [0, 5, 10, 20, 40, 80, 160]) {
          if (wait) await delay(wait);
          if (await exists()) return;
        }
        throw error;
      }
      (await connection.run("COMMIT")).closeSync();
    });
    return sink;
  }

  /**
   * Use a caller-owned DuckDB connection. Drain the emitter before closing the client.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * import type { DuckDBConnection } from "@duckdb/node-api";
   * import { DuckDBSink } from "@monotelemetry/node/duckdb";
   * async function recordUpload(connection: DuckDBConnection) {
   *   const sink = new DuckDBSink(connection, { table: "events" });
   *   const app = mtel.createEmitter({ source: { service: "uploads" }, sink });
   *   app.event("file.uploaded", { size_bytes: 4096 });
   *   await app.shutdown();
   * }
   * ```
   */
  constructor(connection: DuckDBConnection, options: DatabaseSinkOptions = {}) {
    const { table = "events" } = options;
    const target = tableName(table, 3)
      .split(".")
      .map((part) => `"${part}"`)
      .join(".");
    const sql = `INSERT INTO ${target} (time, name, body, source, context)
      SELECT (value ->> 'time')::TIMESTAMP_NS, value ->> 'name',
             value -> 'body', value -> 'source', value -> 'context'
      FROM json_each(?)`;
    super(async (rows) => {
      try {
        const result = await connection.run(sql, [jsonArray(rows)]);
        result.closeSync();
      } catch (error) {
        if (!(error instanceof Error)) throw error;
        const message = error.message;
        if (!message.startsWith("Catalog Error: Table with name ") || !message.includes("does not exist")) {
          throw error;
        }
        warn("DuckDBSink batch write failed (table does not exist)", undefined, rows.length);
      }
    }, options);
    this.#target = target;
  }
}
