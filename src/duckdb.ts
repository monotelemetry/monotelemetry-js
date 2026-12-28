/**
 * Store events in a local database with `@duckdb/node-api`.
 * @packageDocumentation
 */

import type { DuckDBConnection } from "@duckdb/node-api";
import { BatchSink, jsonArray, tableName, type SinkOptions } from "./batch.js";

/** Batch event records for an existing DuckDB table. */
export class DuckDBSink extends BatchSink {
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
  constructor(connection: DuckDBConnection, { table = "events", ...options }: SinkOptions = {}) {
    const target = tableName(table, 3)
      .split(".")
      .map((part) => `"${part}"`)
      .join(".");
    const sql = `INSERT INTO ${target} (time, name, body, source, context)
      SELECT (value ->> 'time')::TIMESTAMP_NS, value ->> 'name',
             value -> 'body', value -> 'source', value -> 'context'
      FROM json_each(?)`;
    super(async (rows) => {
      const result = await connection.run(sql, [jsonArray(rows)]);
      result.closeSync();
    }, options);
  }
}
