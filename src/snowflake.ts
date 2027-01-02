/**
 * Store events using an open snowflake-sdk connection.
 * @packageDocumentation
 */

import type { Sink } from "./index.js";
import type { Connection } from "snowflake-sdk";
import {
  BatchSink,
  jsonArray,
  tableName,
  setupTable,
  type CreateOptions,
  schemaSQL,
  type DatabaseSinkOptions,
} from "./batch.js";

const sqlText = `INSERT INTO IDENTIFIER(?) (time, name, body, source, context)
SELECT TO_TIMESTAMP_NTZ(value:time::VARCHAR, 'YYYY-MM-DD"T"HH24:MI:SS.FF9"Z"'),
       value:name::VARCHAR, value:body, value:source, value:context
FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?)))`;

/** Batch event records for a Snowflake table. */
export class SnowflakeSink extends BatchSink implements Sink {
  readonly #target: string;

  /**
   * Set autoCreateTable to create a missing table before the sink is returned.
   * Existing tables keep their definitions. By default, the first write can fail
   * if the table is missing. Setup errors reject the promise.
   *
   * @example
   * ```ts
   * import type { Connection } from "snowflake-sdk";
   * import { SnowflakeSink } from "@monotelemetry/node/snowflake";
   * async function recordUpload(connection: Connection) {
   *   const sink = await SnowflakeSink.create(connection, { autoCreateTable: true });
   *   await sink.shutdown();
   * }
   * ```
   */
  static async create(connection: Connection, options: CreateOptions = {}): Promise<SnowflakeSink> {
    const { autoCreateTable = false, ...settings } = options;
    const sink = new SnowflakeSink(connection, settings);
    await setupTable(autoCreateTable, async () => {
      const ddl = await schemaSQL("snowflake", "IDENTIFIER(?)");
      await new Promise<void>((resolve, reject) => {
        connection.execute({
          sqlText: ddl.replace("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS "),
          binds: [sink.#target],
          complete(error) {
            if (error) reject(error);
            else resolve();
          },
        });
      });
    });
    return sink;
  }

  /**
   * Use a caller-owned Snowflake connection. Drain the emitter before closing the client.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * import type { Connection } from "snowflake-sdk";
   * import { SnowflakeSink } from "@monotelemetry/node/snowflake";
   * async function recordUpload(connection: Connection) {
   *   const sink = new SnowflakeSink(connection, { table: "events" });
   *   const app = mtel.createEmitter({ source: { service: "uploads" }, sink });
   *   app.event("file.uploaded", { size_bytes: 4096 });
   *   await app.shutdown();
   * }
   * ```
   */
  constructor(connection: Connection, options: DatabaseSinkOptions = {}) {
    const { table = "events" } = options;
    const target = tableName(table, 3);
    super(async (rows) => {
      await new Promise<void>((resolve, reject) => {
        connection.execute({
          sqlText,
          binds: [target, jsonArray(rows)],
          streamResult: true,
          complete(error) {
            if (error) reject(error);
            else resolve();
          },
        });
      });
    }, options);
    this.#target = target;
  }
}
