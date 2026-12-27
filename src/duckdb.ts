import type { DuckDBConnection } from "@duckdb/node-api";
import { BatchSink, jsonArray, tableName, type SinkOptions } from "./batch.js";

export class DuckDBSink extends BatchSink {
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
