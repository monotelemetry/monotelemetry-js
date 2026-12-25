import type { Client, Pool } from "pg";
import { BatchSink, jsonArray, tableName, type SinkOptions } from "./batch.js";

export class PostgresSink extends BatchSink {
  constructor(client: Client | Pool, { table = "events" }: SinkOptions = {}) {
    const parts = tableName(table, 2).split(".");
    if (parts.some((part) => part.length > 63))
      throw new TypeError("PostgreSQL identifier too long");
    const target = parts.map((part) => `"${part}"`).join(".");
    const sql = `INSERT INTO ${target} (time, name, body, source, context)
      SELECT * FROM jsonb_to_recordset($1::jsonb) AS e(
        time timestamptz, name text, body jsonb, source jsonb, context jsonb)`;
    super(
      async (rows) => {
        const result = await client.query(sql, [jsonArray(rows)]);
        if (result.rowCount !== rows.length)
          throw new Error("PostgreSQL did not insert the full batch");
      },
      (row) => !row.includes("\\u0000") || !row.replaceAll("\\\\", "").includes("\\u0000"),
    );
  }
}
