/**
 * Send event batches through a pg client or pool.
 * @packageDocumentation
 */

import { setTimeout as delay } from "node:timers/promises";
import type { Client, Pool } from "pg";
import { BatchSink, jsonArray, tableName, type DatabaseSinkOptions } from "./batch.js";
import { warn } from "./diagnostics.js";

const failures = new Map([
  ["40001", "serialization failure after retries, SQLSTATE 40001"],
  ["40P01", "deadlock after retries, SQLSTATE 40P01"],
  ["42501", "permission denied"],
  ["42703", "column does not exist"],
  ["42P01", "table does not exist"],
]);

/** Batch event records for an existing PostgreSQL table. */
export class PostgresSink extends BatchSink {
  /**
   * Use a caller-owned PostgreSQL pool. Drain the emitter before closing the client.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * import type { Pool } from "pg";
   * import { PostgresSink } from "@monotelemetry/node/postgres";
   * async function recordUpload(pool: Pool) {
   *   const sink = new PostgresSink(pool, { table: "events" });
   *   const app = mtel.createEmitter({ source: { service: "uploads" }, sink });
   *   app.event("file.uploaded", { size_bytes: 4096 });
   *   await app.shutdown();
   * }
   * ```
   */
  constructor(client: Client | Pool, options: DatabaseSinkOptions = {}) {
    const { table = "events" } = options;
    const parts = tableName(table, 2).split(".");
    if (parts.some((part) => part.length > 63)) throw new TypeError("PostgreSQL identifier too long");
    const target = parts.map((part) => `"${part}"`).join(".");
    const sql = `INSERT INTO ${target} (time, name, body, source, context)
      SELECT * FROM jsonb_to_recordset($1::jsonb) AS e(
        time timestamptz, name text, body jsonb, source jsonb, context jsonb)`;
    super(
      async (rows) => {
        const data = jsonArray(rows);
        for (const wait of [50, 200, 0]) {
          try {
            const result = await client.query(sql, [data]);
            if (result.rowCount !== rows.length) {
              warn("PostgresSink batch write failed (unexpected row count)", undefined, rows.length);
            }
            return;
          } catch (error) {
            const code = (error as { code?: string } | null)?.code;
            if (wait && (code === "40001" || code === "40P01")) {
              await delay(wait);
              continue;
            }
            const reason = failures.get(code ?? "");
            if (!reason) throw error;
            warn(`PostgresSink batch write failed (${reason})`, undefined, rows.length);
            return;
          }
        }
      },
      options,
      (row) =>
        row.includes("\\u0000") && row.replaceAll("\\\\", "").includes("\\u0000")
          ? "NUL in JSON string"
          : undefined,
    );
  }
}
