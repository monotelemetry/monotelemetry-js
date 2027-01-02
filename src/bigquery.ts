/**
 * Send event batches to a BigQuery table with `@google-cloud/bigquery`.
 * @packageDocumentation
 */

import type { Sink } from "./index.js";
import type { Table } from "@google-cloud/bigquery";
import { BatchSink, setupTable, type TableOptions, type QueueOptions } from "./batch.js";
import { warn } from "./diagnostics.js";

/** Batch event records for a BigQuery table. */
export class BigQuerySink extends BatchSink implements Sink {
  /**
   * Set autoCreateTable to create a missing table before the sink is returned.
   * Existing tables keep their definitions. By default, the first write can fail
   * if the table is missing. Setup errors reject the promise.
   *
   * @example
   * ```ts
   * import type { Table } from "@google-cloud/bigquery";
   * import { BigQuerySink } from "@monotelemetry/node/bigquery";
   * async function recordUpload(table: Table) {
   *   const sink = await BigQuerySink.create(table, { autoCreateTable: true });
   *   await sink.shutdown();
   * }
   * ```
   */
  static async create(table: Table, options: TableOptions = {}): Promise<BigQuerySink> {
    const { autoCreateTable = false, ...settings } = options;
    const sink = new BigQuerySink(table, settings);
    await setupTable(autoCreateTable, async () => {
      try {
        await table.create({
          description: "One row per MonoTelemetry event",
          schema: {
            fields: [
              { name: "time", type: "TIMESTAMP", mode: "REQUIRED" },
              { name: "name", type: "STRING", mode: "REQUIRED" },
              ...["body", "source", "context"].map((name) => ({ name, type: "JSON", mode: "REQUIRED" })),
            ],
          },
          timePartitioning: { type: "DAY", field: "time" },
          clustering: { fields: ["name"] },
        });
      } catch (error) {
        if ((error as { code?: number })?.code !== 409) throw error;
      }
    });
    return sink;
  }

  /**
   * Use a caller-owned BigQuery table. Drain the emitter before closing the client.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * import type { Table } from "@google-cloud/bigquery";
   * import { BigQuerySink } from "@monotelemetry/node/bigquery";
   * async function recordUpload(table: Table) {
   *   const sink = new BigQuerySink(table, { maxQueueSize: 1024 });
   *   const app = mtel.createEmitter({ source: { service: "uploads" }, sink });
   *   app.event("file.uploaded", { size_bytes: 4096 });
   *   await app.shutdown();
   * }
   * ```
   */
  constructor(table: Table, options: QueueOptions = {}) {
    async function insert(batch: Record<string, string>[]) {
      try {
        await table.insert(batch, { partialRetries: 0 });
      } catch (error) {
        if (!(error instanceof Error) || error.name !== "PartialFailureError") throw error;
        warn("BigQuerySink batch write failed (some rows were rejected)", undefined, batch.length);
      }
    }
    super(async (rows) => {
      let batch: Record<string, string>[] = [];
      let bytes = 0;
      for (const data of rows) {
        const event = JSON.parse(data);
        const row = {
          time: event.time.replace(/(\.\d{6})\d+/, "$1"),
          name: event.name,
          body: JSON.stringify(event.body),
          source: JSON.stringify(event.source),
          context: JSON.stringify(event.context),
        };
        const size = Buffer.byteLength(JSON.stringify(row)) + 128;
        if (size > 9_500_000) {
          warn("BigQuerySink dropped an oversized event (row limit)");
          continue;
        }
        if (bytes + size > 9_500_000) {
          await insert(batch);
          batch = [];
          bytes = 0;
        }
        batch.push(row);
        bytes += size;
      }
      if (batch.length) await insert(batch);
    }, options);
  }
}
