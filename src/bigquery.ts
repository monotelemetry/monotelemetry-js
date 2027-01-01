/**
 * Send event batches to an existing BigQuery table with `@google-cloud/bigquery`.
 * @packageDocumentation
 */

import type { Table } from "@google-cloud/bigquery";
import { BatchSink, type QueueOptions } from "./batch.js";
import { warn } from "./diagnostics.js";

/** Batch event records for an existing BigQuery table. */
export class BigQuerySink extends BatchSink {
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
