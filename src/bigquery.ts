import type { Table } from "@google-cloud/bigquery";
import { BatchSink, type QueueOptions } from "./batch.js";

export class BigQuerySink extends BatchSink {
  constructor(table: Table, options: QueueOptions = {}) {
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
        if (size > 9_500_000) throw new RangeError("BigQuery row too large");
        if (bytes + size > 9_500_000) {
          await table.insert(batch, { partialRetries: 0 });
          batch = [];
          bytes = 0;
        }
        batch.push(row);
        bytes += size;
      }
      await table.insert(batch, { partialRetries: 0 });
    }, options);
  }
}
