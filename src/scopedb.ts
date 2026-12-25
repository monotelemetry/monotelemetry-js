import type { AppendStream, AppendStreamBuilder, Client } from "scopedb";
import {
  batchSize,
  intervalMs,
  maxQueueSize,
  maxBufferedBytes,
  tableName,
  type SinkOptions,
} from "./batch.js";
import { deliver } from "./trace.js";
import type { Event, Sink } from "./index.js";

export class ScopeDBSink implements Sink {
  readonly #builder: AppendStreamBuilder<"continue">;
  #stream?: AppendStream<"continue">;
  #shutdown?: Promise<void>;

  constructor(client: Client, { table = "events" }: SinkOptions = {}) {
    const [name, schema, database] = tableName(table, 3).split(".").reverse();
    this.#builder = client
      .table(name!, { database, schema })
      .appendStream({ failurePolicy: "continue" })
      .maxBatchRows(batchSize)
      .flushIntervalMs(intervalMs)
      .channelCapacity(maxQueueSize)
      .maxBufferedBytes(maxBufferedBytes)
      .attemptTimeoutMs(5000);
  }

  emit(record: Event): void {
    if (!this.#shutdown) {
      this.#stream ??= deliver(() => this.#builder.build());
      this.#stream.trySend({
        time: record.time,
        name: record.name,
        body: record.body,
        source: record.source,
        context: record.context,
      });
    }
  }

  async #finish(action: "flush" | "shutdown") {
    if (!this.#stream) return;
    let report;
    try {
      report = await this.#stream[action]();
    } catch {
      throw new Error("ScopeDBSink write failed");
    }
    if (report.outcome !== "succeeded") {
      throw new Error(
        `ScopeDBSink write failed (${report.failedRows} failed, ${report.ambiguousRows} ambiguous, ${report.droppedRows} dropped)`,
      );
    }
  }

  flush(): Promise<void> {
    return this.#shutdown ?? this.#finish("flush");
  }

  shutdown(): Promise<void> {
    return (this.#shutdown ??= this.#finish("shutdown"));
  }
}
