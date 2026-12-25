import type { AppendStream, Client } from "scopedb";
import {
  batchSize,
  intervalMs,
  maxQueueSize,
  maxBufferedBytes,
  tableName,
  type SinkOptions,
} from "./batch.js";
import { deliver } from "./context.js";
import type { Event, Sink } from "./index.js";

export class ScopeDBSink implements Sink {
  readonly #stream: AppendStream<"continue">;
  #shutdown?: Promise<void>;

  static async connect(
    endpoint: string | URL,
    { apiKey, ...options }: SinkOptions & { apiKey?: string } = {},
  ) {
    const { Client } = await import("scopedb");
    const client = new Client(endpoint, {
      apiKey,
      fetch: (input, init) => deliver(() => fetch(input, init)),
    });
    return new ScopeDBSink(client, options);
  }

  constructor(client: Client, { table = "events" }: SinkOptions = {}) {
    const [name, schema, database] = tableName(table, 3).split(".").reverse();
    this.#stream = deliver(() =>
      client
        .table(name!, { database, schema })
        .appendStream({ failurePolicy: "continue" })
        .maxBatchRows(batchSize)
        .flushIntervalMs(intervalMs)
        .channelCapacity(maxQueueSize)
        .maxBufferedBytes(maxBufferedBytes)
        .attemptTimeoutMs(5000)
        .build(),
    );
  }

  emit(record: Event): void {
    if (!this.#shutdown) {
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
