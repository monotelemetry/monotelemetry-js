import type { AppendStream, AppendStreamBuilder, Client } from "scopedb";
import {
  batchSize,
  intervalMs,
  queueLimits,
  tableName,
  type SinkOptions,
} from "./batch.js";
import { warn } from "./diagnostics.js";
import { deliver } from "./runtime.js";
import type { Event, Sink } from "./index.js";

export class ScopeDBSink implements Sink {
  readonly #builder: AppendStreamBuilder<"continue">;
  #stream?: AppendStream<"continue">;
  #shutdown?: Promise<void>;

  constructor(client: Client, { table = "events", ...options }: SinkOptions = {}) {
    const { maxQueueSize, maxBufferedBytes } = queueLimits(options);
    const [name, schema, database] = tableName(table, 3).split(".").reverse();
    this.#builder = client
      .table(name!, { database, schema })
      .appendStream({ failurePolicy: "continue" })
      .maxBatchRows(batchSize)
      .flushIntervalMs(intervalMs)
      .channelCapacity(maxQueueSize)
      .maxBufferedBytes(maxBufferedBytes)
      .attemptTimeoutMs(5000)
      .onBatchFailure(({ error, outcome }) => {
        const message =
          outcome === "failed" ? "ScopeDB rejected the batch" : "ScopeDB could not confirm the batch write";
        warn(message, error);
      });
  }

  emit(record: Event): void {
    if (this.#shutdown) {
      warn("ScopeDB dropped an event because the sink is closed");
      return;
    }
    try {
      this.#stream ??= deliver(() => this.#builder.build());
      const accepted = this.#stream.trySend({
        time: record.time,
        name: record.name,
        body: record.body,
        source: record.source,
        context: record.context,
      });
      if (!accepted) warn("ScopeDB dropped an event before sending it");
    } catch (error) {
      warn("ScopeDB failed to enqueue an event", error);
    }
  }

  async #finish(action: "flush" | "shutdown") {
    if (!this.#stream) return;
    try {
      await this.#stream[action]();
    } catch (error) {
      warn(`ScopeDB ${action} failed`, error);
    }
  }

  flush(): Promise<void> {
    return this.#shutdown ?? this.#finish("flush");
  }

  shutdown(): Promise<void> {
    return (this.#shutdown ??= this.#finish("shutdown"));
  }
}
