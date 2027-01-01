/**
 * Append events to an existing ScopeDB table through the scopedb client.
 * @packageDocumentation
 */

import type { AppendStream, AppendStreamBuilder, Client } from "scopedb";
import { batchSize, intervalMs, queueLimits, tableName, type DatabaseSinkOptions } from "./batch.js";
import { warn } from "./diagnostics.js";
import { currentDelivery, deliver } from "./runtime.js";
import type { Event, Sink } from "./index.js";

/** Batch event records for an existing ScopeDB table. */
export class ScopeDBSink implements Sink {
  readonly #builder: AppendStreamBuilder<"continue">;
  readonly #limits;
  readonly #streams = new Map<boolean, AppendStream<"continue">>();
  #shutdown?: Promise<void>;

  /**
   * Use a caller-owned ScopeDB client. Drain the emitter before closing the client.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * import type { Client } from "scopedb";
   * import { ScopeDBSink } from "@monotelemetry/node/scopedb";
   * async function recordUpload(client: Client) {
   *   const sink = new ScopeDBSink(client, { table: "events" });
   *   const app = mtel.createEmitter({ source: { service: "uploads" }, sink });
   *   app.event("file.uploaded", { size_bytes: 4096 });
   *   await app.shutdown();
   * }
   * ```
   */
  constructor(client: Client, options: DatabaseSinkOptions = {}) {
    const { table = "events" } = options;
    this.#limits = queueLimits(options);
    const [name, schema, database] = tableName(table, 3).split(".").reverse();
    this.#builder = client
      .table(name!, { database, schema })
      .appendStream({ failurePolicy: "continue" })
      .maxBatchRows(batchSize)
      .flushIntervalMs(intervalMs)
      .channelCapacity(this.#limits.maxQueueSize)
      .maxBufferedBytes(this.#limits.maxBufferedBytes)
      .attemptTimeoutMs(5000)
      .onBatchFailure(({ error, outcome }) => {
        const message =
          outcome === "failed" ? "ScopeDB rejected the batch" : "ScopeDB could not confirm the batch write";
        warn(message, error);
      });
  }

  /**
   * Submit a record to the append stream without blocking.
   *
   * @example
   * ```ts
   * import type { Client } from "scopedb";
   * import { ScopeDBSink } from "@monotelemetry/node/scopedb";
   * import * as mtel from "@monotelemetry/node";
   * async function append(client: Client, record: mtel.Event) {
   *   const sink = new ScopeDBSink(client);
   *   sink.emit(record);
   *   await sink.shutdown();
   * }
   * ```
   */
  emit(record: Event): void {
    if (this.#shutdown) {
      warn("ScopeDB dropped an event because the sink is closed");
      return;
    }
    try {
      const run = currentDelivery();
      const guarded = !!run;
      const row = {
        time: record.time,
        name: record.name,
        body: record.body,
        source: record.source,
        context: record.context,
      };
      let stream = this.#streams.get(guarded);
      const other = this.#streams.get(!guarded)?.stats();
      if (other?.pendingRows) {
        const pending = stream?.stats();
        if (other.pendingRows + (pending?.pendingRows ?? 0) >= this.#limits.maxQueueSize) {
          warn("ScopeDB dropped an event because its queue is full (row limit)");
          return;
        }
        const bytes = Buffer.byteLength(JSON.stringify(row)) + 1;
        if (other.pendingBytes + (pending?.pendingBytes ?? 0) + bytes > this.#limits.maxBufferedBytes) {
          warn("ScopeDB dropped an event because its queue is full (byte limit)");
          return;
        }
      }
      if (!stream) {
        stream = deliver(() => this.#builder.build(), run);
        this.#streams.set(guarded, stream);
      }
      if (!stream.trySend(row)) warn("ScopeDB dropped an event before sending it");
    } catch (error) {
      warn("ScopeDB failed to enqueue an event", error);
    }
  }

  async #finish(action: "flush" | "shutdown") {
    await Promise.all(
      Array.from(this.#streams.values(), async (stream) => {
        try {
          await stream[action]();
        } catch (error) {
          warn(`ScopeDB ${action} failed`, error);
        }
      }),
    );
  }

  /**
   * Wait for pending appends and keep the stream open.
   *
   * @example
   * ```ts
   * import type { Client } from "scopedb";
   * import { ScopeDBSink } from "@monotelemetry/node/scopedb";
   * import * as mtel from "@monotelemetry/node";
   * async function append(client: Client, record: mtel.Event) {
   *   const sink = new ScopeDBSink(client);
   *   sink.emit(record);
   *   await sink.flush();
   *   await sink.shutdown();
   * }
   * ```
   */
  flush(): Promise<void> {
    return this.#shutdown ?? this.#finish("flush");
  }

  /**
   * Drain and close the append stream before releasing the client.
   *
   * @example
   * ```ts
   * import type { Client } from "scopedb";
   * import { ScopeDBSink } from "@monotelemetry/node/scopedb";
   * import * as mtel from "@monotelemetry/node";
   * async function append(client: Client, record: mtel.Event) {
   *   const sink = new ScopeDBSink(client);
   *   sink.emit(record);
   *   await sink.shutdown();
   * }
   * ```
   */
  shutdown(): Promise<void> {
    return (this.#shutdown ??= this.#finish("shutdown"));
  }
}
