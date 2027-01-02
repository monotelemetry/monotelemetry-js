/**
 * Append events to a ScopeDB table through the scopedb client.
 * @packageDocumentation
 */

import { readFile } from "node:fs/promises";
import type { ScopeDBError, AppendStream, AppendStreamBuilder, Client, Table } from "scopedb";
import {
  batchSize,
  intervalMs,
  queueLimits,
  tableName,
  setupTable,
  type CreateOptions,
  type DatabaseSinkOptions,
} from "./batch.js";
import { warn } from "./diagnostics.js";
import { encode } from "./sinks.js";
import { deliver, delivery, immediateEncoders } from "./runtime.js";
import type { Event, Sink } from "./index.js";

/** Batch event records for a ScopeDB table. */
export class ScopeDBSink implements Sink {
  static {
    immediateEncoders.add(this.prototype.emit);
  }

  readonly #name: string;
  readonly #table: Table;
  readonly #builder: AppendStreamBuilder<"continue">;
  readonly #limits;
  readonly #streams = new Map<boolean, AppendStream<"continue">>();
  #shutdown?: Promise<void>;

  /**
   * Set autoCreateTable to create a missing table before the sink is returned.
   * Existing tables keep their definitions. By default, the first write can fail
   * if the table is missing. Setup errors reject the promise.
   *
   * @example
   * ```ts
   * import type { Client } from "scopedb";
   * import { ScopeDBSink } from "@monotelemetry/node/scopedb";
   * async function recordUpload(client: Client) {
   *   const sink = await ScopeDBSink.create(client, { autoCreateTable: true });
   *   await sink.shutdown();
   * }
   * ```
   */
  static async create(client: Client, options: CreateOptions = {}): Promise<ScopeDBSink> {
    const { autoCreateTable = false, ...settings } = options;
    const sink = new ScopeDBSink(client, settings);
    await setupTable(autoCreateTable, async () => {
      const name = sink.#name;
      const catalog = sink.#table.catalog();
      const path = `${__dirname}/../schemas/scopedb/catalog.json`;
      const definition = { ...JSON.parse(await readFile(path, "utf8")), name };
      for (let attempt = 0; ; attempt++) {
        try {
          await catalog.get();
          return;
        } catch (error) {
          const failure = error as ScopeDBError;
          if (failure?.httpStatus !== 404 || failure.code !== "not_found") throw error;
        }
        if (attempt === 3) throw new Error("ScopeDB catalog changed during table creation");
        const plan = await catalog.apply(definition, { dryRun: true });
        if (plan.before !== null) return;
        if (plan.destructive !== false || plan.after?.name !== name || !plan.version) {
          throw new Error("Unexpected ScopeDB table creation plan");
        }
        try {
          await catalog.apply(definition, { expectedVersion: plan.version });
          return;
        } catch (error) {
          const failure = error as ScopeDBError;
          if (
            failure?.httpStatus !== 412 ||
            failure.code !== "precondition_failed" ||
            failure.catalogOutcome !== "rejected"
          ) {
            throw error;
          }
        }
      }
    });
    return sink;
  }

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
    this.#name = name!;
    this.#table = client.table(this.#name, { database, schema });
    this.#builder = this.#table
      .appendStream({ failurePolicy: "continue" })
      .maxBatchRows(Math.min(batchSize, this.#limits.maxQueueSize))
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
      const run = delivery.getStore();
      const guarded = !!run;
      let stream = this.#streams.get(guarded);
      const pending = stream?.stats();
      const other = this.#streams.get(!guarded)?.stats();
      if ((other?.pendingRows ?? 0) + (pending?.pendingRows ?? 0) >= this.#limits.maxQueueSize) {
        warn("ScopeDB dropped an event because its queue is full (row limit)");
        return;
      }
      const row = encode(
        {
          time: record.time,
          name: record.name,
          body: record.body,
          source: record.source,
          context: record.context,
        },
        "ScopeDB",
      );
      if (other?.pendingRows) {
        const bytes = Buffer.byteLength(row) + 1;
        if (other.pendingBytes + (pending?.pendingBytes ?? 0) + bytes > this.#limits.maxBufferedBytes) {
          warn("ScopeDB dropped an event because its queue is full (byte limit)");
          return;
        }
      }
      if (!stream) {
        stream = deliver(() => this.#builder.build(), run);
        this.#streams.set(guarded, stream);
      }
      if (!stream.trySend(JSON.parse(row))) warn("ScopeDB dropped an event before sending it");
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
