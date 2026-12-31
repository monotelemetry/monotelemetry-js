import { warn } from "./diagnostics.js";
import { currentDelivery, deliver, type Delivery, immediateEncoders } from "./runtime.js";
import type { Event, Sink } from "./index.js";

export interface QueueOptions {
  /** Maximum queued events. Defaults to 8,192. */
  maxQueueSize?: number;
  /** Maximum buffered bytes. Defaults to 16 MiB. */
  maxBufferedBytes?: number;
}

export function queueLimits({ maxQueueSize = 8192, maxBufferedBytes = 16 * 1024 * 1024 }: QueueOptions) {
  if (!Number.isSafeInteger(maxQueueSize) || maxQueueSize <= 0)
    throw new RangeError("maxQueueSize must be a positive integer");
  if (!Number.isSafeInteger(maxBufferedBytes) || maxBufferedBytes <= 0)
    throw new RangeError("maxBufferedBytes must be a positive integer");
  return { maxQueueSize, maxBufferedBytes };
}

/** Destination table and positive queue limits for a database sink. */
export interface SinkOptions extends QueueOptions {
  /** Existing destination table. Defaults to events. */
  table?: string;
}

export function tableName(table: string, maxParts: number): string {
  const parts = table.split(".");
  if (parts.length > maxParts || parts.some((part) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(part))) {
    throw new TypeError("Invalid table name");
  }
  return table;
}

export function jsonArray(rows: string[]): string {
  return `[${rows.join(",")}]`;
}

export const batchSize = 256;
export const intervalMs = 200;

export class BatchSink implements Sink {
  static {
    immediateEncoders.add(this.prototype.emit);
  }

  readonly #write;
  readonly #validate;
  readonly #limits;
  #batch: string[] = [];
  #batchBytes = 0;
  #delivery?: Delivery;
  #pendingBytes = 0;
  #pending = 0;
  #timer?: NodeJS.Timeout;
  #writes = Promise.resolve();
  #shutdown?: Promise<void>;

  protected constructor(
    write: (rows: string[]) => Promise<void>,
    options: QueueOptions = {},
    validate?: (row: string) => string | undefined,
  ) {
    this.#limits = queueLimits(options);
    this.#validate = validate;
    this.#write = write;
  }

  #snapshot(record: Event, wait: boolean) {
    if (this.#shutdown) {
      warn(`${this.constructor.name} dropped an event because the sink is closed`);
      return;
    }
    if (!wait && this.#pending >= this.#limits.maxQueueSize) {
      warn(`${this.constructor.name} dropped an event because its queue is full (row limit)`);
      return;
    }
    let row, bytes;
    try {
      row = JSON.stringify({
        time: record.time,
        name: record.name,
        body: record.body,
        source: record.source,
        context: record.context,
      });
      bytes = Buffer.byteLength(row) + 1;
      if (bytes > this.#limits.maxBufferedBytes) {
        warn(`${this.constructor.name} dropped an oversized event (byte limit)`);
        return;
      }
      const reason = this.#validate?.(row);
      if (reason) {
        warn(`${this.constructor.name} dropped an invalid event (${reason})`);
        return;
      }
    } catch {
      warn(`${this.constructor.name} dropped an event because JSON encoding failed`);
      return;
    }
    return { row, bytes };
  }

  #full(bytes: number) {
    return (
      this.#pending >= this.#limits.maxQueueSize || this.#pendingBytes + bytes > this.#limits.maxBufferedBytes
    );
  }

  /**
   * Queue a record immediately. Full queues drop new records.
   *
   * @example
   * ```ts
   * import type { Pool } from "pg";
   * import { PostgresSink } from "@monotelemetry/node/postgres";
   * import * as mtel from "@monotelemetry/node";
   * async function write(pool: Pool, record: mtel.Event) {
   *   const sink = new PostgresSink(pool);
   *   sink.emit(record);
   *   await sink.shutdown();
   * }
   * ```
   */
  emit(record: Event): void {
    const item = this.#snapshot(record, false);
    if (!item) return;
    if (this.#full(item.bytes)) {
      warn(`${this.constructor.name} dropped an event because its queue is full (byte limit)`);
      return;
    }
    this.#enqueue(item);
  }

  /**
   * Wait for queue space before enqueueing. Use flush to wait for delivery.
   *
   * @example
   * ```ts
   * import type { Pool } from "pg";
   * import { PostgresSink } from "@monotelemetry/node/postgres";
   * import * as mtel from "@monotelemetry/node";
   * async function write(pool: Pool, record: mtel.Event) {
   *   const sink = new PostgresSink(pool);
   *   await sink.emitAsync(record);
   *   await sink.shutdown();
   * }
   * ```
   */
  async emitAsync(record: Event): Promise<void> {
    const item = this.#snapshot(record, true);
    if (!item) return;
    while (this.#full(item.bytes)) {
      if (this.#batch.length) this.#dispatch();
      await this.#writes;
      if (this.#shutdown) {
        warn(`${this.constructor.name} dropped an event because the sink is closed`);
        return;
      }
    }
    this.#enqueue(item);
  }

  #enqueue({ row, bytes }: { row: string; bytes: number }) {
    const run = currentDelivery();
    if (this.#batch.length && this.#delivery !== run) this.#dispatch();
    this.#delivery = run;
    this.#batch.push(row);
    this.#batchBytes += bytes;
    this.#pendingBytes += bytes;
    this.#pending++;
    if (this.#batch.length >= batchSize || this.#pending >= this.#limits.maxQueueSize) {
      this.#dispatch();
    } else if (!this.#timer) {
      this.#timer = setTimeout(() => this.#dispatch(), intervalMs);
    }
  }

  #dispatch() {
    clearTimeout(this.#timer);
    this.#timer = undefined;
    const batch = this.#batch;
    const run = this.#delivery;
    const bytes = this.#batchBytes;
    this.#batch = [];
    this.#batchBytes = 0;
    this.#writes = this.#writes.then(async () => {
      try {
        await deliver(() => this.#write(batch), run);
      } catch (error) {
        warn(`${this.constructor.name} batch write failed`, error, batch.length);
      } finally {
        this.#pending -= batch.length;
        this.#pendingBytes -= bytes;
      }
    });
  }

  /**
   * Wait for pending batches while keeping the sink open.
   *
   * @example
   * ```ts
   * import type { Pool } from "pg";
   * import { PostgresSink } from "@monotelemetry/node/postgres";
   * import * as mtel from "@monotelemetry/node";
   * async function write(pool: Pool, record: mtel.Event) {
   *   const sink = new PostgresSink(pool);
   *   sink.emit(record);
   *   await sink.flush();
   *   await sink.shutdown();
   * }
   * ```
   */
  async flush(): Promise<void> {
    if (this.#shutdown) return this.#shutdown;
    if (this.#batch.length) this.#dispatch();
    let timer: NodeJS.Timeout | undefined;
    try {
      await Promise.race([
        this.#writes,
        new Promise<void>((resolve) => {
          timer = setTimeout(() => {
            warn(`${this.constructor.name} timed out waiting for pending writes`);
            resolve();
          }, 30_000);
        }),
      ]);
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * Stop accepting records and drain batches before closing the client.
   *
   * @example
   * ```ts
   * import type { Pool } from "pg";
   * import { PostgresSink } from "@monotelemetry/node/postgres";
   * import * as mtel from "@monotelemetry/node";
   * async function write(pool: Pool, record: mtel.Event) {
   *   const sink = new PostgresSink(pool);
   *   sink.emit(record);
   *   await sink.shutdown();
   * }
   * ```
   */
  shutdown(): Promise<void> {
    return (this.#shutdown ??= this.flush());
  }
}
