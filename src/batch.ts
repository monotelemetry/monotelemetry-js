import { readFile } from "node:fs/promises";
import { encode } from "./sinks.js";
import { warn } from "./diagnostics.js";
import { deliver, delivery, type Delivery, immediateEncoders } from "./runtime.js";
import type { Event, Sink } from "./index.js";

/** @inline */
export interface QueueOptions {
  /** Positive integer limit on events waiting or being written. Defaults to 8,192. */
  maxQueueSize?: number;
  /** Positive integer limit on buffered bytes. Defaults to 16 MiB. */
  maxBufferedBytes?: number;
}

/** @inline */
export interface TableOptions extends QueueOptions {
  /** Create a missing table before returning the sink. Defaults to false. */
  autoCreateTable?: boolean;
}

export function queueLimits(options: QueueOptions) {
  if ("autoCreateTable" in options && options.autoCreateTable) {
    throw new TypeError("Use the async create() factory with autoCreateTable");
  }
  const { maxQueueSize = 8192, maxBufferedBytes = 16 * 1024 * 1024 } = options;
  if (!Number.isSafeInteger(maxQueueSize) || maxQueueSize <= 0)
    throw new RangeError("maxQueueSize must be a positive integer");
  if (!Number.isSafeInteger(maxBufferedBytes) || maxBufferedBytes <= 0)
    throw new RangeError("maxBufferedBytes must be a positive integer");
  return { maxQueueSize, maxBufferedBytes };
}

/** @inline */
export interface DatabaseSinkOptions extends QueueOptions {
  /** Destination table. Defaults to events. */
  table?: string;
}

/** @inline */
export interface CreateOptions extends TableOptions {
  /** Destination table. Defaults to events. */
  table?: string;
}

export function tableName(table: string, maxParts: number): string {
  const parts = table.split(".");
  if (parts.length > maxParts || parts.some((part) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(part))) {
    throw new TypeError("Invalid table name");
  }
  return table;
}

export async function setupTable(enabled: boolean, create: () => Promise<void>) {
  if (typeof enabled !== "boolean") throw new TypeError("autoCreateTable must be a boolean");
  if (enabled) await deliver(create, delivery.getStore());
}

export async function schemaSQL(database: string, target: string) {
  const sql = await readFile(`${__dirname}/../schemas/${database}/schema.sql`, "utf8");
  return sql.replaceAll("events", target);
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

  /**
   * Queue a record immediately. Full queues drop new records.
   *
   * @example
   * ```ts
   * import type { Event, Sink } from "@monotelemetry/node";
   * function enqueue(sink: Sink, record: Event) {
   *   return sink.emit(record);
   * }
   * ```
   */
  emit(record: Event): void {
    if (this.#shutdown) {
      warn(`${this.constructor.name} dropped an event because the sink is closed`);
      return;
    }
    if (this.#pending >= this.#limits.maxQueueSize) {
      warn(`${this.constructor.name} dropped an event because its queue is full (row limit)`);
      return;
    }
    let row, bytes;
    try {
      row = encode(
        {
          time: record.time,
          name: record.name,
          body: record.body,
          source: record.source,
          context: record.context,
        },
        this.constructor.name,
      );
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
    if (this.#pendingBytes + bytes > this.#limits.maxBufferedBytes) {
      warn(`${this.constructor.name} dropped an event because its queue is full (byte limit)`);
      return;
    }
    const run = delivery.getStore();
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
   * Wait for pending batches while keeping the sink open. Warn after 30 seconds and keep waiting.
   *
   * @example
   * ```ts
   * import type { Sink } from "@monotelemetry/node";
   * async function checkpoint(sink: Sink) {
   *   await sink.flush?.();
   * }
   * ```
   */
  async flush(): Promise<void> {
    if (this.#shutdown) return this.#shutdown;
    if (this.#batch.length) this.#dispatch();
    const timer = setTimeout(() => {
      warn(`${this.constructor.name} still waiting for pending writes after 30 seconds`);
    }, 30_000);
    try {
      await this.#writes;
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * Stop accepting records and wait for pending batches. Close the caller-owned client afterwards.
   *
   * @example
   * ```ts
   * import type { Sink } from "@monotelemetry/node";
   * async function finish(sink: Sink) {
   *   await sink.shutdown?.();
   * }
   * ```
   */
  shutdown(): Promise<void> {
    return (this.#shutdown ??= this.flush());
  }
}
