import { warn } from "./diagnostics.js";
import { deliver } from "./runtime.js";
import type { Event, Sink } from "./index.js";

export interface QueueOptions {
  maxQueueSize?: number;
  maxBufferedBytes?: number;
}

export function queueLimits({
  maxQueueSize = 8192,
  maxBufferedBytes = 16 * 1024 * 1024,
}: QueueOptions) {
  if (!Number.isSafeInteger(maxQueueSize) || maxQueueSize <= 0)
    throw new RangeError("maxQueueSize must be a positive integer");
  if (!Number.isSafeInteger(maxBufferedBytes) || maxBufferedBytes <= 0)
    throw new RangeError("maxBufferedBytes must be a positive integer");
  return { maxQueueSize, maxBufferedBytes };
}

export interface SinkOptions extends QueueOptions {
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
  readonly #write;
  readonly #validate;
  readonly #limits;
  #batch: string[] = [];
  #batchBytes = 0;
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
      this.#pending >= this.#limits.maxQueueSize ||
      this.#pendingBytes + bytes > this.#limits.maxBufferedBytes
    );
  }

  emit(record: Event): void {
    const item = this.#snapshot(record, false);
    if (!item) return;
    if (this.#full(item.bytes)) {
      warn(`${this.constructor.name} dropped an event because its queue is full (byte limit)`);
      return;
    }
    this.#enqueue(item);
  }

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
    const bytes = this.#batchBytes;
    this.#batch = [];
    this.#batchBytes = 0;
    this.#writes = this.#writes.then(async () => {
      try {
        await deliver(() => this.#write(batch));
      } catch (error) {
        warn(`${this.constructor.name} batch write failed`, error, batch.length);
      } finally {
        this.#pending -= batch.length;
        this.#pendingBytes -= bytes;
      }
    });
  }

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

  shutdown(): Promise<void> {
    return (this.#shutdown ??= this.flush());
  }
}
