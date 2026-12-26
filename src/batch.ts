import { warn } from "./diagnostics.js";
import { deliver } from "./trace.js";
import type { Event, Sink } from "./index.js";

export const maxBufferedBytes = 8 * 1024 * 1024;

export interface SinkOptions {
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
export const maxQueueSize = 2048;

export class BatchSink implements Sink {
  readonly #write;
  readonly #accepts;
  #batch: string[] = [];
  #batchBytes = 0;
  #pendingBytes = 0;
  #pending = 0;
  #timer?: NodeJS.Timeout;
  #writes = Promise.resolve();
  #shutdown?: Promise<void>;

  protected constructor(
    write: (rows: string[]) => Promise<void>,
    accepts?: (row: string) => boolean,
  ) {
    this.#accepts = accepts;
    this.#write = write;
  }

  emit(record: Event): void {
    if (this.#shutdown) return;
    if (this.#pending >= maxQueueSize) {
      warn(`${this.constructor.name} dropped an event because its queue is full`);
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
    } catch {
      warn(`${this.constructor.name} dropped an invalid or oversized event`);
      return;
    }
    if (bytes > maxBufferedBytes || (this.#accepts && !this.#accepts(row))) {
      warn(`${this.constructor.name} dropped an invalid or oversized event`);
      return;
    }
    if (this.#pendingBytes + bytes > maxBufferedBytes) {
      warn(`${this.constructor.name} dropped an event because its queue is full`);
      return;
    }
    this.#batch.push(row);
    this.#batchBytes += bytes;
    this.#pendingBytes += bytes;
    this.#pending++;
    if (this.#batch.length >= batchSize) {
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
        warn(`${this.constructor.name} batch write failed`, error);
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
