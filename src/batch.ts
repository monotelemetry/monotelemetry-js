import { deliver } from "./context.js";
import type { Event, Sink } from "./index.js";

export const maxBufferedBytes = 8 * 1024 * 1024;

export interface SinkOptions {
  table?: string;
  batchSize?: number;
  intervalMs?: number;
  maxQueueSize?: number;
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

export function limits({ batchSize = 256, intervalMs = 200, maxQueueSize = 2048 }: SinkOptions) {
  for (const n of [batchSize, intervalMs, maxQueueSize]) {
    if (!Number.isSafeInteger(n) || n < 1)
      throw new RangeError("Sink limits must be positive integers");
  }
  if (intervalMs > 2_147_483_647) throw new RangeError("Sink interval is too long");
  return { batchSize: Math.min(batchSize, maxQueueSize), intervalMs, maxQueueSize };
}

export class BatchSink implements Sink {
  readonly #limits;
  readonly #write;
  #batch: string[] = [];
  #batchBytes = 0;
  #pendingBytes = 0;
  #pending = 0;
  #timer?: NodeJS.Timeout;
  #writes = Promise.resolve();
  #loss = { failed: 0, dropped: 0 };
  #shutdown?: Promise<void>;

  protected constructor(options: SinkOptions, write: (rows: string[]) => Promise<void>) {
    this.#limits = limits(options);
    this.#write = write;
  }

  emit(record: Event): void {
    if (this.#shutdown) return;
    if (this.#pending >= this.#limits.maxQueueSize) {
      this.#loss.dropped++;
      return;
    }
    let row, bytes;
    try {
      row = JSON.stringify(record);
      bytes = Buffer.byteLength(row) + 1;
    } catch {
      this.#loss.dropped++;
      return;
    }
    if (this.#pendingBytes + bytes > maxBufferedBytes) {
      this.#loss.dropped++;
      return;
    }
    this.#batch.push(row);
    this.#batchBytes += bytes;
    this.#pendingBytes += bytes;
    this.#pending++;
    if (this.#batch.length >= this.#limits.batchSize) {
      this.#dispatch();
    } else if (!this.#timer) {
      this.#timer = setTimeout(() => this.#dispatch(), this.#limits.intervalMs).unref();
    }
  }

  #dispatch() {
    clearTimeout(this.#timer);
    this.#timer = undefined;
    const batch = this.#batch;
    const bytes = this.#batchBytes;
    const loss = this.#loss;
    this.#batch = [];
    this.#batchBytes = 0;
    this.#writes = this.#writes.then(async () => {
      try {
        await deliver(() => this.#write(batch));
      } catch {
        loss.failed += batch.length;
      } finally {
        this.#pending -= batch.length;
        this.#pendingBytes -= bytes;
      }
    });
  }

  async flush(): Promise<void> {
    if (this.#shutdown) return this.#shutdown;
    if (this.#batch.length) this.#dispatch();
    const loss = this.#loss;
    this.#loss = { failed: 0, dropped: 0 };
    await this.#writes;
    if (loss.failed || loss.dropped) {
      throw new Error(
        `${this.constructor.name} write failed (${loss.failed} failed, ${loss.dropped} dropped)`,
      );
    }
  }

  shutdown(): Promise<void> {
    return (this.#shutdown ??= this.flush());
  }
}
