import type { Writable } from "node:stream";
import { BatchSink, type QueueOptions } from "./batch.js";
import { warn } from "./diagnostics.js";

/** Write one complete event per line as JSON to a Node.js writable stream. */
export class JSONSink extends BatchSink {
  readonly #stream: Writable;
  readonly #onError = (error: Error) => warn("JSONSink batch write failed", error);

  /**
   * Use standard output by default. Events are encoded immediately and written in bounded batches.
   * The caller owns the stream.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * mtel.init("uploads", new mtel.JSONSink());
   * mtel.scope({ file_id: "F42" }).run(() => {
   *   mtel.event("file.uploaded", { size_bytes: 4096 });
   * });
   * await mtel.shutdown();
   * ```
   */
  constructor(stream: Writable = process.stdout, options: QueueOptions = {}) {
    if (typeof stream?.write !== "function" || !stream.writable) {
      throw new TypeError("Expected a writable stream");
    }
    super(
      (rows) =>
        new Promise<void>((resolve, reject) => {
          stream.write(rows.join("\n") + "\n", "utf8", (error) => {
            if (error) reject(error);
            else resolve();
          });
        }),
      options,
    );
    this.#stream = stream.on("error", this.#onError);
  }

  /**
   * Drain pending writes and detach the error listener without ending the stream.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const sink = new mtel.JSONSink(process.stdout);
   * sink.emit({
   *   time: new Date().toISOString(), name: "file.uploaded",
   *   body: { size_bytes: 4096 }, source: { service: "uploads" }, context: { file_id: "F42" },
   * });
   * await sink.shutdown();
   * ```
   */
  override async shutdown(): Promise<void> {
    await super.shutdown();
    this.#stream.off("error", this.#onError);
  }
}
