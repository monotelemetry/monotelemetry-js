/**
 * Capture Pino and Winston log records as events.
 * @packageDocumentation
 */

import type { Writable } from "node:stream";
import { LogStream } from "./adapters.js";
import type { Emitter } from "./emitter.js";
import { current } from "./runtime.js";

/**
 * Capture JSON logs from Pino or Winston with a fixed emitter or the emitter active at write time.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * import { logStream } from "@monotelemetry/node/log";
 * mtel.init("uploads", new mtel.TerminalSink());
 * const stream = logStream();
 * stream.end(JSON.stringify({ level: 30, msg: "upload complete" }));
 * await mtel.shutdown();
 * ```
 */
export function logStream(app?: Pick<Emitter, "run">): Writable {
  if (!app) return new LogStream(current);
  const bound = app.run(current);
  return new LogStream(() => bound);
}
