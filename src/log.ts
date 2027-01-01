/**
 * Capture Pino and Winston log records as events.
 * @packageDocumentation
 */

import type { Writable } from "node:stream";
import { AsyncLocalStorage } from "node:async_hooks";
import { LogStream, winstonScope } from "./adapters.js";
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
export function logStream(app?: Emitter): Writable {
  if (!app) return new LogStream(current);
  const bound = app.run(current);
  return new LogStream(() => bound);
}

/**
 * Pass this object directly as Winston defaultMeta to capture the active context and emitter before buffering.
 * A custom formatter must preserve symbol properties. Supply existing defaults as the argument.
 *
 * @example
 * ```ts
 * import winston from "winston";
 * import { logStream, winstonContext } from "@monotelemetry/node/log";
 * const logger = winston.createLogger({
 *   defaultMeta: winstonContext({ component: "uploads" }),
 *   transports: [new winston.transports.Stream({ stream: logStream() })],
 * });
 * logger.info("finished");
 * logger.end();
 * ```
 */
export function winstonContext(fields: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    ...fields,
    get [winstonScope]() {
      return AsyncLocalStorage.snapshot();
    },
  };
}
