import { AsyncLocalStorage } from "node:async_hooks";
import { Writable } from "node:stream";
import { StringDecoder } from "node:string_decoder";
import { types } from "node:util";
import type { SpanContext } from "@opentelemetry/api";
import { context } from "./context.js";
import { errorFields } from "./errors.js";
import type { Body, Event, Source, Value } from "./index.js";
import type { Resource } from "@opentelemetry/resources";
import type { Emitter } from "./runtime.js";
import { suppressed, traceContext } from "./trace.js";

export type NativeLogger = "pino" | "winston";

export const pinoLevels = new Map([
  [10, "trace"],
  [20, "debug"],
  [30, "info"],
  [40, "warn"],
  [50, "error"],
  [60, "fatal"],
]);

interface Scope {
  name: string;
  version?: string;
  schemaUrl?: string;
  attributes?: Record<string, unknown>;
}

export interface NativeRecord {
  logger?: NativeLogger;
  event?: boolean;
  exception?: "error" | "err" | Body;
  level?: string;
  scope: Scope;
  resource?: Resource;
  attributes: Body;
  droppedAttributesCount?: number;
}

export type Captured = Omit<Event, "source"> & {
  source?: Source;
  span: SpanContext | undefined;
  native: NativeRecord;
};

function text(value: unknown) {
  return typeof value === "string" && value.trim() ? value : undefined;
}

function captureError(body: Record<string, Value>, info?: Record<PropertyKey, unknown>) {
  if (!info) {
    const err = body.err as Record<string, Value> | undefined;
    if (typeof err?.type !== "string" || typeof err.message !== "string") return;
    let item = err;
    do {
      if (!Object.hasOwn(item, "name")) item.name = item.type;
      if (item.name === item.type) delete item.type;
      item = item.cause as Record<string, Value>;
    } while (typeof item?.type === "string" && typeof item.message === "string");
    if (Object.hasOwn(body, "error")) return "err";
    body.error = err;
    delete body.err;
    return "error";
  }

  const splat = info[Symbol.for("splat")];
  const error = [
    info,
    info.err,
    info.error,
    info.message,
    ...(Array.isArray(splat) ? splat : []),
  ].find(types.isNativeError);
  if (!error) return;
  const key = ["err", "error", "message"].find((key) => info[key] === error);
  const details = key && body[key];
  const fields: Record<string, Value> = {
    ...(details && typeof details === "object" && !Array.isArray(details) ? (details as Body) : {}),
    ...errorFields(error),
  };
  if (key && key !== "message") {
    delete body[key];
  } else {
    if (body.name === fields.name) delete body.name;
    if (body.stack === error.stack) delete body.stack;
    if (typeof body.message !== "string") body.message = error.message;
    if ("code" in error && body.code === error.code) {
      fields.code = body.code;
      delete body.code;
    }
  }
  const field = Object.hasOwn(body, "error") ? "err" : "error";
  if (Object.hasOwn(body, field)) return fields;
  body[field] = fields;
  return field;
}

export type Flush = () => Promise<void>;

type WriteCallback = (error?: Error | null) => void;
export type Entry = { emitter: Emitter; record: Captured };

export class LogStream extends Writable {
  readonly #decoder = new StringDecoder();
  #partial?: { text: string; resume: ReturnType<typeof AsyncLocalStorage.snapshot> };

  constructor(private readonly getEmitter: () => Emitter | undefined) {
    super({ objectMode: true });
  }

  #entries(chunk: unknown, final = false): Entry[] {
    if (typeof chunk !== "string" && !(chunk instanceof Uint8Array)) {
      const entry = this.#entry(chunk);
      return entry ? [entry] : [];
    }
    const input = typeof chunk === "string" ? chunk : this.#decoder.write(chunk);
    const lines = input.split("\n");
    const entries: Entry[] = [];
    for (const [i, line] of lines.entries()) {
      const partial = this.#partial;
      this.#partial = undefined;
      const more = !final && i === lines.length - 1;
      if (!partial && !line) continue;
      const entry = partial
        ? partial.resume(() => this.#entry(partial.text + line, more))
        : this.#entry(line, more);
      if (entry) entries.push(entry);
    }
    return entries;
  }

  #entry(chunk: unknown, more = false): Entry | undefined {
    if (suppressed()) return;
    const emitter = this.getEmitter();
    if (!emitter) return;
    const line = typeof chunk === "string";
    const info = line ? undefined : (chunk as Record<PropertyKey, unknown>);
    let fields;
    try {
      const json = line ? chunk : info?.[Symbol.for("message")];
      fields = JSON.parse(
        typeof json === "string" && (line || json.startsWith("{")) ? json : JSON.stringify(chunk),
      );
    } catch {
      if (more && line && chunk.length <= 8 * 1024 * 1024 && chunk.trimStart().startsWith("{")) {
        this.#partial = { text: chunk, resume: AsyncLocalStorage.snapshot() };
      }
      return;
    }
    if (!fields || typeof fields !== "object") return;
    const timeKey = line ? "time" : "timestamp";
    const { [timeKey]: time, ...body } = fields;
    const name = text(body.event) ?? text(body.eventName) ?? "log";
    if (body.event === name) delete body.event;
    if (body.eventName === name) delete body.eventName;
    const rawLevel = info?.[Symbol.for("level")];
    const level = typeof rawLevel === "string" ? rawLevel : undefined;
    if (level !== undefined && !Object.hasOwn(body, "level")) body.level = level;
    const date = new Date(time ?? Date.now());
    if (!Number.isFinite(date.getTime())) {
      body[timeKey] = time;
      date.setTime(Date.now());
    }
    const logger = line ? "pino" : "winston";
    const label = line ? "name" : "label";
    const component = text(body[label]);
    const scope = { name: component ?? logger };
    const source: Record<string, Value> = {};
    if (component) {
      source.component = component;
      delete body[label];
    }
    if (line) {
      const defaults = emitter.source;
      const pid = defaults.processId ?? defaults.process_id ?? defaults["process.pid"];
      const host = defaults.host ?? defaults["host.name"];
      if (
        Number.isSafeInteger(body.pid) &&
        body.pid > 0 &&
        (pid === undefined || pid === body.pid)
      ) {
        if (pid === undefined) source.process_id = body.pid;
        delete body.pid;
      }
      if (text(body.hostname) && (host === undefined || host === body.hostname)) {
        if (host === undefined) source.host = body.hostname;
        delete body.hostname;
      }
    }
    const exception = captureError(body, info);
    return {
      emitter,
      record: {
        name,
        time: date.toISOString(),
        native: { logger, scope, level, exception, attributes: {} },
        source,
        context: context(),
        span: traceContext(),
        body,
      },
    };
  }

  override write(
    chunk: unknown,
    encoding: BufferEncoding | WriteCallback = "utf8",
    cb?: WriteCallback,
  ) {
    const entries = chunk === null ? null : this.#entries(chunk);
    return typeof encoding === "function"
      ? super.write(entries, encoding)
      : super.write(entries, encoding, cb);
  }

  override end(chunk?: unknown, encoding: BufferEncoding | (() => void) = "utf8", cb?: () => void) {
    const entries = chunk == null || typeof chunk === "function" ? chunk : this.#entries(chunk, true);
    this.#partial = undefined;
    return typeof encoding === "function"
      ? super.end(entries, encoding)
      : super.end(entries, encoding, cb);
  }

  override _write(entries: Entry[], _: BufferEncoding, done: WriteCallback) {
    for (const entry of entries) entry.emitter.capture(entry.record);
    done();
  }
}
