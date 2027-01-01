import { AsyncLocalStorage } from "node:async_hooks";
import { Writable } from "node:stream";
import { StringDecoder } from "node:string_decoder";
import { types } from "node:util";
import { context } from "./context.js";
import { warn } from "./diagnostics.js";
import { errorFields } from "./errors.js";
import type { Body, Event, Value } from "./index.js";
import type { Emitter } from "./runtime.js";
import { reporting } from "./runtime.js";

export const levelNames = new Map([
  [10, "trace"],
  [20, "debug"],
  [30, "info"],
  [40, "warn"],
  [50, "error"],
  [60, "fatal"],
]);

function text(value: unknown) {
  return typeof value === "string" && value.trim() ? value : undefined;
}

function captureError(body: Record<string, Value>, info?: Record<PropertyKey, unknown>) {
  if (!info) {
    const key = Object.hasOwn(body, "err") ? "err" : "error";
    const err = body[key] as Record<string, Value> | undefined;
    if (typeof err?.type !== "string" || typeof err.message !== "string") return;
    let item = err;
    do {
      if (!Object.hasOwn(item, "name")) item.name = item.type;
      if (item.name === item.type) delete item.type;
      item = item.cause as Record<string, Value>;
    } while (typeof item?.type === "string" && typeof item.message === "string");
    if (key === "error" || Object.hasOwn(body, "error")) return;
    body.error = err;
    delete body.err;
    return;
  }

  const splat = info[Symbol.for("splat")];
  const error = [info, info.err, info.error, info.message, ...(Array.isArray(splat) ? splat : [])].find(
    types.isNativeError,
  );
  if (!error) return;
  const key = ["err", "error", "message"].find((key) => info[key] === error);
  const details = key && body[key];
  const fields: Record<string, Value> = {
    ...errorFields(error),
    ...(details && typeof details === "object" && !Array.isArray(details) ? (details as Body) : {}),
  };
  if (key === "err" && Object.hasOwn(body, "error")) {
    body.err = fields;
    return;
  }
  if (key === "err") delete body.err;
  if (!key || key === "message") {
    if (body.name === fields.name) delete body.name;
    if (body.stack === error.stack) delete body.stack;
    if (
      !Object.hasOwn(body, "message") ||
      (key === "message" && body.message !== null && typeof body.message === "object")
    ) {
      body.message = error.message;
    }
    if ("code" in error && body.code === error.code) {
      fields.code = body.code;
      delete body.code;
    }
  }
  if (key !== "error" && Object.hasOwn(body, "error")) return;
  body.error = fields;
}

export type Flush = () => Promise<void>;

type WriteCallback = (error?: Error | null) => void;
type Entry = { emitter: Emitter; record: Event; resume: ReturnType<typeof AsyncLocalStorage.snapshot> };

export const winstonScope = Symbol.for("@monotelemetry/node.winston.scope");

export class LogStream extends Writable {
  readonly #decoder = new StringDecoder();
  #partial?: { text: string; resume: ReturnType<typeof AsyncLocalStorage.snapshot> };

  constructor(private readonly getEmitter: () => Emitter | undefined) {
    super({ objectMode: true });
  }

  #entries(chunk: unknown, final = false): Entry[] {
    if (typeof chunk !== "string" && !(chunk instanceof Uint8Array)) {
      const resume = (chunk as Record<PropertyKey, unknown> | undefined)?.[winstonScope];
      const entry = typeof resume === "function" ? resume(() => this.#entry(chunk)) : this.#entry(chunk);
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
    if (reporting.getStore()) return;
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
      } else {
        warn("LogStream dropped an invalid JSON log record");
      }
      return;
    }
    if (!fields || typeof fields !== "object") return;
    const timeKey = line ? "time" : "timestamp";
    const { [timeKey]: time, ...body } = fields;
    const name = text(body.event_name) ?? text(body.event) ?? text(body.eventName) ?? "log";
    if (body.event_name === name) delete body.event_name;
    else if (body.event === name) delete body.event;
    else if (body.eventName === name) delete body.eventName;
    const rawLevel = info?.[Symbol.for("level")];
    const level = typeof rawLevel === "string" ? rawLevel : undefined;
    const date = new Date(time ?? Date.now());
    if (!Number.isFinite(date.getTime())) {
      body[timeKey] = time;
      date.setTime(Date.now());
    }
    const label = line ? "name" : "label";
    const component = text(body[label]);
    if (level !== undefined && !Object.hasOwn(body, "level")) body.level = level;
    if (typeof body.level === "number") body.level = levelNames.get(body.level) ?? body.level;
    if (!Object.hasOwn(body, "message") && Object.hasOwn(body, "msg")) {
      body.message = body.msg;
      delete body.msg;
    }
    const source: Record<string, Value> = {};
    if (component) {
      source.component = component;
      delete body[label];
    }
    if (line) {
      const defaults = emitter.source;
      if (Number.isSafeInteger(body.pid) && body.pid > 0) {
        const key = ["processId", "process_id", "process.pid"].find((k) => Object.hasOwn(defaults, k));
        if (key === undefined) source.process_id = body.pid;
        if (key === undefined || defaults[key] === body.pid) delete body.pid;
      }
      if (text(body.hostname)) {
        const key = ["host", "host.name"].find((k) => Object.hasOwn(defaults, k));
        if (key === undefined) source.host = body.hostname;
        if (key === undefined || defaults[key] === body.hostname) delete body.hostname;
      }
    }
    captureError(body, info);
    return {
      emitter,
      resume: AsyncLocalStorage.snapshot(),
      record: {
        name,
        time: date.toISOString(),
        source,
        context: context(),
        body,
      },
    };
  }

  override write(chunk: unknown, encoding: BufferEncoding | WriteCallback = "utf8", cb?: WriteCallback) {
    const entries = chunk === null ? null : this.#entries(chunk);
    return typeof encoding === "function"
      ? super.write(entries, encoding)
      : super.write(entries, encoding, cb);
  }

  override end(chunk?: unknown, encoding: BufferEncoding | (() => void) = "utf8", cb?: () => void) {
    const entries = chunk == null || typeof chunk === "function" ? chunk : this.#entries(chunk, true);
    if (this.#partial) warn("LogStream dropped an incomplete JSON log record");
    this.#partial = undefined;
    return typeof encoding === "function" ? super.end(entries, encoding) : super.end(entries, encoding, cb);
  }

  override _write(entries: Entry[], _: BufferEncoding, done: WriteCallback) {
    for (const entry of entries) entry.resume(() => entry.emitter.capture(entry.record));
    done();
  }
}
