import { Writable } from "node:stream";
import type { SpanContext } from "@opentelemetry/api";
import { context } from "./context.js";
import type { Body, Event, Source, Value } from "./index.js";
import type { Resource } from "@opentelemetry/resources";
import { suppressed, traceContext } from "./trace.js";

export type NativeLogger = "pino" | "winston";

interface Scope {
  name: string;
  version?: string;
  schemaUrl?: string;
  attributes?: Record<string, unknown>;
}

export interface NativeRecord {
  logger?: NativeLogger;
  event?: boolean;
  hasError?: boolean;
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

function setLogField(body: Record<string, Value>, key: string, value: Value) {
  if (Object.hasOwn(body, key)) {
    const extra = body.extra;
    if (extra && typeof extra === "object" && !Array.isArray(extra) && !Object.hasOwn(extra, key)) {
      body.extra = { ...extra, [key]: body[key] };
    } else {
      body.extra = { ...(extra !== undefined && { extra }), [key]: body[key] };
    }
  }
  body[key] = value;
}

function captureError(body: Record<string, Value>, info?: Record<PropertyKey, unknown>) {
  if (!info) {
    const err = body.err as Body | undefined;
    if (typeof err?.type !== "string" || typeof err.message !== "string") return false;
    const { type, ...error } = err;
    if (error.name !== type) setLogField(error, "name", type);
    setLogField(body, "error", error);
    delete body.err;
    return true;
  }

  const splat = info[Symbol.for("splat")];
  const error = [
    info,
    info.err,
    info.error,
    info.message,
    ...(Array.isArray(splat) ? splat : []),
  ].find((item): item is Error => item instanceof Error);
  if (!error) return false;
  const name = error.name === "Error" ? error.constructor.name : error.name;
  const key = ["err", "error", "message"].find((key) => info[key] === error);
  const details = key && body[key];
  const fields: Record<string, Value> = {
    ...(details && typeof details === "object" && !Array.isArray(details) ? (details as Body) : {}),
    name,
    message: error.message,
  };
  if (key && key !== "message") {
    delete body[key];
  } else {
    if (body.name === name) delete body.name;
    if (body.stack === error.stack) delete body.stack;
    if (typeof body.message !== "string") body.message = error.message;
    if ("code" in error && body.code === error.code) {
      fields.code = body.code;
      delete body.code;
    }
  }
  if (error.stack) fields.stack = error.stack;
  setLogField(body, "error", fields);
  return true;
}

export type Flush = () => Promise<void>;

interface Emitter {
  source: Source;
  capture(record: Captured): void;
  track(pending: Set<Flush>): void;
}

type WriteCallback = (error?: Error | null) => void;
export type Entry = { emitter: Emitter; record: Captured };

export class LogStream extends Writable {
  constructor(private readonly getEmitter: () => Emitter | undefined) {
    super({ objectMode: true });
  }

  #entry(chunk: unknown): Entry | undefined {
    if (suppressed()) return;
    const emitter = this.getEmitter();
    if (!emitter) return;
    const line = typeof chunk === "string" || Buffer.isBuffer(chunk);
    const info = line ? undefined : (chunk as Record<PropertyKey, unknown>);
    let fields;
    try {
      const json = line ? String(chunk) : info?.[Symbol.for("message")];
      fields = JSON.parse(
        typeof json === "string" && (line || json.startsWith("{")) ? json : JSON.stringify(chunk),
      );
    } catch {
      return;
    }
    if (!fields || typeof fields !== "object") return;
    const timeKey = line ? "time" : "timestamp";
    const { [timeKey]: time, ...body } = fields;
    const name = text(body.event) ?? text(body.eventName) ?? "log";
    if (body.event === name) delete body.event;
    if (body.eventName === name) delete body.eventName;
    const level = info?.[Symbol.for("level")];
    if (typeof level === "string") body.level = level;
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
    const hasError = captureError(body, info);
    return {
      emitter,
      record: {
        name,
        time: date.toISOString(),
        native: { logger, scope, hasError, attributes: {} },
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
    const entry = chunk === null ? null : this.#entry(chunk);
    return typeof encoding === "function"
      ? super.write(entry, encoding)
      : super.write(entry, encoding, cb);
  }

  override end(chunk?: unknown, encoding: BufferEncoding | (() => void) = "utf8", cb?: () => void) {
    const entry = chunk == null || typeof chunk === "function" ? chunk : this.#entry(chunk);
    return typeof encoding === "function"
      ? super.end(entry, encoding)
      : super.end(entry, encoding, cb);
  }

  override _write(entry: Entry | undefined, _: BufferEncoding, done: WriteCallback) {
    if (entry) entry.emitter.capture(entry.record);
    done();
  }
}
