import { Writable } from "node:stream";
import { context, reporting, type Fields } from "./context.js";
import type { Body, Event, Value } from "./index.js";
import { traceContext, type NativeRecord, type TraceContext } from "./otlp.js";

export type Captured = Omit<Event, "source"> & {
  span: TraceContext | undefined;
  native: NativeRecord;
};
type Time = readonly [number, number];
type Attributes = Record<string, unknown>;

export interface RecordedSpan {
  name: string;
  kind: number;
  startTime: Time;
  endTime: Time;
  spanContext(): TraceContext;
  parentSpanContext?: TraceContext;
  parentSpanId?: string;
  instrumentationScope: NativeRecord["scope"];
  resource?: NativeRecord["resource"];
  attributes: Attributes;
  status: { code: number; message?: string };
  droppedAttributesCount?: number;
  droppedEventsCount?: number;
  droppedLinksCount?: number;
  links: readonly {
    context: TraceContext;
    attributes?: Attributes;
    droppedAttributesCount?: number;
  }[];
  events: readonly {
    name: string;
    time: Time;
    attributes?: Attributes;
    droppedAttributesCount?: number;
  }[];
}

function timestamp([seconds, nanos]: Time) {
  return new Date(seconds * 1000).toISOString().slice(0, -4) + String(nanos).padStart(9, "0") + "Z";
}

function traceDetails(context: TraceContext) {
  const traceState = context.traceState?.serialize();
  return {
    traceFlags: context.traceFlags,
    ...(traceState && { traceState }),
    ...(context.isRemote && { isRemote: true }),
  };
}

function spanBody(span: RecordedSpan) {
  const parentSpanId = span.parentSpanContext?.spanId ?? span.parentSpanId;
  return {
    spanName: span.name,
    kind: ["internal", "server", "client", "producer", "consumer"][span.kind],
    ...traceDetails(span.spanContext()),
    ...(parentSpanId && { parentSpanId }),
  };
}

function text(value: unknown) {
  return typeof value === "string" && value.trim() ? value : undefined;
}

function logAttributes(body: Record<string, Value>, winston?: Record<PropertyKey, unknown>) {
  let errorKey: string | undefined;
  const fields: Record<string, string> = {};
  if (winston) {
    const splat = winston[Symbol.for("splat")];
    const error = [
      winston,
      winston.err,
      winston.error,
      winston.message,
      ...(Array.isArray(splat) ? splat : []),
    ].find((item): item is Error => item instanceof Error);
    if (error) {
      const name = error.name === "Error" ? error.constructor.name : error.name;
      const key = winston.err === error ? "err" : winston.error === error ? "error" : undefined;
      errorKey = key;
      if (key) {
        body[key] = { name, message: error.message, stack: error.stack, ...(body[key] as Body) };
      } else {
        body.name ??= name;
        body.stack ??= error.stack;
        if (typeof body.message !== "string") body.message = error.message;
      }
      fields["exception.type"] = name;
      fields["exception.message"] = error.message;
      if (error.stack) fields["exception.stacktrace"] = error.stack;
    }
  } else {
    const err = body.err as Body | undefined;
    if (typeof err?.type === "string" && typeof err.message === "string") {
      errorKey = "err";
      fields["exception.type"] = err.type;
      fields["exception.message"] = err.message;
      if (typeof err.stack === "string") fields["exception.stacktrace"] = err.stack;
    }
  }
  return { attributes: fields, errorKey };
}

export type Flush = () => Promise<void>;

interface Emitter {
  capture(record: Captured): void;
  track(pending: Set<Flush>): void;
}

type WriteCallback = (error?: Error | null) => void;
type LogEntry = { emitter: Emitter; record: Captured };

class LogStream extends Writable {
  constructor(private readonly getEmitter: () => Emitter | undefined) {
    super({ objectMode: true });
  }

  #entry(chunk: unknown): LogEntry | undefined {
    if (reporting.getStore()) return;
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
    const { [line ? "time" : "timestamp"]: time, ...body } = fields;
    const name = text(body.event) ?? text(body.eventName) ?? "log";
    const level = info?.[Symbol.for("level")];
    if (typeof level === "string") body.level = level;
    const date = new Date(time ?? Date.now());
    const logger = line ? "pino" : "winston";
    const scope = { name: text(line ? body.name : body.label) ?? logger };
    return {
      emitter,
      record: {
        name,
        time: Number.isFinite(date.getTime()) ? date.toISOString() : new Date().toISOString(),
        native: { logger, scope, ...logAttributes(body, info) },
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

  override _write(entry: LogEntry | undefined, _: BufferEncoding, done: WriteCallback) {
    if (entry) reporting.run(true, () => entry.emitter.capture(entry.record));
    done();
  }
}

export function adapters(getEmitter: () => Emitter | undefined) {
  function logStream(): Writable {
    return new LogStream(getEmitter);
  }

  function spanProcessor() {
    const scopes = new WeakMap<object, { fields: Fields; emitter: Emitter }>();
    const pending = new Set<Flush>();
    let flushing: Promise<void> | undefined;

    function flush(): Promise<void> {
      if (flushing) return pending.size ? flushing.then(flush, flush) : flushing;
      if (!pending.size) getEmitter()?.track(pending);
      const batch = [...pending];
      pending.clear();
      flushing = Promise.allSettled(batch.map((write) => write())).then((results) => {
        flushing = undefined;
        const failures = results.filter((result) => result.status === "rejected");
        if (failures.length > 1) {
          throw new AggregateError(
            failures.map((result) => result.reason),
            "Emitter flush failed",
          );
        }
        if (failures[0]) throw failures[0].reason;
      });
      return flushing;
    }

    return {
      onStart(span: RecordedSpan) {
        if (reporting.getStore()) return;
        const emitter = getEmitter();
        if (!emitter) return;
        const fields = context();
        scopes.set(span, { fields, emitter });
        emitter.track(pending);
        const attributes = span.attributes as Body;
        emitter.capture({
          name: "span.started",
          time: timestamp(span.startTime),
          native: { scope: span.instrumentationScope, resource: span.resource, attributes },
          context: fields,
          body: { ...spanBody(span), ...(Object.keys(attributes).length && { attributes }) },
          span: traceContext(span.spanContext()),
        });
      },
      onEnd(span: RecordedSpan) {
        const saved = scopes.get(span);
        if (!saved) return;
        scopes.delete(span);
        const { fields, emitter } = saved;
        emitter.track(pending);
        const origin = { context: fields, span: traceContext(span.spanContext()) };
        const scope = span.instrumentationScope;
        const resource = span.resource;
        for (const event of span.events) {
          const attributes = (event.attributes ?? {}) as Body;
          emitter.capture({
            ...origin,
            name: event.name,
            time: timestamp(event.time),
            native: {
              scope,
              resource,
              attributes,
              droppedAttributesCount: event.droppedAttributesCount,
            },
            body: attributes,
          });
        }
        const { droppedAttributesCount, droppedEventsCount, droppedLinksCount } = span;
        const attributes = span.attributes as Body;
        emitter.capture({
          ...origin,
          name: "span.ended",
          time: timestamp(span.endTime),
          native: { scope, resource, attributes, droppedAttributesCount },
          body: {
            ...spanBody(span),
            status: ["unset", "ok", "error"][span.status.code],
            ...(span.status.message && { statusMessage: span.status.message }),
            attributes,
            ...(droppedAttributesCount && { droppedAttributesCount }),
            ...(droppedEventsCount && { droppedEventsCount }),
            ...(droppedLinksCount && { droppedLinksCount }),
            links: span.links.map(({ context, attributes, droppedAttributesCount }) => ({
              traceId: context.traceId,
              spanId: context.spanId,
              ...traceDetails(context),
              attributes: (attributes ?? {}) as Body,
              ...(droppedAttributesCount && { droppedAttributesCount }),
            })),
          },
        });
      },
      forceFlush: flush,
      shutdown: flush,
    };
  }

  return { logStream, spanProcessor };
}
