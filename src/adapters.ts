import { Writable } from "node:stream";
import { context, reporting, type Fields } from "./context.js";
import type { Body, Event, Value } from "./index.js";
import type { NativeRecord, TraceContext } from "./otlp.js";

export type Captured = Omit<Event, "source"> & {
  span?: TraceContext;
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

function logAttributes(body: Record<string, Value>, winston?: Record<PropertyKey, unknown>): Body {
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
      fields["exception.type"] = err.type;
      fields["exception.message"] = err.message;
      if (typeof err.stack === "string") fields["exception.stacktrace"] = err.stack;
    }
  }
  return fields;
}

export function adapters(capture: (record: Captured) => void, flush: () => Promise<void>) {
  function logStream() {
    return new Writable({
      objectMode: true,
      write(chunk, _, done) {
        if (reporting.getStore()) return done();
        const line = typeof chunk === "string" || Buffer.isBuffer(chunk);
        let fields;
        try {
          const json = line ? String(chunk) : chunk[Symbol.for("message")];
          fields = JSON.parse(line || json?.startsWith("{") ? json : JSON.stringify(chunk));
        } catch {
          return done();
        }
        if (!fields || typeof fields !== "object") return done();
        const { [line ? "time" : "timestamp"]: time, ...body } = fields;
        const name = text(body.event) ?? text(body.eventName) ?? "log.record";
        if (text(body.event)) delete body.event;
        else if (text(body.eventName)) delete body.eventName;
        if (!line && typeof chunk[Symbol.for("level")] === "string") {
          body.level = chunk[Symbol.for("level")];
        }
        const date = new Date(time ?? Date.now());
        const logger = line ? "pino" : "winston";
        const scope = { name: text(line ? body.name : body.label) ?? logger };
        reporting.run(true, () => {
          capture({
            name,
            time: Number.isFinite(date.getTime()) ? date.toISOString() : new Date().toISOString(),
            native: { logger, scope, attributes: logAttributes(body, line ? undefined : chunk) },
            context: context(),
            body,
          });
          done();
        });
      },
    });
  }

  function spanProcessor() {
    const scopes = new WeakMap<object, Fields>();
    return {
      onStart(span: RecordedSpan) {
        if (reporting.getStore()) return;
        const fields = context();
        scopes.set(span, fields);
        const attributes = span.attributes as Body;
        capture({
          name: "span.started",
          time: timestamp(span.startTime),
          native: { scope: span.instrumentationScope, resource: span.resource, attributes },
          context: fields,
          body: { ...spanBody(span), ...(Object.keys(attributes).length && { attributes }) },
          span: span.spanContext(),
        });
      },
      onEnd(span: RecordedSpan) {
        const fields = scopes.get(span);
        if (!fields) return;
        scopes.delete(span);
        const origin = { context: fields, span: span.spanContext() };
        const scope = span.instrumentationScope;
        const resource = span.resource;
        for (const event of span.events) {
          const attributes = (event.attributes ?? {}) as Body;
          capture({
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
        capture({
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
