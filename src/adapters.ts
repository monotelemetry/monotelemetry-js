import { Writable } from "node:stream";
import { context, reporting, type Fields } from "./context.js";
import type { Body, Event } from "./index.js";
import type { NativeLogger, TraceContext } from "./otlp.js";

export type Captured = Omit<Event, "source"> & {
  component: string;
  span?: TraceContext;
  logger?: NativeLogger;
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
  instrumentationScope: { name: string };
  attributes: Attributes;
  status: { code: number; message?: string };
  links: readonly { context: TraceContext; attributes?: Attributes }[];
  events: readonly { name: string; time: Time; attributes?: Attributes }[];
}

function timestamp([seconds, nanos]: Time) {
  return new Date(seconds * 1000).toISOString().slice(0, -4) + String(nanos).padStart(9, "0") + "Z";
}

function spanBody(span: RecordedSpan) {
  const parent = span.parentSpanContext?.spanId ?? span.parentSpanId;
  return {
    span_name: span.name,
    kind: ["internal", "server", "client", "producer", "consumer"][span.kind],
    ...(parent && { parent_span_id: parent }),
  };
}

function text(value: unknown) {
  return typeof value === "string" && value.trim() ? value : undefined;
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
        reporting.run(true, () => {
          capture({
            name,
            time: Number.isFinite(date.getTime()) ? date.toISOString() : new Date().toISOString(),
            logger,
            component: text(line ? body.name : body.label) ?? logger,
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
        capture({
          name: "span.started",
          time: timestamp(span.startTime),
          component: span.instrumentationScope.name,
          context: fields,
          body: spanBody(span),
          span: span.spanContext(),
        });
      },
      onEnd(span: RecordedSpan) {
        const fields = scopes.get(span);
        if (!fields) return;
        scopes.delete(span);
        const origin = {
          component: span.instrumentationScope.name,
          context: fields,
          span: span.spanContext(),
        };
        for (const event of span.events) {
          capture({
            ...origin,
            name: event.name,
            time: timestamp(event.time),
            body: (event.attributes ?? {}) as Body,
          });
        }
        capture({
          ...origin,
          name: "span.ended",
          time: timestamp(span.endTime),
          body: {
            ...spanBody(span),
            status: ["unset", "ok", "error"][span.status.code],
            ...(span.status.message && { status_message: span.status.message }),
            attributes: span.attributes as Body,
            links: span.links.map(({ context, attributes }) => ({
              trace_id: context.traceId,
              span_id: context.spanId,
              attributes: (attributes ?? {}) as Body,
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
