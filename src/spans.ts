import type { SpanContext } from "@opentelemetry/api";
import type { Captured, Entry, Flush, NativeRecord } from "./adapters.js";
import { context } from "./context.js";
import type { createEmitter } from "./emitter.js";
import { current } from "./runtime.js";
import type { Body } from "./index.js";
import { correlate, suppressed, suppressDeliveryTracing, traceContext } from "./trace.js";

type Time = readonly [number, number];
type Attributes = Record<string, unknown>;

export interface RecordedSpan {
  name: string;
  kind: number;
  startTime: Time;
  endTime: Time;
  spanContext(): SpanContext;
  parentSpanContext?: SpanContext;
  parentSpanId?: string;
  instrumentationScope: NativeRecord["scope"];
  resource?: NativeRecord["resource"];
  attributes: Attributes;
  status: { code: number; message?: string };
  droppedAttributesCount?: number;
  droppedEventsCount?: number;
  droppedLinksCount?: number;
  links: readonly {
    context: SpanContext;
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

function traceDetails(context: SpanContext) {
  const traceState = context.traceState?.serialize();
  return {
    trace_flags: context.traceFlags,
    ...(traceState && { trace_state: traceState }),
    ...(context.isRemote && { is_remote: true }),
  };
}

function spanBody(span: RecordedSpan) {
  const parentSpanId = span.parentSpanContext?.spanId ?? span.parentSpanId;
  return {
    span_name: span.name,
    kind: ["internal", "server", "client", "producer", "consumer"][span.kind],
    ...traceDetails(span.spanContext()),
    ...(parentSpanId && { parent_span_id: parentSpanId }),
    ...(span.parentSpanContext?.isRemote && { parent_span_is_remote: true }),
  };
}

/**
 * Capture completed spans as events. Pass an emitter to override the one active at span start.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * mtel.init("uploads", new mtel.TerminalSink());
 * import { TracerProvider } from "@opentelemetry/sdk-trace";
 * import { spanProcessor } from "@monotelemetry/node/opentelemetry";
 * const processor = spanProcessor();
 * const provider = new TracerProvider({ spanProcessors: [processor] });
 * provider.getTracer("uploads").startSpan("index").end();
 * await provider.shutdown();
 * await mtel.shutdown();
 * ```
 */
export function spanProcessor(app?: ReturnType<typeof createEmitter>) {
  suppressDeliveryTracing();
  const bound = app?.run(current);
  const scopes = new WeakMap<object, Entry & { span?: SpanContext }>();
  const pending = new Set<Flush>();
  let flushing: Promise<void> | undefined;

  function flush(): Promise<void> {
    if (flushing) return pending.size ? flushing.then(flush, flush) : flushing;
    if (!pending.size) (bound ?? current())?.track(pending);
    const batch = [...pending];
    pending.clear();
    flushing = Promise.all(batch.map((write) => write())).then(() => {
      flushing = undefined;
    });
    return flushing;
  }

  return {
    /**
     * Capture the active context when the tracer starts a span.
     *
     * @example
     * ```ts
     * import * as mtel from "@monotelemetry/node";
     * mtel.init("uploads", new mtel.TerminalSink());
     * import { TracerProvider } from "@opentelemetry/sdk-trace";
     * import { spanProcessor } from "@monotelemetry/node/opentelemetry";
     * const processor = spanProcessor();
     * const provider = new TracerProvider({ spanProcessors: [processor] });
     * const task = mtel.scope({ file_id: "F42" });
     * const span = task.run(() => provider.getTracer("uploads").startSpan("index"));
     * span.end();
     * await provider.shutdown();
     * await mtel.shutdown();
     * ```
     */
    onStart(span: RecordedSpan) {
      if (suppressed()) return;
      const emitter = bound ?? current();
      if (!emitter) return;
      const attributes = structuredClone(span.attributes) as Body;
      scopes.set(span, {
        emitter,
        span: traceContext(span.spanContext()),
        record: {
          name: "span.started",
          time: timestamp(span.startTime),
          native: { scope: span.instrumentationScope, resource: span.resource, attributes },
          context: context(),
          body: { ...spanBody(span), ...(Object.keys(attributes).length && { attributes }) },
        },
      });
    },
    /**
     * Deliver the span start, its events and its end when the tracer finishes the span.
     *
     * @example
     * ```ts
     * import * as mtel from "@monotelemetry/node";
     * mtel.init("uploads", new mtel.TerminalSink());
     * import { TracerProvider } from "@opentelemetry/sdk-trace";
     * import { spanProcessor } from "@monotelemetry/node/opentelemetry";
     * const processor = spanProcessor();
     * const provider = new TracerProvider({ spanProcessors: [processor] });
     * const span = provider.getTracer("uploads").startSpan("index");
     * span.addEvent("file.indexed");
     * span.end();
     * await provider.shutdown();
     * await mtel.shutdown();
     * ```
     */
    onEnd(span: RecordedSpan) {
      const saved = scopes.get(span);
      if (!saved) return;
      scopes.delete(span);
      const { record, emitter } = saved;
      emitter.track(pending);
      const capture = (entry: Captured) => emitter.capture(correlate(entry, saved.span));
      capture(record);
      const scope = span.instrumentationScope;
      const resource = span.resource;
      for (const event of span.events) {
        const attributes = (event.attributes ?? {}) as Body;
        capture({
          context: record.context,
          name: event.name,
          time: timestamp(event.time),
          native: {
            scope,
            resource,
            attributes,
            event: true,
            droppedAttributesCount: event.droppedAttributesCount,
          },
          body: attributes,
        });
      }
      const elapsed = (span.endTime[0] - span.startTime[0]) * 1e9 + span.endTime[1] - span.startTime[1];
      const { droppedAttributesCount, droppedEventsCount, droppedLinksCount } = span;
      const attributes = span.attributes as Body;
      capture({
        context: record.context,
        name: "span.ended",
        time: timestamp(span.endTime),
        native: { scope, resource, attributes, droppedAttributesCount },
        body: {
          ...spanBody(span),
          ...(elapsed >= 0 && Number.isFinite(elapsed) && { duration_s: elapsed / 1e9 }),
          status: ["unset", "ok", "error"][span.status.code],
          ...(span.status.message && { status_message: span.status.message }),
          attributes,
          ...(droppedAttributesCount && { dropped_attributes_count: droppedAttributesCount }),
          ...(droppedEventsCount && { dropped_events_count: droppedEventsCount }),
          ...(droppedLinksCount && { dropped_links_count: droppedLinksCount }),
          links: span.links.map(({ context, attributes, droppedAttributesCount }) => ({
            trace_id: context.traceId,
            span_id: context.spanId,
            ...traceDetails(context),
            attributes: (attributes ?? {}) as Body,
            ...(droppedAttributesCount && { dropped_attributes_count: droppedAttributesCount }),
          })),
        },
      });
    },
    /**
     * Drain pending writes for captured spans.
     *
     * @example
     * ```ts
     * import { TracerProvider } from "@opentelemetry/sdk-trace";
     * import { spanProcessor } from "@monotelemetry/node/opentelemetry";
     * const processor = spanProcessor();
     * const provider = new TracerProvider({ spanProcessors: [processor] });
     * await provider.forceFlush();
     * await provider.shutdown();
     * ```
     */
    forceFlush: flush,
    /**
     * Flush the processor when the provider stops. Close application emitters separately.
     *
     * @example
     * ```ts
     * import { TracerProvider } from "@opentelemetry/sdk-trace";
     * import { spanProcessor } from "@monotelemetry/node/opentelemetry";
     * const processor = spanProcessor();
     * const provider = new TracerProvider({ spanProcessors: [processor] });
     * await provider.shutdown();
     * ```
     */
    shutdown: flush,
  };
}
