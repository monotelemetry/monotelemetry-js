import type { SpanContext } from "@opentelemetry/api";
import type { Flush } from "./adapters.js";
import { context, type Fields } from "./context.js";
import type { Emitter } from "./emitter.js";
import type { Body, Event } from "./index.js";
import { current, delivery, type Emitter as Output } from "./runtime.js";
import { suppressed, traceContext, withoutTracing, withSpanIds } from "./trace.js";

/** @inline */
type Time = readonly [number, number];
/** @inline */
type Attributes = Record<string, unknown>;

/** @inline */
export interface RecordedSpan {
  name: string;
  kind: number;
  startTime: Time;
  endTime: Time;
  spanContext(): SpanContext;
  parentSpanContext?: SpanContext;
  parentSpanId?: string;
  instrumentationScope: { name: string; version?: string; schemaUrl?: string; attributes?: Attributes };
  resource?: { attributes: Attributes; schemaUrl?: string | undefined };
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
export function spanProcessor(app?: Emitter) {
  const bound = app?.run(current);
  if (bound) {
    const guard = (bound.delivery ??= { run: withoutTracing, users: 0 });
    guard.users++;
  }
  let closed = false;
  const scopes = new WeakMap<RecordedSpan, { emitter: Output; context: Fields; span?: SpanContext }>();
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
      if (closed || suppressed()) return;
      const emitter = bound ?? current();
      if (!emitter) return;
      scopes.set(span, { emitter, context: context(), span: traceContext(span.spanContext()) });
    },
    /**
     * Emit a completed span at its end time and each span event at its own time.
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
      if (closed || !saved) return;
      scopes.delete(span);
      const { emitter } = saved;
      emitter.track(pending);
      const capture = (event: Event) => delivery.run(withoutTracing, () => emitter.capture(event));
      const scope = span.instrumentationScope;
      const fields = saved.span ? withSpanIds(saved.context, saved.span) : saved.context;
      const source = (attributes: Body, dropped?: number) => {
        const file = attributes["code.file.path"];
        const line = attributes["code.line.number"];
        const located =
          typeof file === "string" &&
          file &&
          typeof line === "number" &&
          Number.isSafeInteger(line) &&
          line > 0;
        return {
          component: scope.name,
          ...(scope.version && { scope_version: scope.version }),
          ...(scope.schemaUrl && { scope_schema_url: scope.schemaUrl }),
          ...(scope.attributes &&
            Object.keys(scope.attributes).length && { scope_attributes: scope.attributes as Body }),
          ...(span.resource?.schemaUrl && { resource_schema_url: span.resource.schemaUrl }),
          ...(span.resource &&
            Object.keys(span.resource.attributes).length && { resource: span.resource.attributes as Body }),
          ...(dropped && { dropped_attributes_count: dropped }),
          ...(located && { code_location: `${file}:${line}` }),
        };
      };
      const elapsed = (span.endTime[0] - span.startTime[0]) * 1e9 + span.endTime[1] - span.startTime[1];
      const { droppedAttributesCount, droppedEventsCount, droppedLinksCount } = span;
      const attributes = span.attributes as Body;
      capture({
        context: fields,
        name: "span",
        time: timestamp(span.endTime),
        source: source(attributes),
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
      for (const event of span.events) {
        const attributes = (event.attributes ?? {}) as Body;
        capture({
          context: fields,
          name: event.name,
          time: timestamp(event.time),
          source: {
            ...source(attributes, event.droppedAttributesCount),
            trace_flags: span.spanContext().traceFlags,
          },
          body: attributes,
        });
      }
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
    shutdown() {
      if (!closed) {
        closed = true;
        if (bound?.delivery && --bound.delivery.users === 0) delete bound.delivery;
      }
      return flush();
    },
  };
}
