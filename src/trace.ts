import type { Context, ContextManager, SpanContext } from "@opentelemetry/api";
import type { Captured, NativeRecord } from "./adapters.js";
import type { Fields } from "./context.js";
import { reporting, runtime } from "./runtime.js";

interface TraceHooks {
  isTracingSuppressed(context: Context): boolean;
  suppressTracing(context: Context): Context;
}

interface Peers {
  api?: () => typeof import("@opentelemetry/api");
  core?: () => TraceHooks;
}

const peersKey = Symbol.for("@monotelemetry/node.otel.v1");
const peersHost = globalThis as typeof globalThis & { [peersKey]?: Peers };
const peers: Peers = (peersHost[peersKey] ??= {});

function optional<T>(name: string): (() => T) | undefined {
  try {
    require.resolve(name);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "MODULE_NOT_FOUND") return;
    throw error;
  }
  let loaded: T;
  return () => (loaded ??= require(name) as T);
}

peers.api ??= optional("@opentelemetry/api");
peers.core ??= optional("@opentelemetry/core");

const registryKey = Symbol.for("opentelemetry.js.api.1");
const host = globalThis as typeof globalThis & {
  [registryKey]?: { version: string; context?: ContextManager };
};

function contextManager(api: typeof import("@opentelemetry/api")) {
  const registered = host[registryKey];
  if (registered?.version.startsWith("1.9.") && registered.context) return registered.context;
  return api.context;
}

const marker = Symbol();
let probe: Context | undefined;
let hooks: TraceHooks | undefined;

function tracing() {
  const api = peers.api?.();
  if (!api || !peers.core) return;
  const context = contextManager(api);
  if (!hooks) {
    probe ??= api.ROOT_CONTEXT.setValue(marker, true);
    if (!context.with(probe, () => context.active().getValue(marker))) return;
    hooks = peers.core();
  }
  return { context, hooks };
}

export function suppressed(): boolean {
  if (reporting.getStore()) return true;
  const active = tracing();
  return !!active?.hooks.isTracingSuppressed(active.context.active());
}

export function suppressDeliveryTracing() {
  runtime.withoutInstrumentation ??= (write) => {
    const active = tracing();
    if (!active) return write();
    const { context, hooks } = active;
    return context.with(hooks.suppressTracing(context.active()), write);
  };
}

export function traceContext(span?: SpanContext) {
  const api = peers.api?.();
  if (!api) return;
  span ??= api.trace.getSpanContext(contextManager(api).active());
  if (!span || !api.isSpanContextValid(span)) return;
  const flags = span.traceFlags;
  if (!Number.isInteger(flags) || flags < 0 || flags > 255) return;
  return span;
}

export function currentSpan() {
  const native = reporting.getStore()?.native as (NativeRecord & { span?: SpanContext }) | undefined;
  return native ? native.span : traceContext();
}

export function withSpanIds(fields: Fields, span: SpanContext): Fields {
  const hasTrace = Object.hasOwn(fields, "trace_id");
  const hasSpan = Object.hasOwn(fields, "span_id");
  if (hasTrace && hasSpan) return fields;
  if ((hasTrace && fields.trace_id !== span.traceId) || (hasSpan && fields.span_id !== span.spanId)) {
    return fields;
  }
  return { trace_id: span.traceId, span_id: span.spanId, ...fields };
}

export function correlate(record: Captured, span: SpanContext | undefined): Captured {
  if (!span) return record;
  const native = { ...record.native, span };
  return {
    ...record,
    native,
    context: withSpanIds(record.context, span),
  };
}
