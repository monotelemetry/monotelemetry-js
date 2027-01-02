import type { Context, ContextManager, SpanContext } from "@opentelemetry/api";
import type { Fields } from "./context.js";
import type { Event } from "./index.js";
import { reporting } from "./runtime.js";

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
  return tracingSuppressed();
}

export function tracingSuppressed() {
  const active = tracing();
  return !!active?.hooks.isTracingSuppressed(active.context.active());
}

export function withoutTracing<T>(write: () => T): T {
  const active = tracing();
  if (!active) return write();
  const { context, hooks } = active;
  return context.with(hooks.suppressTracing(context.active()), write);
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

export function spanSummary(record: Event) {
  return (
    record.name === "span" &&
    typeof record.body.span_name === "string" &&
    typeof record.body.kind === "string"
  );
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
