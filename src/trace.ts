import type { Context, ContextManager, SpanContext } from "@opentelemetry/api";
import type { Fields } from "./context.js";
import { runtime, type Origin } from "./runtime.js";

export type { SpanContext };
export const { reporting } = runtime;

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

runtime.api ??= optional("@opentelemetry/api");
runtime.core ??= optional("@opentelemetry/core");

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
let hooks: typeof import("@opentelemetry/core") | undefined;

function tracing() {
  const api = runtime.api?.();
  if (!api || !runtime.core) return;
  const context = contextManager(api);
  if (!hooks) {
    probe ??= api.ROOT_CONTEXT.setValue(marker, true);
    if (!context.with(probe, () => context.active().getValue(marker))) return;
    hooks = runtime.core();
  }
  return { context, hooks };
}

export function suppressed(): boolean {
  if (reporting.getStore()) return true;
  const active = tracing();
  return !!active?.hooks.isTracingSuppressed(active.context.active());
}

export function deliver<T>(write: () => T, origin: Origin = {}): T {
  const active = tracing();
  if (!active) return reporting.run(origin, write);
  const { context, hooks } = active;
  return context.with(hooks.suppressTracing(context.active()), () => reporting.run(origin, write));
}

export function traceContext(span?: SpanContext) {
  const api = runtime.api?.();
  if (!api) return;
  span ??= api.trace.getSpanContext(contextManager(api).active());
  if (!span || !api.isSpanContextValid(span)) return;
  const flags = span.traceFlags;
  if (!Number.isInteger(flags) || flags < 0 || flags > 255) return;
  return span;
}

export function withSpan(fields: Fields, span: SpanContext): Fields {
  return { trace_id: span.traceId, span_id: span.spanId, ...fields };
}
