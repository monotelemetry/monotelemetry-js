import { AsyncLocalStorage } from "node:async_hooks";
import { isSpanContextValid, type SpanContext } from "@opentelemetry/api";
import { context as otel, ROOT_CONTEXT, trace } from "otel-api-1-9";
import type { NativeRecord } from "./adapters.js";
import type { Fields } from "./context.js";

export type { SpanContext };
export type Remote = { parent: string; state?: string };

interface Origin {
  span?: SpanContext;
  native?: NativeRecord;
}

export const reporting = new AsyncLocalStorage<Origin>();

const marker = Symbol();
const probe = ROOT_CONTEXT.setValue(marker, true);
let hooks: typeof import("@opentelemetry/core") | undefined;

function tracing() {
  if (hooks) return hooks;
  if (!otel.with(probe, () => otel.active().getValue(marker))) return;
  hooks = require("@opentelemetry/core") as typeof import("@opentelemetry/core");
  return hooks;
}

export function suppressed(): boolean {
  return !!reporting.getStore() || !!tracing()?.isTracingSuppressed(otel.active());
}

export function deliver<T>(write: () => T, origin: Origin = {}): T {
  const api = tracing();
  if (!api) return reporting.run(origin, write);
  return otel.with(api.suppressTracing(otel.active()), () => reporting.run(origin, write));
}

export function traceContext(span: SpanContext | undefined = trace.getActiveSpan()?.spanContext()) {
  if (!span || !isSpanContextValid(span)) return;
  const flags = span.traceFlags;
  if (!Number.isInteger(flags) || flags < 0 || flags > 255) return;
  return span;
}

export function withSpan(fields: Fields, span: SpanContext): Fields {
  return { trace_id: span.traceId, span_id: span.spanId, ...fields };
}
