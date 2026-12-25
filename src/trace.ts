import { isSpanContextValid, type SpanContext } from "@opentelemetry/api";
import { trace } from "otel-api-1-9";

export function traceContext(span: SpanContext | undefined = trace.getActiveSpan()?.spanContext()) {
  if (!span || !isSpanContextValid(span)) return;
  const flags = span.traceFlags;
  if (!Number.isInteger(flags) || flags < 0 || flags > 255) return;
  return span;
}
