/**
 * Correlate events with incoming W3C headers without creating spans.
 * @packageDocumentation
 */

import type { Event } from "./index.js";
import { forwarded } from "./runtime.js";
import { prepare, Wrapper } from "./sinks.js";
import { spanSummary } from "./trace.js";

/**
 * Copy the forwarded W3C trace ID to ordinary events missing both trace_id and span_id.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * import { TraceIdSink } from "@monotelemetry/node/tracecontext";
 * const sink = new TraceIdSink(new mtel.TerminalSink());
 * const app = mtel.createEmitter({ source: {}, sink });
 * const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
 * import { receive } from "@monotelemetry/node/propagation";
 * receive({ traceparent }).run(() => app.event("file.uploaded"));
 * await app.shutdown();
 * ```
 */
export class TraceIdSink extends Wrapper {
  /** @internal */
  override [prepare](name: string) {
    const target = super[prepare](name);
    if (!target) return;
    return { emit: (record: Event) => target.emit(this.#enrich(record)) };
  }

  #enrich(record: Event) {
    const { context } = record;
    if (Object.hasOwn(context, "trace_id") || Object.hasOwn(context, "span_id") || spanSummary(record)) {
      return record;
    }
    const id = forwarded.getStore()?.parent.slice(3, 35);
    return id ? { ...record, context: { ...context, trace_id: id } } : record;
  }
}
