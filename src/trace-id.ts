import { addContext } from "./context.js";
import type { Event } from "./index.js";
import { incomingTraceId } from "./propagation.js";
import { prepare, select, Wrapper } from "./sinks.js";

export abstract class ContextWrapper extends Wrapper {
  protected abstract enrich(record: Event): Event;

  [prepare](name: string) {
    const target = select(this.sink, name);
    if (!target) return;
    return {
      emit: (record: Event) => target.emit(this.enrich(record)),
    };
  }
}

/**
 * Copy the forwarded W3C trace ID when both trace_id and span_id are absent from the event context.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * const sink = new mtel.TraceIdSink(new mtel.TerminalSink());
 * const app = mtel.createEmitter({ source: {}, sink });
 * const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
 * mtel.propagation().receive({ traceparent }).run(() => app.event("file.uploaded"));
 * await app.shutdown();
 * ```
 */
export class TraceIdSink extends ContextWrapper {
  protected enrich(record: Event) {
    if (Object.hasOwn(record.context, "span_id")) return record;
    const id = incomingTraceId();
    return id ? addContext(record, "trace_id", id) : record;
  }
}
