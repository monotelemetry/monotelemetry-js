import { addContext } from "./context.js";
import type { Event } from "./index.js";
import { incomingTraceId } from "./propagation.js";
import { prepare, select, Wrapper } from "./sinks.js";

export abstract class TraceIdWrapper extends Wrapper {
  protected abstract traceId(): string | undefined;

  [prepare](name: string) {
    const target = select(this.sink, name);
    if (!target) return;
    return {
      emit: (record: Event) => {
        const id = this.traceId();
        return target.emit(id ? addContext(record, "trace_id", id) : record);
      },
    };
  }
}

/**
 * Fill a missing context.trace_id from a forwarded W3C traceparent.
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
export class TraceIdSink extends TraceIdWrapper {
  protected traceId() {
    return incomingTraceId();
  }
}
