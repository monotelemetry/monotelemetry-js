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

export class TraceIdSink extends TraceIdWrapper {
  protected traceId() {
    return incomingTraceId();
  }
}
