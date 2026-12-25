import { remoteTrace } from "./context.js";
import type { Event } from "./index.js";
import { runtime } from "./runtime.js";
import { reporting, traceContext } from "./trace.js";

export interface Sink {
  enabled?(name: string): boolean;
  emit(record: Event): void;
}

export type Output = Sink | ((record: Event) => void);

function enabled(sink: Output, name: string): boolean {
  return typeof sink === "function" || (sink.enabled?.(name) ?? true);
}

export function write(sink: Output, record: Event): void {
  if (typeof sink === "function") sink(structuredClone(record));
  else sink.emit(record);
}

abstract class Wrapper implements Sink {
  constructor(readonly sink: Output) {
    runtime.children.set(this, [sink]);
  }

  enabled(name: string): boolean {
    return enabled(this.sink, name);
  }

  abstract emit(record: Event): void;
}

export class MultiSink implements Sink {
  readonly sinks: readonly Output[];

  constructor(...sinks: Output[]) {
    this.sinks = sinks;
    runtime.children.set(this, sinks);
  }

  enabled(name: string): boolean {
    return this.sinks.some((sink) => enabled(sink, name));
  }

  emit(record: Event): void {
    const errors: unknown[] = [];
    for (const sink of this.sinks) {
      try {
        if (!enabled(sink, record.name)) continue;
        if (typeof sink === "function") sink(structuredClone(record));
        else sink.emit(structuredClone(record));
      } catch (error) {
        errors.push(error);
      }
    }
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) throw new AggregateError(errors, "Multiple sinks failed");
  }
}

export class NameFilterSink extends Wrapper {
  constructor(
    sink: Output,
    private readonly accepts: (name: string) => boolean,
  ) {
    super(sink);
  }

  override enabled(name: string): boolean {
    return this.accepts(name) && super.enabled(name);
  }

  emit(record: Event): void {
    if (this.accepts(record.name)) write(this.sink, record);
  }
}

export class FilterSink extends Wrapper {
  constructor(
    sink: Output,
    private readonly accepts: (event: Event) => boolean,
  ) {
    super(sink);
  }

  emit(record: Event): void {
    if (this.accepts(record)) write(this.sink, record);
  }
}

export class TraceIdSink extends Wrapper {
  emit(record: Event): void {
    if (!Object.hasOwn(record.context, "trace_id")) {
      const origin = reporting.getStore();
      const id =
        origin?.span?.traceId ?? traceContext()?.traceId ?? remoteTrace()?.parent.slice(3, 35);
      if (id) record = { ...record, context: { ...record.context, trace_id: id } };
    }
    write(this.sink, record);
  }
}

export async function finish(sink: Output, action: "flush" | "shutdown"): Promise<void> {
  const outputs = new Set<Sink>();
  function visit(output: Output) {
    const children = runtime.children.get(output);
    if (children) children.forEach(visit);
    else if (typeof output !== "function") outputs.add(output);
  }
  visit(sink);
  const results = await Promise.allSettled(
    [...outputs].map(async (output) => {
      if (action === "flush" && "flush" in output && typeof output.flush === "function")
        await output.flush();
      if (action === "shutdown" && "shutdown" in output && typeof output.shutdown === "function")
        await output.shutdown();
    }),
  );
  const errors = results.filter((r) => r.status === "rejected").map((r) => r.reason);
  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) throw new AggregateError(errors, "Multiple sinks failed");
}
