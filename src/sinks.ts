import { types } from "node:util";
import { remoteTrace } from "./context.js";
import type { Event } from "./index.js";
import { runtime } from "./runtime.js";
import { reporting, traceContext } from "./trace.js";

export interface Sink {
  enabled?(name: string): boolean;
  emit(record: Event): void;
  flush?(): void | Promise<void>;
  shutdown?(): void | Promise<void>;
}

export type Output = Sink | ((record: Event) => void);

function enabled(sink: Output, name: string): boolean {
  return typeof sink === "function" || (sink.enabled?.(name) ?? true);
}

const prepare = Symbol.for("@monotelemetry/node.select.v1");

export function select(sink: Output, name: string): Output | undefined {
  if (typeof sink === "function") return sink;
  if (prepare in sink) return (sink as Router)[prepare](name);
  return enabled(sink, name) ? sink : undefined;
}

export function write(sink: Output, record: Event): void {
  const result: unknown = typeof sink === "function" ? sink(structuredClone(record)) : sink.emit(record);
  if (types.isPromise(result)) reporting.getStore()?.trackWrite?.(result);
}

abstract class Router implements Sink {
  abstract [prepare](name: string): Output | undefined;

  emit(record: Event): void {
    const target = this[prepare](record.name);
    if (target) write(target, record);
  }
}

abstract class Wrapper extends Router {
  constructor(readonly sink: Output) {
    super();
    runtime.children.set(this, [sink]);
  }

  enabled(name: string): boolean {
    return enabled(this.sink, name);
  }
}

export class MultiSink extends Router {
  readonly sinks: readonly Output[];

  constructor(...sinks: Output[]) {
    super();
    this.sinks = sinks;
    runtime.children.set(this, sinks);
  }

  enabled(name: string): boolean {
    try {
      return this.sinks.some((sink) => enabled(sink, name));
    } catch {
      return true;
    }
  }

  [prepare](name: string): Output | undefined {
    const selected: Output[] = [];
    const errors: unknown[] = [];
    for (const sink of this.sinks) {
      try {
        const target = select(sink, name);
        if (target) selected.push(target);
      } catch (error) {
        errors.push(error);
      }
    }
    if (!selected.length && !errors.length) return;
    return {
      emit(record) {
        for (const sink of selected) {
          try {
            write(sink, typeof sink === "function" ? record : structuredClone(record));
          } catch (error) {
            errors.push(error);
          }
        }
        if (errors.length === 1) throw errors[0];
        if (errors.length > 1) throw new AggregateError(errors, "Multiple sinks failed");
      },
    };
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

  [prepare](name: string) {
    return this.accepts(name) ? select(this.sink, name) : undefined;
  }
}

export class FilterSink extends Wrapper {
  constructor(
    sink: Output,
    private readonly accepts: (event: Event) => boolean,
  ) {
    super(sink);
  }

  [prepare](name: string) {
    const target = select(this.sink, name);
    if (!target) return;
    return {
      emit: (record: Event) => {
        if (this.accepts(record)) write(target, record);
      },
    };
  }
}

export class TraceIdSink extends Wrapper {
  [prepare](name: string) {
    const target = select(this.sink, name);
    if (!target) return;
    return {
      emit(record: Event) {
        if (!Object.hasOwn(record.context, "trace_id")) {
          const origin = reporting.getStore();
          const id =
            origin?.span?.traceId ?? traceContext()?.traceId ?? remoteTrace()?.parent.slice(3, 35);
          if (id) record = { ...record, context: { ...record.context, trace_id: id } };
        }
        write(target, record);
      },
    };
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
      if (action === "shutdown" && output.shutdown) await output.shutdown();
      else await output.flush?.();
    }),
  );
  const errors = results.filter((r) => r.status === "rejected").map((r) => r.reason);
  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) throw new AggregateError(errors, "Multiple sinks failed");
}
