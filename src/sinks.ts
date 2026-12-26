import { types } from "node:util";
import { remoteTrace } from "./context.js";
import type { Event, Source } from "./index.js";
import { runtime } from "./runtime.js";
import { reporting, traceContext } from "./trace.js";

export interface Sink {
  enabled?(name: string): boolean;
  emit(record: Event): void | Promise<void>;
  flush?(): void | Promise<void>;
  shutdown?(): void | Promise<void>;
}

export function snapshot<T extends Event | Source>(value: T): T {
  return JSON.parse(JSON.stringify(value));
}

export function checkSink(sink: Sink): void {
  if (typeof sink?.emit !== "function") throw new TypeError("Expected a sink with emit(event)");
}

function enabled(sink: Sink, name: string): boolean {
  return sink.enabled?.(name) ?? true;
}

const prepare = Symbol.for("@monotelemetry/node.select.v1");

export function select(sink: Sink, name: string): Sink | undefined {
  if (prepare in sink) return (sink as Router)[prepare](name);
  return enabled(sink, name) ? sink : undefined;
}

function report(errors: unknown[]): void {
  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) throw new AggregateError(errors, "Multiple sinks failed");
}

async function settle(pending: Promise<void>[], errors: unknown[]): Promise<void> {
  for (const result of await Promise.allSettled(pending)) {
    if (result.status === "rejected") errors.push(result.reason);
  }
  report(errors);
}

abstract class Router implements Sink {
  abstract [prepare](name: string): Sink | undefined;

  emit(record: Event): void | Promise<void> {
    return this[prepare](record.name)?.emit(snapshot(record));
  }
}

abstract class Wrapper extends Router {
  constructor(readonly sink: Sink) {
    super();
    checkSink(sink);
    runtime.children.set(this, [sink]);
  }

  enabled(name: string): boolean {
    return enabled(this.sink, name);
  }
}

export class MultiSink extends Router {
  readonly sinks: readonly Sink[];

  constructor(...sinks: Sink[]) {
    super();
    sinks.forEach(checkSink);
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

  [prepare](name: string): Sink | undefined {
    const selected: Sink[] = [];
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
        const pending: Promise<void>[] = [];
        for (const [index, sink] of selected.entries()) {
          try {
            const result = sink.emit(index === selected.length - 1 ? record : structuredClone(record));
            if (types.isPromise(result)) pending.push(result);
          } catch (error) {
            errors.push(error);
          }
        }
        if (!pending.length) return report(errors);
        return settle(pending, errors);
      },
    };
  }
}

export class NameFilterSink extends Wrapper {
  constructor(
    sink: Sink,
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
    sink: Sink,
    private readonly accepts: (event: Event) => boolean,
  ) {
    super(sink);
  }

  [prepare](name: string) {
    const target = select(this.sink, name);
    if (!target) return;
    return {
      emit: (record: Event) => {
        if (this.accepts(record)) return target.emit(record);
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
        return target.emit(record);
      },
    };
  }
}

export async function finish(sink: Sink, action: "flush" | "shutdown"): Promise<void> {
  const outputs = new Set<Sink>();
  function visit(output: Sink) {
    const children = runtime.children.get(output);
    if (children) children.forEach(visit);
    else outputs.add(output);
  }
  visit(sink);
  await settle([...outputs].map(async (output) => {
    if (action === "shutdown" && output.shutdown) await output.shutdown();
    else await output.flush?.();
  }), []);
}
