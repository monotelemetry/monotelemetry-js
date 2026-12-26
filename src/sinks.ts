import { types } from "node:util";
import { pinoLevels } from "./adapters.js";
import { remoteTrace } from "./context.js";
import { warn } from "./diagnostics.js";
import type { Event, Source } from "./index.js";
import { runtime } from "./runtime.js";
import { reporting, traceContext } from "./trace.js";

export interface Sink {
  enabled?(name: string): boolean;
  emit(record: Event): void | Promise<void>;
  flush?(): void | Promise<void>;
  shutdown?(): void | Promise<void>;
}

const terminalColors = new Map([
  ["ERROR", 31],
  ["WARN", 33],
  ["INFO", 32],
  ["DEBUG", 35],
  ["TRACE", 90],
]);

function terminalLabel(value: string) {
  return JSON.stringify(value).slice(1, -1);
}

export class TerminalSink implements Sink {
  readonly color: boolean;
  readonly showSource: boolean;

  constructor(options: { color?: boolean; showSource?: boolean } = {}) {
    this.color = options.color ?? (process.stderr.isTTY === true && process.env.NO_COLOR === undefined);
    this.showSource = options.showSource ?? false;
  }

  emit(record: Event) {
    const native = reporting.getStore()?.native;
    const level = native?.logger ? native.level ?? record.body.level : undefined;
    const text = native?.logger === "pino" && typeof level === "number" ? pinoLevels.get(level) : level;
    const label = typeof text === "string" && text ? terminalLabel(text.toUpperCase()) : "EVENT";
    const tag = label.padEnd(5);
    const parts = [
      record.time,
      this.color ? "\x1b[" + (terminalColors.get(label) ?? 36) + "m" + tag + "\x1b[0m" : tag,
      terminalLabel(record.name),
    ];
    for (const [key, value] of Object.entries(record.body)) {
      if (key === "level" && label !== "EVENT" && value === level) continue;
      if (value !== undefined) parts.push(terminalLabel(key) + "=" + JSON.stringify(value));
    }
    for (const [key, value] of Object.entries(record.source)) {
      if (this.showSource || key === "component" || key === "code_location") {
        parts.push(terminalLabel(key) + "=" + JSON.stringify(value));
      }
    }
    for (const [key, value] of Object.entries(record.context)) {
      parts.push(terminalLabel(key) + "=" + JSON.stringify(value));
    }
    process.stderr.write(parts.join(" ") + "\n");
  }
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
    for (const sink of this.sinks) {
      try {
        const target = select(sink, name);
        if (target) selected.push(target);
      } catch (error) {
        warn("a sink could not filter an event", error);
      }
    }
    if (!selected.length) return;
    return {
      emit(record) {
        const pending: Promise<void>[] = [];
        for (const [index, sink] of selected.entries()) {
          try {
            const result = sink.emit(index === selected.length - 1 ? record : structuredClone(record));
            if (types.isPromise(result)) {
              pending.push(
                result.catch((error) => warn("could not deliver an event to a sink", error)),
              );
            }
          } catch (error) {
            warn("could not deliver an event to a sink", error);
          }
        }
        if (pending.length) return Promise.all(pending).then(() => {});
      },
    };
  }
}

type Filter =
  | { by: "name"; accepts: (name: string) => boolean }
  | { by: "event"; accepts: (event: Event) => boolean };

export class FilterSink extends Wrapper {
  static byName(sink: Sink, accepts: (name: string) => boolean): FilterSink {
    return new FilterSink(sink, { by: "name", accepts });
  }

  static byEvent(sink: Sink, accepts: (event: Event) => boolean): FilterSink {
    return new FilterSink(sink, { by: "event", accepts });
  }

  private constructor(sink: Sink, private readonly filter: Filter) {
    super(sink);
    if (typeof filter?.accepts !== "function") {
      throw new TypeError("Use FilterSink.byName or FilterSink.byEvent with a predicate");
    }
  }

  override enabled(name: string): boolean {
    return (this.filter.by !== "name" || this.filter.accepts(name)) && super.enabled(name);
  }

  [prepare](name: string) {
    const filter = this.filter;
    if (filter.by === "name") return filter.accepts(name) ? select(this.sink, name) : undefined;
    const target = select(this.sink, name);
    if (!target) return;
    return {
      emit(record: Event) {
        if (filter.accepts(record)) return target.emit(record);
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

const owners = (runtime.owners ??= new WeakMap<Sink, number>());

export function attach(sink: Sink): Set<Sink> {
  const outputs = new Set<Sink>();
  function visit(output: Sink) {
    const children = runtime.children.get(output);
    if (children) children.forEach(visit);
    else outputs.add(output);
  }
  visit(sink);
  for (const output of outputs) owners.set(output, (owners.get(output) ?? 0) + 1);
  return outputs;
}

export async function finish(outputs: Set<Sink>, action: "flush" | "shutdown"): Promise<void> {
  await Promise.all(
    [...outputs].map(async (output) => {
      try {
        if (action === "shutdown") {
          const count = owners.get(output) ?? 1;
          if (count === 1) {
            owners.delete(output);
            if (output.shutdown) return await output.shutdown();
          } else {
            owners.set(output, count - 1);
          }
        }
        await output.flush?.();
      } catch (error) {
        warn(`sink ${action} failed`, error);
      }
    }),
  );
}
