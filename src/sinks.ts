import { types } from "node:util";
import { warn } from "./diagnostics.js";
import type { Body, Event } from "./index.js";
import { immediateEncoders, runtime } from "./runtime.js";

/**
 * A destination for records. Return a promise when the emitter should track asynchronous delivery.
 * Use MapSink and FilterSink to change what an existing destination receives. The emitter
 * can drain sinks inside built-in wrappers. A custom sink manages its own buffers.
 */
export interface Sink {
  /**
   * Optionally reject names before a record is built.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const sink: mtel.Sink = {
   *   enabled: name => name === "file.uploaded",
   *   emit: record => console.log(record.name),
   * };
   * ```
   */
  enabled?(name: string): boolean;
  /**
   * Deliver a snapshot that can be retained for asynchronous work. The emitter isolates thrown errors and rejected promises.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const sink: mtel.Sink = { emit(record) { console.log(record.context); } };
   * const app = mtel.createEmitter({ source: {}, sink });
   * app.event("file.uploaded");
   * await app.shutdown();
   * ```
   */
  emit(record: Event): void | Promise<void>;
  /**
   * Finish pending writes while keeping the destination available.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const buffer: mtel.Event[] = [];
   * const sink: mtel.Sink = {
   *   emit(record) { buffer.push(record); },
   *   flush() { console.log(buffer.splice(0)); },
   * };
   * ```
   */
  flush?(): void | Promise<void>;
  /**
   * Drain pending writes and release resources owned by this sink when its last emitter shuts down.
   * Leave caller-provided clients and streams open.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const sink: mtel.Sink = {
   *   emit(record) { console.log(record.name); },
   *   shutdown() { console.log("Finished writing events"); },
   * };
   * ```
   */
  shutdown?(): void | Promise<void>;
}

function terminalLabel(value: string) {
  return JSON.stringify(value).slice(1, -1);
}

/** Write UTC time, event name, body and context fields to standard error. */
export class TerminalSink implements Sink {
  static {
    immediateEncoders.add(this.prototype.emit);
  }

  /** Whether output includes terminal colors. */
  readonly color: boolean;
  /** Whether to include source fields. Defaults to false. */
  readonly showSource: boolean;

  /**
   * Show source fields on request. Color defaults to terminal detection and honors NO_COLOR.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const sink = new mtel.TerminalSink({ showSource: true, color: false });
   * ```
   */
  constructor(options: { color?: boolean; showSource?: boolean } = {}) {
    this.color = options.color ?? (process.stderr.isTTY === true && process.env.NO_COLOR === undefined);
    this.showSource = options.showSource ?? false;
  }

  /**
   * Print one event to standard error.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const record = {
   *   time: new Date().toISOString(), name: "file.uploaded",
   *   body: { size_bytes: 4096 }, source: { service: "uploads" }, context: { file_id: "F42" },
   * };
   * new mtel.TerminalSink().emit(record);
   * ```
   */
  emit(record: Event) {
    const time = new Date(record.time).toISOString();
    const name = terminalLabel(record.name);
    const parts = this.color ? ["\x1b[2m" + time + "\x1b[0m", "\x1b[1;32m" + name + "\x1b[0m"] : [time, name];
    const fields = (values: Body) => {
      for (const [key, value] of Object.entries(values)) {
        if (value === undefined) continue;
        const label = terminalLabel(key) + "=";
        let encoded;
        try {
          encoded = JSON.stringify(value);
        } catch (error) {
          warn("TerminalSink could not encode a field", error);
        }
        parts.push((this.color ? "\x1b[2m" + label + "\x1b[0m" : label) + (encoded ?? "null"));
      }
    };
    fields(record.body);
    if (this.showSource) fields(record.source);
    fields(record.context);
    process.stderr.write(parts.join(" ") + "\n");
  }
}

function recoverFields(fields: Body, error: unknown, sink: string): Body {
  if (typeof fields.toJSON === "function") throw error;
  return Object.fromEntries(
    Object.keys(fields).flatMap((key) => {
      try {
        const encoded = JSON.stringify({ [key]: fields[key] });
        return Object.entries(JSON.parse(encoded) as Body);
      } catch (cause) {
        warn(`${sink} field JSON encoding failed, using null`, cause);
        return [[key, null]];
      }
    }),
  );
}

export function snapshotSource(source: Body): Body {
  try {
    return JSON.parse(JSON.stringify(source));
  } catch (error) {
    return recoverFields(source, error, "Emitter");
  }
}

export function encode(record: Event, sink: string): string {
  try {
    return JSON.stringify(record);
  } catch (error) {
    if ("toJSON" in record && typeof record.toJSON === "function") throw error;
    return JSON.stringify({
      ...record,
      body: recoverFields(record.body, error, sink),
      source: recoverFields(record.source, error, sink),
    });
  }
}

export function snapshot(record: Event): Event {
  return JSON.parse(encode(record, "Emitter"));
}

export function checkSink(sink: Sink): void {
  if (typeof sink?.emit !== "function") throw new TypeError("Expected a sink with emit(event)");
}

function enabled(sink: Sink, name: string): boolean {
  return sink.enabled?.(name) ?? true;
}

/** @internal */
export const prepare = Symbol.for("@monotelemetry/node.select.v1");

export function select(sink: Sink, name: string): Sink | undefined {
  if (prepare in sink) return (sink as Router)[prepare](name);
  return enabled(sink, name) ? sink : undefined;
}

abstract class Router implements Sink {
  /** @internal */
  abstract [prepare](name: string): Sink | undefined;

  /**
   * Forward a complete record to the destinations selected for it.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const record = {
   *   time: new Date().toISOString(), name: "file.uploaded",
   *   body: { size_bytes: 4096 }, source: { service: "uploads" }, context: { file_id: "F42" },
   * };
   * async function forward(sink: mtel.Sink) {
   *   if (sink.enabled?.(record.name) !== false) await sink.emit(record);
   * }
   * await forward(new mtel.TerminalSink());
   * ```
   */
  emit(record: Event): void | Promise<void> {
    return this[prepare](record.name)?.emit(snapshot(record));
  }
}

export abstract class Wrapper extends Router implements Sink {
  readonly #sink: Sink;

  /**
   * Wrap a destination for per-event processing.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * import { TraceIdSink } from "@monotelemetry/node/tracecontext";
   * const sink = new TraceIdSink(new mtel.TerminalSink());
   * ```
   */
  constructor(sink: Sink) {
    super();
    checkSink(sink);
    this.#sink = sink;
    runtime.children.set(this, [sink]);
  }

  /** @internal */
  [prepare](name: string): Sink | undefined {
    return select(this.#sink, name);
  }

  /**
   * Check whether the wrapped destination accepts this name.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * import { SpanContextSink, SuppressTracingSink } from "@monotelemetry/node/opentelemetry";
   * import { TraceIdSink } from "@monotelemetry/node/tracecontext";
   * const output = new mtel.TerminalSink();
   * for (const sink of [new TraceIdSink(output), new SpanContextSink(output), new SuppressTracingSink(output)]) {
   *   console.log(sink.enabled("file.uploaded"));
   * }
   * ```
   */
  enabled(name: string): boolean {
    return enabled(this.#sink, name);
  }
}

/** Send a separate record copy to each selected destination and isolate delivery failures. */
export class MultiSink extends Router implements Sink {
  readonly #sinks: readonly Sink[];

  /**
   * Combine any number of sinks.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const names: string[] = [];
   * const archive: mtel.Sink = { emit(record) { names.push(record.name); } };
   * const sink = new mtel.MultiSink(new mtel.TerminalSink(), archive);
   * const app = mtel.createEmitter({ source: {}, sink });
   * app.event("file.uploaded");
   * await app.shutdown();
   * ```
   */
  constructor(...sinks: Sink[]) {
    super();
    sinks.forEach(checkSink);
    this.#sinks = sinks;
    runtime.children.set(this, sinks);
  }

  /**
   * Check whether at least one destination accepts this name.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const names: string[] = [];
   * const archive: mtel.Sink = { emit(record) { names.push(record.name); } };
   * const sink = new mtel.MultiSink(new mtel.TerminalSink(), archive);
   * console.log(sink.enabled("file.uploaded"));
   * ```
   */
  enabled(name: string): boolean {
    try {
      return this.#sinks.some((sink) => enabled(sink, name));
    } catch {
      return true;
    }
  }

  /** @internal */
  [prepare](name: string): Sink | undefined {
    const selected: Sink[] = [];
    for (const sink of this.#sinks) {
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
              pending.push(result.catch((error) => warn("could not deliver an event to a sink", error)));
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

/**
 * Transform an event for one destination before it checks the name. Nested JSON
 * values are isolated from the caller, other destinations and later events.
 * TypeScript treats the input as readonly. Return a new event with the changed fields.
 */
export class MapSink extends Wrapper implements Sink {
  /**
   * Apply a transformation once per event and share the destination's lifecycle.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const sink = new mtel.MapSink(new mtel.TerminalSink(), event => ({...event, name:"public"}));
   * const app = mtel.createEmitter({source:{}, sink});
   * app.event("internal");
   * await app.shutdown();
   * ```
   */
  constructor(
    sink: Sink,
    private readonly transform: (event: Event) => Event,
  ) {
    super(sink);
  }

  /**
   * Defer selection until the transformed name is available.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const sink = new mtel.MapSink(new mtel.TerminalSink(), event => event);
   * sink.enabled("internal");
   * ```
   */
  override enabled(_name: string): boolean {
    return true;
  }

  /** @internal */
  override [prepare]() {
    return {
      emit: (record: Event) => {
        const mapped = this.transform(record);
        return super[prepare](mapped.name)?.emit(mapped);
      },
    };
  }
}

type Filter =
  { by: "name"; accepts: (name: string) => boolean } | { by: "event"; accepts: (event: Event) => boolean };

/** Select records for a destination by name or by their complete contents. */
export class FilterSink extends Wrapper implements Sink {
  /**
   * Filter on the name before the emitter builds the record.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const uploads = mtel.FilterSink.byName(
   *   new mtel.TerminalSink(), name => name === "file.uploaded",
   * );
   * ```
   */
  static byName(sink: Sink, accepts: (name: string) => boolean): FilterSink {
    return new FilterSink(sink, { by: "name", accepts });
  }

  /**
   * Filter after the body, source and context are available.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const selected = mtel.FilterSink.byEvent(
   *   new mtel.TerminalSink(), event => event.context.file_id === "F42",
   * );
   * ```
   */
  static byEvent(sink: Sink, accepts: (event: Event) => boolean): FilterSink {
    return new FilterSink(sink, { by: "event", accepts });
  }

  private constructor(
    sink: Sink,
    private readonly filter: Filter,
  ) {
    super(sink);
    if (typeof filter?.accepts !== "function") {
      throw new TypeError("Use FilterSink.byName or FilterSink.byEvent with a predicate");
    }
  }

  /**
   * Check name filters and the wrapped sink. Full-record predicates run at delivery.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const uploads = mtel.FilterSink.byName(
   *   new mtel.TerminalSink(), name => name === "file.uploaded",
   * );
   * console.log(uploads.enabled("file.indexed"));
   * ```
   */
  override enabled(name: string): boolean {
    return (this.filter.by !== "name" || this.filter.accepts(name)) && super.enabled(name);
  }

  /** @internal */
  override [prepare](name: string) {
    const filter = this.filter;
    if (filter.by === "name") return filter.accepts(name) ? super[prepare](name) : undefined;
    const target = super[prepare](name);
    if (!target) return;
    return {
      emit(record: Event) {
        if (filter.accepts(record)) return target.emit(record);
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
