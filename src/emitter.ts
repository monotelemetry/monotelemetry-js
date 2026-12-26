import { basename, extname } from "node:path";
import type { Writable } from "node:stream";
import { types } from "node:util";
import { LogStream, type Captured, type Flush } from "./adapters.js";
import { BatchSink } from "./batch.js";
import { context, scope } from "./context.js";
import { warn } from "./diagnostics.js";
import { caughtValue } from "./errors.js";
import type { Body, Event, EventBody, Sink, Source, Value } from "./index.js";
import { current, runtime, type Emit, type Emitter } from "./runtime.js";
import { attach, checkSink, finish, select, snapshot, TerminalSink } from "./sinks.js";
import { deliver, reporting, traceContext, withSpan } from "./trace.js";

type Data<T> = T extends Value ? T
  : T extends (...args: never[]) => unknown ? never
  : T extends object ? { [K in keyof T]: Data<T[K]> }
  : never;

type Input<T, Kind extends "source" | "body"> =
  T extends readonly unknown[] | ((...args: never[]) => unknown) ? never : {
    [K in keyof T]: Kind extends "source" ? Data<T[K]>
      : K extends "error" ? unknown
      : Data<T[K]> | Error;
  };

export interface Options<T extends object = Source> {
  source: T & Input<T, "source">;
  sink: Sink;
}

function origin(source: Source, emit: Emit): Source {
  const caller: { stack?: string } = {};
  Error.captureStackTrace(caller, emit);
  const stack = caller.stack;
  if (typeof stack !== "string") return source;
  const line = stack.split("\n", 2)[1];
  const match = line?.match(/^\s*at (?:.*? \()?(.+):(\d+):\d+\)?$/);
  if (!match) return source;
  const file = basename(match[1]!);
  return {
    component: basename(file, extname(file)),
    code_location: `${file}:${match[2]}`,
    ...source,
  };
}

function eventBody(body: EventBody): Body {
  const fields = { ...body };
  for (const key of Object.keys(fields)) {
    const value = fields[key];
    if (key === "error" || types.isNativeError(value)) fields[key] = caughtValue(value);
  }
  return fields as Body;
}

function emitter<T extends object>(options: Options<T>): Emitter {
  if ("otlp" in options) {
    throw new TypeError("Pass an OpenTelemetrySink from @monotelemetry/node/opentelemetry as the sink");
  }
  if ("captureLocation" in options) {
    throw new TypeError("Source locations are recorded automatically");
  }
  const { sink } = options;
  checkSink(sink);
  const source = Object.freeze(snapshot((options.source ?? {}) as Source));
  const outputs = attach(sink);
  const processors = new Set<Set<Flush>>();
  const pendingWrites = new Set<Promise<void>>();
  let closing: Promise<void> | undefined;

  function failed(error: unknown) {
    warn("could not deliver an event to a sink", error);
  }

  function write(sink: Sink, record: Event) {
    const encodesImmediately =
      sink.emit === TerminalSink.prototype.emit || sink.emit === BatchSink.prototype.emit;
    const result = sink.emit(encodesImmediately ? record : snapshot(record));
    if (!types.isPromise(result)) return;
    const pending = result.catch(failed).finally(() => pendingWrites.delete(pending));
    pendingWrites.add(pending);
  }

  function destination(name: string): Sink | undefined {
    if (closing || reporting.getStore()) return;
    return reporting.run({}, () => select(sink, name));
  }

  async function drain(action: "flush" | "shutdown") {
    for (const pending of processors) pending.delete(flush);
    processors.clear();
    if (pendingWrites.size) await Promise.all(pendingWrites);
    await deliver(() => finish(outputs, action));
  }

  function flush() {
    return closing ?? drain("flush");
  }

  function emit(caller: Emit, name: string, body: EventBody = {}): void {
    try {
      const target = destination(name);
      if (!target || closing) return;
      deliver(
        () =>
          write(target, {
            time: new Date().toISOString(),
            name,
            body: eventBody(body),
            source: origin(source, caller),
            context: context(),
          }),
        { span: traceContext() },
      );
    } catch (error) {
      failed(error);
    }
  }

  return {
    source,
    emit,
    capture({ span: trace, native, ...record }: Captured) {
      try {
        const target = destination(record.name);
        if (!target || closing) return;
        if (trace) {
          record.context = withSpan(record.context, trace);
        }
        const origin: Record<string, Value> = {
          component: native.scope.name,
          ...record.source,
          ...source,
        };
        const file = native.attributes["code.file.path"];
        const line = native.attributes["code.line.number"];
        if (
          typeof file === "string" &&
          file &&
          typeof line === "number" &&
          Number.isSafeInteger(line) &&
          line > 0 &&
          !Object.hasOwn(origin, "code_location")
        ) {
          origin.code_location = `${file}:${line}`;
        }
        deliver(
          () =>
            write(target, {
              time: record.time,
              name: record.name,
              body: record.body,
              source: origin,
              context: record.context,
            }),
          { span: trace, native },
        );
      } catch (error) {
        failed(error);
      }
    },
    flush,
    track(pending: Set<Flush>) {
      if (closing) return;
      pending.add(flush);
      processors.add(pending);
    },
    shutdown() {
      return (closing ??= drain("shutdown"));
    },
  };
}

function handle(app: Emitter) {
  function emit<T extends object>(name: string, body?: T & Input<T, "body">) {
    app.emit(emit, name, body as EventBody);
  }
  return {
    event: emit,
    run<T>(work: () => T): T {
      return runtime.local.run(app, work);
    },
    scope<F extends object>(fields?: F & Record<keyof F, string>) {
      const saved = scope(fields === undefined ? {} : fields);
      return {
        run<R>(work: () => R): R {
          return runtime.local.run(app, saved.run<R>, work);
        },
      };
    },
    flush: app.flush,
    shutdown: app.shutdown,
    logStream: (): Writable => new LogStream(() => app),
  };
}

export function createEmitter<T extends object>(options: Options<T>) {
  return handle(emitter(options));
}

export function init(service: string, sink: Sink): ReturnType<typeof createEmitter>;
export function init<T extends object>(options: Options<T>): ReturnType<typeof createEmitter>;
export function init<T extends object>(options: Options<T> | string, sink?: Sink) {
  if (runtime.defaultEmitter) throw new Error("Default emitter already initialized");
  if (typeof options === "string") {
    if (!sink) throw new TypeError("init(service, sink) requires a sink");
    runtime.defaultEmitter = emitter({ source: { service: options }, sink });
  } else {
    runtime.defaultEmitter = emitter(options);
  }
  return handle(runtime.defaultEmitter);
}

export function event<T extends object>(name: string, body?: T & Input<T, "body">): void {
  current()?.emit(event, name, body as EventBody);
}

export async function flush(): Promise<void> {
  await runtime.defaultEmitter?.flush();
}

export async function shutdown(): Promise<void> {
  await runtime.defaultEmitter?.shutdown();
}

export function logStream(): Writable {
  return new LogStream(current);
}
