import { basename, extname } from "node:path";
import type { Writable } from "node:stream";
import { types } from "node:util";
import { LogStream, type Captured, type Flush } from "./adapters.js";
import { context, scope, type ScopeFields } from "./context.js";
import { warn } from "./diagnostics.js";
import { caughtValue } from "./errors.js";
import type { Body, Event, EventBody, Sink, Source, Value } from "./index.js";
import { current, immediateEncoders, reporting, runtime, type Emit, type Emitter } from "./runtime.js";
import { attach, checkSink, finish, select, snapshot } from "./sinks.js";
import { traceContext, withSpanIds } from "./trace.js";

type Data<T> = T extends Value
  ? T
  : T extends (...args: never[]) => unknown
    ? never
    : T extends object
      ? { [K in keyof T]: Data<T[K]> }
      : never;

type Input<T, Extra = never> = T extends readonly unknown[] | ((...args: never[]) => unknown)
  ? never
  : {
      [K in keyof T]: Data<T[K]> | Extra;
    };

/** Configure an emitter with explicit source fields and a destination. */
export interface Options<T extends object = Source> {
  /** Source fields to include on every event from this emitter. */
  source: T & Input<T>;
  /** Destination for accepted records. */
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
    if (types.isNativeError(value)) fields[key] = caughtValue(value);
  }
  return fields as Body;
}

function emitter<T extends object>(options: Options<T>): Emitter {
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
    const emit = sink.emit;
    const result = Reflect.apply(emit, sink, [immediateEncoders.has(emit) ? record : snapshot(record)]);
    if (!types.isPromise(result)) return;
    const pending = result.catch(failed).finally(() => pendingWrites.delete(pending));
    pendingWrites.add(pending);
  }

  function destination(name: string): Sink | undefined {
    if (reporting.getStore()) return;
    if (closing) {
      warn("dropped an event because the emitter is closed");
      return;
    }
    return reporting.run({}, () => select(sink, name));
  }

  async function drain(action: "flush" | "shutdown") {
    for (const pending of processors) pending.delete(flush);
    processors.clear();
    if (pendingWrites.size) await Promise.all(pendingWrites);
    await reporting.run({}, () => finish(outputs, action));
  }

  function flush() {
    return closing ?? drain("flush");
  }

  function emit(this: Emitter, caller: Emit, name: string, body: EventBody = {}): void {
    try {
      const target = destination(name);
      if (!target || closing) return;
      const fields = context();
      const span = runtime.spanProcessors || this.spanProcessors ? traceContext() : undefined;
      reporting.run({}, () =>
        write(target, {
          time: new Date().toISOString(),
          name,
          body: eventBody(body),
          source: origin(source, caller),
          context: span ? withSpanIds(fields, span) : fields,
        }),
      );
    } catch (error) {
      failed(error);
    }
  }

  return {
    source,
    emit,
    capture({ native, ...record }: Captured) {
      try {
        const target = destination(record.name);
        if (!target || closing) return;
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
        reporting.run({ native }, () =>
          write(target, {
            time: record.time,
            name: record.name,
            body: record.body,
            source: origin,
            context: record.context,
          }),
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
  function emit<T extends object>(name: string, body?: T & Input<T, Error>) {
    app.emit(emit, name, body as EventBody);
  }
  return {
    /**
     * Send an event to this emitter using the active context.
     *
     * @example
     * ```ts
     * import * as mtel from "@monotelemetry/node";
     * const app = mtel.createEmitter({
     *   source: { service: "uploads" },
     *   sink: new mtel.TerminalSink(),
     * });
     * app.event("file.uploaded", { size_bytes: 4096 });
     * await app.shutdown();
     * ```
     */
    event: emit,
    /**
     * Select this emitter for the callback while keeping the context active at run time.
     *
     * @example
     * ```ts
     * import * as mtel from "@monotelemetry/node";
     * const app = mtel.createEmitter({
     *   source: { service: "uploads" },
     *   sink: new mtel.TerminalSink(),
     * });
     * app.run(() => mtel.event("file.uploaded"));
     * await app.shutdown();
     * ```
     */
    run<T>(work: () => T): T {
      return runtime.local.run(app, work);
    },
    /**
     * Capture this emitter and the current context, optionally adding or replacing fields.
     *
     * @example
     * ```ts
     * import * as mtel from "@monotelemetry/node";
     * const app = mtel.createEmitter({
     *   source: { service: "uploads" },
     *   sink: new mtel.TerminalSink(),
     * });
     * const file = app.scope({ file_id: "F42" });
     * file.run(() => mtel.event("file.uploaded"));
     * await app.shutdown();
     * ```
     */
    scope<F extends object | undefined>(...[fields]: [] | [ScopeFields<F>]) {
      const saved = scope(fields === undefined ? {} : fields);
      return {
        /**
         * Use the captured emitter and fields for the callback and its asynchronous work.
         *
         * @example
         * ```ts
         * import * as mtel from "@monotelemetry/node";
         * const app = mtel.createEmitter({
         *   source: { service: "uploads" },
         *   sink: new mtel.TerminalSink(),
         * });
         * await app.scope({ file_id: "F42" }).run(async () => {
         *   mtel.event("file.indexed", { page_count: 3 });
         * });
         * await app.shutdown();
         * ```
         */
        run<R>(work: () => R): R {
          return runtime.local.run(app, saved.run<R>, work);
        },
      };
    },
    /**
     * Wait for this emitter’s pending writes and keep it open.
     *
     * @example
     * ```ts
     * import * as mtel from "@monotelemetry/node";
     * const app = mtel.createEmitter({
     *   source: { service: "uploads" },
     *   sink: new mtel.TerminalSink(),
     * });
     * app.event("file.uploaded");
     * await app.flush();
     * app.event("file.indexed");
     * await app.shutdown();
     * ```
     */
    flush: app.flush,
    /**
     * Stop this emitter and drain pending writes. Shared destinations stay available to other emitters.
     *
     * @example
     * ```ts
     * import * as mtel from "@monotelemetry/node";
     * const app = mtel.createEmitter({
     *   source: { service: "uploads" },
     *   sink: new mtel.TerminalSink(),
     * });
     * app.event("file.uploaded");
     * await app.shutdown();
     * ```
     */
    shutdown: app.shutdown,
    /**
     * Create a writable stream that sends JSON log records to this emitter.
     *
     * @example
     * ```ts
     * import * as mtel from "@monotelemetry/node";
     * const app = mtel.createEmitter({
     *   source: { service: "uploads" },
     *   sink: new mtel.TerminalSink(),
     * });
     * const stream = app.logStream();
     * stream.end(JSON.stringify({ level: 30, msg: "upload complete" }));
     * await app.shutdown();
     * ```
     */
    logStream: (): Writable => new LogStream(() => app),
  };
}

/**
 * Create an independent emitter without changing the process default.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * const app = mtel.createEmitter({
 *   source: { service: "uploads" },
 *   sink: new mtel.TerminalSink(),
 * });
 * app.event("file.uploaded", { size_bytes: 4096 });
 * await app.shutdown();
 * ```
 */
export function createEmitter<T extends object>(options: Options<T>) {
  return handle(emitter(options));
}

/**
 * Install the process default once and return its handle. The service becomes a source field.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * mtel.init("uploads", new mtel.TerminalSink());
 * mtel.event("file.uploaded", { size_bytes: 4096 });
 * await mtel.shutdown();
 * ```
 */
export function init(service: string, sink: Sink): ReturnType<typeof createEmitter>;
/**
 * Install the process default with explicit source fields and a sink.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * const app = mtel.init({
 *   source: { service: "uploads", region: "eu" },
 *   sink: new mtel.TerminalSink(),
 * });
 * app.event("file.uploaded");
 * await app.shutdown();
 * ```
 */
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

/**
 * Record an occurrence with the local or default emitter. Without either, the call does nothing.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * mtel.init("uploads", new mtel.TerminalSink());
 * mtel.scope({ file_id: "F42" }).run(() => {
 *   mtel.event("file.indexed", { page_count: 3 });
 * });
 * await mtel.shutdown();
 * ```
 */
export function event<T extends object>(name: string, body?: T & Input<T, Error>): void {
  current()?.emit(event, name, body as EventBody);
}

/**
 * Wait for the default emitter’s pending writes while keeping it open.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * mtel.init("uploads", new mtel.TerminalSink());
 * mtel.event("file.uploaded");
 * await mtel.flush();
 * mtel.event("file.indexed");
 * await mtel.shutdown();
 * ```
 */
export async function flush(): Promise<void> {
  await runtime.defaultEmitter?.flush();
}

/**
 * Drain and stop the default emitter after application work finishes.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * mtel.init("uploads", new mtel.TerminalSink());
 * try {
 *   mtel.event("file.uploaded");
 * } finally {
 *   await mtel.shutdown();
 * }
 * ```
 */
export async function shutdown(): Promise<void> {
  await runtime.defaultEmitter?.shutdown();
}

/**
 * Capture JSON logs from Pino or Winston with the emitter active at write time.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * mtel.init("uploads", new mtel.TerminalSink());
 * const stream = mtel.logStream();
 * stream.end(JSON.stringify({ level: 30, msg: "upload complete" }));
 * await mtel.shutdown();
 * ```
 */
export function logStream(): Writable {
  return new LogStream(current);
}
