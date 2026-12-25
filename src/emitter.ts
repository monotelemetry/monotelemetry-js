import { basename, extname } from "node:path";
import type { Writable } from "node:stream";
import { LogStream, type Captured, type Flush, type NativeRecord } from "./adapters.js";
import { context } from "./context.js";
import type { Body, Event, Options, Source, Value } from "./index.js";
import { current, runtime, type Emit, type Emitter } from "./runtime.js";
import { finish, write } from "./sinks.js";
import { deliver, reporting, traceContext, withSpan, type SpanContext } from "./trace.js";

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
    location: `${file}:${match[2]}`,
    ...source,
  };
}

function emitter(options: Options): Emitter {
  if ("otlp" in options) {
    throw new TypeError("Pass an OpenTelemetrySink from @monotelemetry/node/opentelemetry as the sink");
  }
  if ("captureLocation" in options) {
    throw new TypeError("Source locations are recorded automatically");
  }
  const { sink } = options;
  const source = Object.freeze(structuredClone(options.source));
  const processors = new Set<Set<Flush>>();
  const pendingWrites = new Set<Promise<void>>();
  let closing: Promise<void> | undefined;
  let failures = 0;
  let firstFailure: unknown;

  function failed(error: unknown) {
    if (failures++ === 0) firstFailure = error;
  }

  function trackWrite(write: Promise<unknown>) {
    const pending = write.then(() => undefined, failed).finally(() => pendingWrites.delete(pending));
    pendingWrites.add(pending);
  }

  function accepts(name: string): boolean {
    if (closing || reporting.getStore()) return false;
    if (!sink || typeof sink === "function" || !sink.enabled) return true;
    return reporting.run({}, () => sink.enabled?.(name) ?? true);
  }

  function send(record: Event, span: SpanContext | undefined, native?: NativeRecord) {
    if (closing) return;
    deliver(
      () => {
        if (sink) write(sink, record);
        else process.stdout.write(JSON.stringify(record) + "\n");
      },
      { span, native, trackWrite },
    );
  }

  async function drain(action: "flush" | "shutdown") {
    for (const pending of processors) pending.delete(flush);
    processors.clear();
    if (pendingWrites.size) await Promise.all(pendingWrites);
    const failure = failures
      ? new Error(`MonoTelemetry delivery failures: ${failures}`, { cause: firstFailure })
      : undefined;
    failures = 0;
    firstFailure = undefined;
    try {
      if (sink) await deliver(() => finish(sink, action));
    } catch (error) {
      if (failure) throw new AggregateError([failure, error], "MonoTelemetry delivery failed");
      throw error;
    }
    if (failure) throw failure;
  }

  function flush() {
    return closing ?? drain("flush");
  }

  function emit(caller: Emit, name: string, body: Body = {}): void {
    try {
      if (!accepts(name)) return;
      send(
        {
          time: new Date().toISOString(),
          name,
          body,
          source: origin(source, caller),
          context: context(),
        },
        traceContext(),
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
        if (!accepts(record.name)) return;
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
          !Object.hasOwn(origin, "location")
        ) {
          origin.location = `${file}:${line}`;
        }
        send(
          {
            time: record.time,
            name: record.name,
            body: record.body,
            source: origin,
            context: record.context,
          },
          trace,
          native,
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

export function createEmitter(options: Options) {
  const app = emitter(options);
  function emit(name: string, body?: Body) {
    app.emit(emit, name, body);
  }
  return {
    event: emit,
    run<T>(work: () => T): T {
      return runtime.local.run(app, work);
    },
    flush: app.flush,
    shutdown: app.shutdown,
    logStream: (): Writable => new LogStream(() => app),
  };
}

export function init(options: Options): void {
  if (runtime.defaultEmitter) throw new Error("Default emitter already initialized");
  runtime.defaultEmitter = emitter(options);
}

export function event(name: string, body?: Body): void {
  current()?.emit(event, name, body);
}

export async function flush(): Promise<void> {
  await current()?.flush();
}

export async function shutdown(): Promise<void> {
  await current()?.shutdown();
}

export function logStream(): Writable {
  return new LogStream(current);
}
