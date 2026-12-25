import { AsyncLocalStorage } from "node:async_hooks";
import { basename, extname } from "node:path";
import type { SpanContext } from "@opentelemetry/api";
import { adapters, type Captured, type Flush, type NativeRecord } from "./adapters.js";
import { context, deliver, reporting, type Fields } from "./context.js";
import { finish, write, type Output } from "./sinks.js";
import { traceContext } from "./trace.js";

export { context, scope, type Fields } from "./context.js";
export { propagation, type PropagationOptions } from "./propagation.js";
export type { SinkOptions } from "./batch.js";
export {
  MultiSink,
  NameFilterSink,
  FilterSink,
  TraceIdSink,
  type Sink,
  type Output,
} from "./sinks.js";

export type Value = string | number | boolean | null | undefined | readonly Value[] | Body;
export type Body = { readonly [key: string]: Value };

export type Source = Body;

export interface Event {
  readonly time: string;
  readonly name: string;
  readonly body: Body;
  readonly source: Source;
  readonly context: Fields;
}

export interface Options {
  source: Source;
  sink?: Output;
}

type Emit = (name: string, body?: Body) => void;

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

function emitter(options: Options) {
  if ("otlp" in options) {
    throw new TypeError("Pass an OtelSink from @monotelemetry/node/otlp as the sink");
  }
  if ("captureLocation" in options) {
    throw new TypeError("Source locations are recorded automatically");
  }
  const { sink } = options;
  const source = Object.freeze(structuredClone(options.source));
  const processors = new Set<Set<Flush>>();
  let closing: Promise<void> | undefined;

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
      { span, native },
    );
  }

  async function drain(action: "flush" | "shutdown") {
    for (const pending of processors) pending.delete(flush);
    processors.clear();
    if (sink) await deliver(() => finish(sink, action));
  }

  function flush() {
    return closing ?? drain("flush");
  }

  function emit(caller: Emit, name: string, body: Body = {}): void {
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
  }

  return {
    source,
    emit,
    capture({ span: trace, native, ...record }: Captured) {
      if (!accepts(record.name)) return;
      if (trace) {
        record.context = { trace_id: trace.traceId, span_id: trace.spanId, ...record.context };
      }
      const origin: Record<string, Value> = {
        component: native.scope.name,
        ...source,
        ...record.source,
      };
      const file = native.attributes["code.file.path"];
      const line = native.attributes["code.line.number"];
      if (
        typeof file === "string" &&
        file &&
        typeof line === "number" &&
        Number.isSafeInteger(line) &&
        line > 0
      ) {
        origin.location ??= `${file}:${line}`;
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
    },
    flush,
    track(pending: Set<Flush>) {
      if (closing || typeof sink !== "object") return;
      pending.add(flush);
      processors.add(pending);
    },
    shutdown() {
      return (closing ??= drain("shutdown"));
    },
  };
}

const local = new AsyncLocalStorage<ReturnType<typeof emitter>>();
let defaultEmitter: ReturnType<typeof emitter> | undefined;

function current() {
  return local.getStore() ?? defaultEmitter;
}

export function createEmitter(options: Options) {
  const app = emitter(options);
  function emit(name: string, body?: Body) {
    app.emit(emit, name, body);
  }
  return {
    event: emit,
    run<T>(work: () => T): T {
      return local.run(app, work);
    },
    flush: app.flush,
    shutdown: app.shutdown,
    ...adapters(() => app),
  };
}

export function init(options: Options): void {
  if (defaultEmitter) throw new Error("Default emitter already initialized");
  defaultEmitter = emitter(options);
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

export const { logStream, spanProcessor } = adapters(current);
