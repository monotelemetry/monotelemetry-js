import { AsyncLocalStorage } from "node:async_hooks";
import { basename, extname } from "node:path";
import { adapters, type Captured, type Flush } from "./adapters.js";
import { context, deliver, reporting, type Fields } from "./context.js";
import {
  exporter,
  traceContext,
  type NativeRecord,
  type OtlpOptions,
  type TraceContext,
} from "./otlp.js";

export { context, scope, type Fields } from "./context.js";
export { propagation } from "./propagation.js";
export type { SinkOptions } from "./batch.js";
export type { OtlpOptions } from "./otlp.js";

export type Value = string | number | boolean | null | undefined | readonly Value[] | Body;
export type Body = { readonly [key: string]: Value };

export type Source = Body;

export interface Event {
  readonly time: string;
  readonly name: string;
  readonly source: Source;
  readonly context: Fields;
  readonly body: Body;
}

export interface Sink {
  emit(record: Event): void;
  flush(): Promise<void>;
  shutdown(): Promise<void>;
}

export interface Options {
  source: Source;
  sink?: Sink | ((record: Event) => void);
  otlp?: OtlpOptions;
  captureLocation?: boolean;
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
  const { sink, captureLocation = true, otlp } = options;
  const source = Object.freeze(structuredClone(options.source));
  const output = otlp && exporter(source, otlp);
  const processors = new Set<Set<Flush>>();
  let closing: Promise<void> | undefined;

  function send(record: Event, span: TraceContext | undefined, native?: NativeRecord) {
    if (closing) return;
    output?.emit(record, span, native);
    if (sink && span && !native) {
      record = {
        ...record,
        context: { traceId: span.traceId, spanId: span.spanId, ...record.context },
      };
    }
    if (typeof sink === "function") {
      deliver(() => sink(structuredClone(record)));
    } else if (sink) {
      deliver(() => sink.emit(record));
    } else if (!output) {
      process.stdout.write(JSON.stringify(record) + "\n");
    }
  }

  async function finish(action: "flush" | "shutdown") {
    for (const pending of processors) pending.delete(flush);
    processors.clear();
    const results = await Promise.allSettled([
      output?.[action](),
      typeof sink === "object" && deliver(async () => sink[action]()),
    ]);
    const failures = results.filter((result) => result.status === "rejected");
    if (failures.length > 1) {
      throw new AggregateError(
        failures.map((result) => result.reason),
        "OTLP and sink writes failed",
      );
    }
    if (failures[0]) throw failures[0].reason;
  }

  function flush() {
    return closing ?? finish("flush");
  }

  function emit(caller: Emit, name: string, body: Body = {}): void {
    if (reporting.getStore()) return;
    send(
      {
        time: new Date().toISOString(),
        name,
        source: captureLocation ? origin(source, caller) : source,
        context: context(),
        body,
      },
      traceContext(),
    );
  }

  return {
    source,
    emit,
    capture({ span: trace, native, ...record }: Captured) {
      if (trace) {
        record.context = { traceId: trace.traceId, spanId: trace.spanId, ...record.context };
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
      send({ ...record, source: origin }, trace, native);
    },
    flush,
    track(pending: Set<Flush>) {
      if (closing || (!output && typeof sink !== "object")) return;
      pending.add(flush);
      processors.add(pending);
    },
    shutdown() {
      return (closing ??= finish("shutdown"));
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
  defaultEmitter = emitter(options);
}

export function event(name: string, body?: Body): void {
  current()?.emit(event, name, body);
}

export async function flush(): Promise<void> {
  await current()?.flush();
}

export async function shutdown(): Promise<void> {
  const app = current();
  try {
    await app?.shutdown();
  } finally {
    if (defaultEmitter === app) defaultEmitter = undefined;
  }
}

export const { logStream, spanProcessor } = adapters(current);
