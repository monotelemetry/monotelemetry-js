import { basename, extname } from "node:path";
import { adapters, type Captured } from "./adapters.js";
import { context, deliver, reporting, snapshot, type Fields } from "./context.js";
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

export interface Event {
  readonly time: string;
  readonly name: string;
  readonly source: Fields;
  readonly context: Fields;
  readonly body: Body;
}

export interface Sink {
  emit(record: Event): void;
  flush(): Promise<void>;
  shutdown(): Promise<void>;
}

export interface Options {
  source: Fields;
  sink?: Sink | ((record: Event) => void);
  otlp?: OtlpOptions;
  captureLocation?: boolean;
}

type Emit = (name: string, body?: Body) => void;

function origin(source: Fields, emit: Emit): Fields {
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

function emitter(options: Options, caller?: Emit) {
  const { sink, captureLocation = true, otlp } = options;
  const source = snapshot(options.source);
  const output = otlp && exporter(source, otlp);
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
      deliver(() => sink({ ...record, body: structuredClone(record.body) }));
    } else if (sink) {
      deliver(() => sink.emit(record));
    } else if (!output) {
      process.stdout.write(JSON.stringify(record) + "\n");
    }
  }

  async function finish(action: "flush" | "shutdown") {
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

  function emit(name: string, body: Body = {}): void {
    if (reporting.getStore()) return;
    send(
      {
        time: new Date().toISOString(),
        name,
        source: captureLocation ? origin(source, caller ?? emit) : source,
        context: context(),
        body,
      },
      traceContext(),
    );
  }

  return {
    event: emit,
    capture({ span, native, ...record }: Captured) {
      const trace = traceContext(span);
      if (trace) {
        record.context = { traceId: trace.traceId, spanId: trace.spanId, ...record.context };
      }
      const origin: Record<string, string> = { component: native.scope.name, ...source };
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
    flush() {
      return closing ?? finish("flush");
    },
    shutdown() {
      return (closing ??= finish("shutdown"));
    },
  };
}

export function createEmitter(options: Options) {
  const { event, capture, flush, shutdown } = emitter(options);
  return { event, flush, shutdown, ...adapters(capture, flush) };
}

let active: ReturnType<typeof emitter> | undefined;

export function init(options: Options): void {
  active = emitter(options, event);
}

export function event(name: string, body?: Body): void {
  active?.event(name, body);
}

export async function flush(): Promise<void> {
  await active?.flush();
}

export async function shutdown(): Promise<void> {
  const current = active;
  try {
    await current?.shutdown();
  } finally {
    if (active === current) active = undefined;
  }
}

export const { logStream, spanProcessor } = adapters((record) => active?.capture(record), flush);
