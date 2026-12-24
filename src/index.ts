import { basename, extname } from "node:path";
import { adapters, type Captured } from "./adapters.js";
import { context, reporting, snapshot, type Fields } from "./context.js";
import {
  exporter,
  traceContext,
  type NativeLogger,
  type OtlpOptions,
  type TraceContext,
} from "./otlp.js";

export { context, scope, type Fields } from "./context.js";
export { propagation } from "./propagation.js";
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

export interface Options {
  source: Fields;
  sink?: (record: Event) => void;
  otlp?: OtlpOptions;
  captureLocation?: boolean;
}

type Emit = (name: string, body?: Body) => void;

function origin(source: Fields, emit: Emit): Fields {
  const caller: { stack?: string } = {};
  Error.captureStackTrace(caller, emit);
  const line = caller.stack?.split("\n", 2)[1];
  const match = line?.match(/(?:at |\()([^()]+):(\d+):\d+\)?$/);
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

  function send(record: Event, span: TraceContext | undefined, logger?: NativeLogger) {
    output?.emit(record, span, logger);
    if (sink) reporting.run(true, sink, { ...record, body: structuredClone(record.body) });
    else if (!output) process.stdout.write(JSON.stringify(record) + "\n");
  }

  function emit(name: string, body: Body = {}): void {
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
    capture({ component, span, logger, ...record }: Captured) {
      const trace = traceContext(span);
      if (trace) {
        record.context = { trace_id: trace.traceId, span_id: trace.spanId, ...record.context };
      }
      send({ ...record, source: { component, ...source } }, trace, logger);
    },
    async flush() {
      await output?.flush();
    },
  };
}

export function createEmitter(options: Options) {
  const { event, capture, flush } = emitter(options);
  return { event, flush, ...adapters(capture, flush) };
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

export const { logStream, spanProcessor } = adapters((record) => active?.capture(record), flush);
