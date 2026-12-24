import { basename, extname } from "node:path";
import { context, snapshot, type Fields } from "./context.js";
import { exporter, type OtlpOptions } from "./otlp.js";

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

  function emit(name: string, body: Body = {}): void {
    const record: Event = {
      time: new Date().toISOString(),
      name,
      source: captureLocation ? origin(source, caller ?? emit) : source,
      context: context(),
      body,
    };
    output?.emit(record);
    if (sink) sink({ ...record, body: structuredClone(body) });
    else if (!output) process.stdout.write(JSON.stringify(record) + "\n");
  }

  return {
    event: emit,
    async flush() {
      await output?.flush();
    },
  };
}

export function createEmitter(options: Options) {
  return emitter(options);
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
