import type { Fields } from "./context.js";
import type { Output } from "./sinks.js";

export { context, scope, type Fields } from "./context.js";
export { createEmitter, event, flush, init, logStream, shutdown } from "./emitter.js";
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

export type EventBody = { readonly [key: string]: Value | Error };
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
