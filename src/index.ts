/**
 * Record application events with shared IDs and an explicit destination.
 * @packageDocumentation
 */

import type { Fields } from "./context.js";

export { addContext, context, scope, type Fields } from "./context.js";
export { createEmitter, event, flush, init, logStream, shutdown, type Options } from "./emitter.js";
export { propagation } from "./propagation.js";
export { JSONSink } from "./json.js";
export { TraceIdSink } from "./trace-id.js";
export type { SinkOptions } from "./batch.js";
export {
  MultiSink,
  FilterSink,
  TerminalSink,
  type Sink,
} from "./sinks.js";

/** A value accepted in a body or source, including nested objects and arrays. */
export type Value = string | number | boolean | null | undefined | readonly Value[] | Body;
/** Fields describing one occurrence. */
export type Body = { readonly [key: string]: Value };

/** Event input before top-level errors are converted to serializable details. */
export type EventBody = { readonly [key: string]: Value | Error };
/** Fields describing where events originate. */
export type Source = Body;

/** A point-in-time record delivered to a sink. */
export interface Event {
  /** UTC timestamp in ISO 8601 format. */
  readonly time: string;
  /** Name of the occurrence, such as file.uploaded. */
  readonly name: string;
  /** Values specific to this occurrence. */
  readonly body: Body;
  /** Emitter defaults and caller location. */
  readonly source: Source;
  /** Shared fields active when the event was recorded. */
  readonly context: Fields;
}
