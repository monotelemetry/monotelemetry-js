/**
 * Record application events with shared IDs and an explicit destination.
 * @packageDocumentation
 */

import type { Fields } from "./context.js";

export { context, type Fields, type Scope, scope, snapshot } from "./context.js";
export { createEmitter, type Emitter, event, flush, init, type Options, shutdown } from "./emitter.js";
export { JSONSink } from "./json.js";
export {
  FilterSink,
  MapSink,
  MultiSink,
  type Sink,
  TerminalSink,
} from "./sinks.js";
export { TraceIdSink } from "./trace-id.js";

/** A value accepted in a body or source, including nested objects and arrays. */
export type Value<T = unknown> = unknown extends T
  ? string | number | boolean | null | undefined | readonly Value[] | Body
  : T extends Value
    ? T
    : T extends (...args: never[]) => unknown
      ? never
      : T extends object
        ? { [K in keyof T]: Value<T[K]> }
        : never;
/** Fields describing one occurrence. */
export type Body = { readonly [key: string]: Value };

/** Event input before top-level errors are converted to serializable details. */
export type EventBody<T extends object = Readonly<Record<string, Value | Error>>> = T &
  (T extends readonly unknown[] | ((...args: never[]) => unknown)
    ? never
    : { [K in keyof T]: Value<T[K]> | Error });

/** Fields describing where events originate. */
export type Source<T extends object = Body> = T &
  (T extends readonly unknown[] | ((...args: never[]) => unknown) ? never : { [K in keyof T]: Value<T[K]> });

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
