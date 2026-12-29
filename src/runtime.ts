import { AsyncLocalStorage } from "node:async_hooks";
import type { Captured, Flush, NativeRecord } from "./adapters.js";
import type { Fields } from "./context.js";
import type { EventBody, Sink, Source } from "./index.js";

interface Bindings {
  fields: Fields;
  metadata?: ReadonlyMap<string, string>;
}

interface Origin {
  native?: NativeRecord;
}

export type Emit = (name: string, body?: EventBody) => void;

export interface Emitter {
  spanProcessors?: number;
  source: Source;
  emit(caller: Emit, name: string, body?: EventBody): void;
  capture(record: Captured): void;
  track(pending: Set<Flush>): void;
  flush(): Promise<void>;
  shutdown(): Promise<void>;
}

interface Runtime {
  spanProcessors?: number;
  active: AsyncLocalStorage<Bindings>;
  forwarded?: AsyncLocalStorage<unknown>;
  reporting: AsyncLocalStorage<Origin>;
  local: AsyncLocalStorage<Emitter>;
  defaultEmitter?: Emitter;
  withoutInstrumentation?: <T>(write: () => T) => T;
  children: WeakMap<object, readonly Sink[]>;
  owners?: WeakMap<Sink, number>;
  immediateEncoders?: WeakSet<Sink["emit"]>;
}

const key = Symbol.for("@monotelemetry/node.runtime.v1");
const host = globalThis as typeof globalThis & { [key]?: Runtime };

export const runtime: Runtime = (host[key] ??= {
  active: new AsyncLocalStorage<Bindings>(),
  reporting: new AsyncLocalStorage<Origin>(),
  local: new AsyncLocalStorage<Emitter>(),
  children: new WeakMap<object, readonly Sink[]>(),
});

export const { reporting } = runtime;
export const forwarded = (runtime.forwarded ??= new AsyncLocalStorage<unknown>());
export const immediateEncoders = (runtime.immediateEncoders ??= new WeakSet<Sink["emit"]>());

export function deliver<T>(write: () => T): T {
  return reporting.run({}, () =>
    runtime.withoutInstrumentation ? runtime.withoutInstrumentation(write) : write(),
  );
}

export function current() {
  return runtime.local.getStore() ?? runtime.defaultEmitter;
}
