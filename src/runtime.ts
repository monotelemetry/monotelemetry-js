import { AsyncLocalStorage } from "node:async_hooks";
import type { Flush } from "./adapters.js";
import type { Fields } from "./context.js";
import type { Event, EventBody, Sink, Source } from "./index.js";

interface Bindings {
  fields: Fields;
  metadata?: ReadonlyMap<string, string>;
}

export type Emit = (name: string, body?: EventBody) => void;

export interface Emitter {
  source: Source;
  emit(caller: Emit, name: string, body?: EventBody): void;
  capture(record: Event): void;
  track(pending: Set<Flush>): void;
  flush(): Promise<void>;
  shutdown(): Promise<void>;
}

interface Runtime {
  active: AsyncLocalStorage<Bindings>;
  forwarded?: AsyncLocalStorage<unknown>;
  reporting: AsyncLocalStorage<object>;
  local: AsyncLocalStorage<Emitter>;
  defaultEmitter?: Emitter;
  delivery?: AsyncLocalStorage<<T>(write: () => T) => T>;
  withoutInstrumentation?: <T>(write: () => T) => T;
  children: WeakMap<object, readonly Sink[]>;
  owners?: WeakMap<Sink, number>;
  immediateEncoders?: WeakSet<Sink["emit"]>;
}

const key = Symbol.for("@monotelemetry/node.runtime.v1");
const host = globalThis as typeof globalThis & { [key]?: Runtime };

export const runtime: Runtime = (host[key] ??= {
  active: new AsyncLocalStorage<Bindings>(),
  reporting: new AsyncLocalStorage<object>(),
  local: new AsyncLocalStorage<Emitter>(),
  children: new WeakMap<object, readonly Sink[]>(),
});

export const { reporting } = runtime;
export const forwarded = (runtime.forwarded ??= new AsyncLocalStorage<unknown>());
export const immediateEncoders = (runtime.immediateEncoders ??= new WeakSet<Sink["emit"]>());

export const delivery = (runtime.delivery ??= new AsyncLocalStorage<<T>(write: () => T) => T>());

export function deliver<T>(write: () => T): T {
  const run = delivery.getStore() ?? runtime.withoutInstrumentation;
  return reporting.run({}, () => (run ? run(write) : write()));
}

export function current() {
  return runtime.local.getStore() ?? runtime.defaultEmitter;
}
