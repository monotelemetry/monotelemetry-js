import { AsyncLocalStorage } from "node:async_hooks";
import type { Flush } from "./adapters.js";
import type { Fields } from "./context.js";
import type { Event, EventBody, Sink, Source } from "./index.js";

export type Remote = { parent: string; state?: string };

interface Bindings {
  fields: Fields;
  metadata?: ReadonlyMap<string, string>;
}

export type Emit = (name: string, body?: EventBody) => void;

export type Delivery = <T>(write: () => T) => T;

export interface Emitter {
  delivery?: { run: Delivery; users: number };
  source: Source;
  emit(caller: Emit, name: string, body?: EventBody): void;
  capture(record: Event): void;
  track(pending: Set<Flush>): void;
  flush(): Promise<void>;
  shutdown(): Promise<void>;
}

interface Runtime {
  active: AsyncLocalStorage<Bindings>;
  forwarded?: AsyncLocalStorage<Remote | undefined>;
  reporting: AsyncLocalStorage<{ run?: Delivery }>;
  local: AsyncLocalStorage<Emitter | undefined>;
  defaultEmitter?: Emitter;
  delivery?: AsyncLocalStorage<Delivery>;
  children: WeakMap<object, readonly Sink[]>;
  owners?: WeakMap<Sink, number>;
  immediateEncoders?: WeakSet<Sink["emit"]>;
}

const key = Symbol.for("@monotelemetry/node.runtime.v1");
const host = globalThis as typeof globalThis & { [key]?: Runtime };

export const runtime: Runtime = (host[key] ??= {
  active: new AsyncLocalStorage<Bindings>(),
  reporting: new AsyncLocalStorage<{ run?: Delivery }>(),
  local: new AsyncLocalStorage<Emitter | undefined>(),
  children: new WeakMap<object, readonly Sink[]>(),
});

export const { reporting } = runtime;
export const forwarded = (runtime.forwarded ??= new AsyncLocalStorage<Remote | undefined>());
export const immediateEncoders = (runtime.immediateEncoders ??= new WeakSet<Sink["emit"]>());

export const delivery = (runtime.delivery ??= new AsyncLocalStorage<Delivery>());

export function currentDelivery() {
  return delivery.getStore() ?? reporting.getStore()?.run;
}

export function deliver<T>(write: () => T, run: Delivery | undefined): T {
  return reporting.run({}, () => (run ? run(write) : write()));
}

export function current() {
  return runtime.local.getStore() ?? runtime.defaultEmitter;
}
