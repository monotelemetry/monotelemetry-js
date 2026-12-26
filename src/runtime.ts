import { AsyncLocalStorage } from "node:async_hooks";
import type { SpanContext } from "@opentelemetry/api";
import type { Captured, Flush, NativeRecord } from "./adapters.js";
import type { Fields, Remote } from "./context.js";
import type { EventBody, Output, Source } from "./index.js";

interface Bindings {
  fields: Fields;
  metadata?: ReadonlyMap<string, string>;
  remote?: Remote;
}

export interface Origin {
  span?: SpanContext;
  native?: NativeRecord;
  trackWrite?: (write: Promise<unknown>) => void;
}

export type Emit = (name: string, body?: EventBody) => void;

export interface Emitter {
  source: Source;
  emit(caller: Emit, name: string, body?: EventBody): void;
  capture(record: Captured): void;
  track(pending: Set<Flush>): void;
  flush(): Promise<void>;
  shutdown(): Promise<void>;
}

interface Runtime {
  active: AsyncLocalStorage<Bindings>;
  reporting: AsyncLocalStorage<Origin>;
  local: AsyncLocalStorage<Emitter>;
  defaultEmitter?: Emitter;
  children: WeakMap<object, readonly Output[]>;
  api?: () => typeof import("@opentelemetry/api");
  core?: () => typeof import("@opentelemetry/core");
}

const key = Symbol.for("@monotelemetry/node.runtime.v1");
const host = globalThis as typeof globalThis & { [key]?: Runtime };

export const runtime: Runtime = (host[key] ??= {
  active: new AsyncLocalStorage<Bindings>(),
  reporting: new AsyncLocalStorage<Origin>(),
  local: new AsyncLocalStorage<Emitter>(),
  children: new WeakMap<object, readonly Output[]>(),
});

export function current() {
  return runtime.local.getStore() ?? runtime.defaultEmitter;
}
