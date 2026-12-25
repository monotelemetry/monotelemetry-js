import { AsyncLocalStorage } from "node:async_hooks";
import type { Remote } from "./trace.js";

export type Fields = Readonly<Record<string, string>>;

interface Bindings {
  fields: Fields;
  metadata?: ReadonlyMap<string, string>;
  remote?: Remote;
}

const active = new AsyncLocalStorage<Bindings>();
const empty = Object.freeze({});

export function context(): Fields {
  return active.getStore()?.fields ?? empty;
}

export function metadata() {
  return active.getStore()?.metadata;
}

export function remoteTrace() {
  return active.getStore()?.remote;
}

export function scope(fields: Fields) {
  return bind(fields, remoteTrace());
}

export function bind(fields: Fields, remote?: Remote, incoming?: ReadonlyMap<string, string>) {
  if (!fields || typeof fields !== "object" || Array.isArray(fields)) {
    throw new TypeError("Expected an object with string context values");
  }
  const copy = { ...context(), ...fields };
  for (const value of Object.values(copy)) {
    if (typeof value !== "string") throw new TypeError("Context values must be strings");
  }
  const inherited = metadata();
  let annotations: Map<string, string> | undefined;
  if (inherited?.size || incoming?.size) {
    annotations = new Map(inherited);
    for (const key of Object.keys(fields)) annotations.delete(key);
    if (incoming) {
      for (const [key, value] of incoming) annotations.set(key, value);
    }
  }
  const values = { fields: Object.freeze(copy), metadata: annotations, remote };
  return {
    run<T>(work: () => T): T {
      return active.run(values, work);
    },
  };
}
