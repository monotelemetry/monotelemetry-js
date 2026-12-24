import { AsyncLocalStorage } from "node:async_hooks";
import { suppressTracing } from "@opentelemetry/core";
import { context as otel } from "otel-api-1-9";

export type Fields = Readonly<Record<string, string>>;

export const reporting = new AsyncLocalStorage<boolean>();
const active = new AsyncLocalStorage<Fields>();
const empty = Object.freeze({});

export function deliver<T>(write: () => T): T {
  return otel.with(suppressTracing(otel.active()), () => reporting.run(true, write));
}

export function context(): Fields {
  return active.getStore() ?? empty;
}

export function snapshot(fields: Fields, parent: Fields = empty): Fields {
  const copy = { ...parent, ...fields };
  for (const value of Object.values(copy)) {
    if (typeof value !== "string") throw new TypeError("Source and context values must be strings");
  }
  return Object.freeze(copy);
}

export function scope(fields: Fields) {
  const values = snapshot(fields, context());
  return {
    run<T>(work: () => T): T {
      return active.run(values, work);
    },
  };
}
