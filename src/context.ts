import { AsyncLocalStorage } from "node:async_hooks";
import type { SpanContext } from "@opentelemetry/api";
import { isTracingSuppressed, suppressTracing } from "@opentelemetry/core";
import { context as otel } from "otel-api-1-9";
import type { NativeRecord } from "./adapters.js";

export type Fields = Readonly<Record<string, string>>;

interface Origin {
  span?: SpanContext;
  native?: NativeRecord;
}

export const reporting = new AsyncLocalStorage<Origin>();

export function suppressed(): boolean {
  return !!reporting.getStore() || isTracingSuppressed(otel.active());
}

export type Remote = { parent: string; state?: string };
const active = new AsyncLocalStorage<{ fields: Fields; remote?: Remote }>();
const empty = Object.freeze({});

export function deliver<T>(write: () => T, origin: Origin = {}): T {
  return otel.with(suppressTracing(otel.active()), () => reporting.run(origin, write));
}

export function context(): Fields {
  return active.getStore()?.fields ?? empty;
}

export function remoteTrace() {
  return active.getStore()?.remote;
}

export function scope(fields: Fields) {
  return bind(fields, remoteTrace());
}

export function bind(fields: Fields, remote?: Remote) {
  if (!fields || typeof fields !== "object" || Array.isArray(fields)) {
    throw new TypeError("Expected an object with string context values");
  }
  const copy = { ...context(), ...fields };
  for (const value of Object.values(copy)) {
    if (typeof value !== "string") throw new TypeError("Context values must be strings");
  }
  const values = { fields: Object.freeze(copy), remote };
  return {
    run<T>(work: () => T): T {
      return active.run(values, work);
    },
  };
}
