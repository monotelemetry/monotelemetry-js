import type { Event } from "./index.js";
import { forwarded, runtime } from "./runtime.js";

export type Fields = Readonly<Record<string, string>>;
export type ScopeFields<T> = T & (Partial<Fields> | (
  T extends readonly unknown[] | ((...args: never[]) => unknown) ? never : { [K in keyof T]: string | undefined }
));

const { active } = runtime;
const empty = Object.freeze({});

export function addContext(event: Event, key: string, value: string): Event {
  if (Object.hasOwn(event.context, key)) return event;
  if (typeof key !== "string" || typeof value !== "string") {
    throw new TypeError("Context keys and values must be strings");
  }
  return { ...event, context: { ...event.context, [key]: value } };
}

export function context(): Fields {
  return active.getStore()?.fields ?? empty;
}

export function metadata() {
  return active.getStore()?.metadata;
}

export function scope<T extends object>(fields: ScopeFields<T>) {
  return bind(fields, forwarded.getStore());
}

export function bind(fields: object, state: unknown, incoming?: ReadonlyMap<string, string>) {
  if (!fields || typeof fields !== "object" || Array.isArray(fields)) {
    throw new TypeError("Expected an object with string context values");
  }
  const entries = Object.entries(fields).filter(([, value]) => value !== undefined);
  const inherited = metadata();
  const annotations = inherited?.size || incoming?.size ? new Map(inherited) : undefined;
  for (const [key, value] of entries) {
    if (typeof value !== "string") throw new TypeError("Context values must be strings");
    annotations?.delete(key);
  }
  if (incoming) {
    for (const [key, value] of incoming) annotations?.set(key, value);
  }
  const copy = { ...context(), ...Object.fromEntries(entries) };
  const values = { fields: Object.freeze(copy), metadata: annotations };
  return {
    run<T>(work: () => T): T {
      return forwarded.run(state, () => active.run(values, work));
    },
  };
}
