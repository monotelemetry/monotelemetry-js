import { runtime } from "./runtime.js";

export type Remote = { parent: string; state?: string };
export type Fields = Readonly<Record<string, string>>;

const { active } = runtime;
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

export function scope<T extends object>(fields: T & Record<keyof T, string>) {
  return bind(fields as Fields, remoteTrace());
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
