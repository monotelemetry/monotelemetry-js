import { AsyncLocalStorage } from "node:async_hooks";

export type Fields = Readonly<Record<string, string>>;

export const reporting = new AsyncLocalStorage<boolean>();
const active = new AsyncLocalStorage<Fields>();
const empty = Object.freeze({});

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
