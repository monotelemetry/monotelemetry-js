import { forwarded, type Remote, runtime } from "./runtime.js";

/** Read-only string fields shared across related work. */
export type Fields = Readonly<Record<string, string>>;
/** @inline */
export type ScopeFields<T> = T &
  (T extends readonly unknown[] | ((...args: never[]) => unknown)
    ? never
    : { [K in keyof T]: string | undefined });

const { active } = runtime;
const empty = Object.freeze({});

/**
 * Read the active shared fields. Outside a scope the result is empty.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * mtel.scope({ file_id: "F42" }).run(() => console.log(mtel.context().file_id));
 * ```
 */
export function context(): Fields {
  return active.getStore()?.fields ?? empty;
}

export function metadata() {
  return active.getStore()?.metadata;
}

/** A snapshot of MonoTelemetry fields, incoming trace headers and the local emitter. */
export interface Scope {
  /**
   * Run work with the captured context. Async work started inside inherits it.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * const file = mtel.scope({ file_id: "F42" });
   * const id = await file.run(async () => mtel.context().file_id);
   * console.log(id);
   * ```
   */
  run<T>(work: () => T): T;
}

/**
 * Save the active scope, optionally adding or replacing fields. Without a local emitter, the
 * saved scope uses the process default when it runs. Other async context stays with the caller.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * const file = mtel.scope({ file_id: "F42" });
 * file.run(() => console.log(mtel.context()));
 * ```
 */
export function scope<T extends object>(...fields: [] | [ScopeFields<T>]): Scope {
  const [values = {}] = fields;
  return bind(values, forwarded.getStore());
}

export function bind(
  fields: object,
  state: Remote | undefined,
  incoming?: ReadonlyMap<string, string>,
): Scope {
  const emitter = runtime.local.getStore();
  if (!fields || typeof fields !== "object" || Array.isArray(fields)) {
    throw new TypeError("Expected an object with string context values");
  }
  const entries = Object.entries(fields).filter(([key, value]) => key !== "" && value !== undefined);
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
      return runtime.local.run(emitter, () => forwarded.run(state, () => active.run(values, work)));
    },
  };
}
