import { forwarded, type Remote, runtime } from "./runtime.js";

/** Read-only string fields shared across related work. */
export type Fields<T extends object | undefined = Readonly<Record<string, string>>> = T &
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

/** A callback scope created by scope(), snapshot() or a transport adapter. */
export interface Scope {
  /**
   * Run work in this scope. Async work started inside inherits it.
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
 * Copy the supplied fields. Each run adds them to the IDs active when the callback
 * starts and keeps its emitter and trace headers. Undefined values leave inherited IDs intact.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * const file = mtel.scope({ file_id: "F42" });
 * mtel.scope({ project_id: "P7" }).run(() => file.run(() => console.log(mtel.context())));
 * ```
 */
export function scope<T extends object | undefined>(fields: Fields<T>): Scope {
  if (!arguments.length) throw new TypeError("scope() requires fields");
  const input = fields === undefined ? empty : fields;
  if (!input || typeof input !== "object" || Array.isArray(input)) {
    throw new TypeError("Expected an object with string context values");
  }
  const patch: Record<string, string> = Object.create(null);
  for (const [key, value] of Object.entries(input)) {
    if (key === "" || value === undefined) continue;
    if (typeof value !== "string") throw new TypeError("Context values must be strings");
    patch[key] = value;
  }
  return {
    run<T>(work: () => T): T {
      const inherited = metadata();
      const annotations = inherited?.size ? new Map(inherited) : undefined;
      if (annotations) {
        for (const key of Object.keys(patch)) annotations.delete(key);
      }
      const fields = Object.freeze({ ...context(), ...patch });
      return active.run({ fields, metadata: annotations }, work);
    },
  };
}

/**
 * Save the active IDs, incoming trace headers and local emitter for later work.
 * Without a local emitter, each run uses the process default at that time.
 * Other async context stays with the caller.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * const job = mtel.scope({ file_id: "F42" }).run(mtel.snapshot);
 * job.run(() => console.log(mtel.context().file_id));
 * ```
 */
export function snapshot(): Scope {
  return capture(context(), forwarded.getStore(), metadata());
}

export function capture(
  fields: Fields,
  state: Remote | undefined,
  metadata?: ReadonlyMap<string, string>,
): Scope {
  const emitter = runtime.local.getStore();
  const values = { fields, metadata };
  return {
    run<T>(work: () => T): T {
      return runtime.local.run(emitter, () => forwarded.run(state, () => active.run(values, work)));
    },
  };
}
