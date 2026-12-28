import type { Event } from "./index.js";
import { forwarded, runtime } from "./runtime.js";

/** Read-only string fields shared across related work. */
export type Fields = Readonly<Record<string, string>>;
export type ScopeFields<T> = T &
  (
    | Partial<Fields>
    | (T extends readonly unknown[] | ((...args: never[]) => unknown)
        ? never
        : { [K in keyof T]: string | undefined })
  );

const { active } = runtime;
const empty = Object.freeze({});

/**
 * Fill a missing, non-empty context key without modifying the original event.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * const record = {
 *   time: new Date().toISOString(), name: "file.uploaded",
 *   body: { size_bytes: 4096 }, source: { service: "uploads" }, context: { file_id: "F42" },
 * };
 * const tagged = mtel.addContext(record, "project_id", "P7");
 * console.log(tagged.context.project_id);
 * ```
 */
export function addContext(event: Event, key: string, value: string): Event {
  if (key === "" || Object.hasOwn(event.context, key)) return event;
  if (typeof key !== "string" || typeof value !== "string") {
    throw new TypeError("Context keys and values must be strings");
  }
  return { ...event, context: { ...event.context, [key]: value } };
}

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

/**
 * Capture the current fields and overlay the supplied strings, ignoring empty keys. Call run to activate them.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * const file = mtel.scope({ file_id: "F42" });
 * file.run(() => console.log(mtel.context()));
 * ```
 */
export function scope<T extends object>(fields: ScopeFields<T>) {
  return bind(fields, forwarded.getStore());
}

export function bind(fields: object, state: unknown, incoming?: ReadonlyMap<string, string>) {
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
    run<T>(work: () => T): T {
      return forwarded.run(state, () => active.run(values, work));
    },
  };
}
