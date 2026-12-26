import { types } from "node:util";
import type { Value } from "./index.js";

export function caughtValue(value: unknown, parents: Error[] = []): Value {
  if (value == null || typeof value === "number" || typeof value === "boolean") return value;
  if (typeof value === "function") return "[Function]";
  if (typeof value !== "object") return String(value);
  try {
    if (types.isNativeError(value)) {
      if (parents.includes(value)) return;
      return errorFields(value, parents);
    }
    const json = JSON.stringify(value, (_, item) =>
      types.isNativeError(item) ? caughtValue(item, parents) : item,
    );
    return JSON.parse(json);
  } catch {
    return "[Unserializable]";
  }
}

export function errorFields(error: Error, parents: Error[] = []): Record<string, Value> {
  const fields: Record<string, Value> = {
    name: error.name === "Error" ? error.constructor.name : error.name,
    message: error.message,
  };
  const stack = error.stack;
  if (typeof stack === "string") fields.stack = stack;
  const code = "code" in error ? error.code : undefined;
  if (typeof code === "string" || typeof code === "number") fields.code = code;
  const maxDepth = 8;
  const cause = Object.getOwnPropertyDescriptor(error, "cause")?.value;
  if (cause !== undefined && parents.length + 1 < maxDepth) {
    fields.cause = caughtValue(cause, [...parents, error]);
  }
  return fields;
}
