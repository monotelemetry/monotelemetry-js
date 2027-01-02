/**
 * Read and forward W3C Baggage and Trace Context on trusted calls.
 * @packageDocumentation
 */

import type { IncomingHttpHeaders } from "node:http";
import { unescape as decodeValue } from "node:querystring";
import { toUSVString } from "node:util";
import { context, metadata, type Fields, type Scope } from "./context.js";
import { forwarded, runtime, type Remote } from "./runtime.js";

/** Choose which headers this transport handles. Both protocols are enabled by default. */
export interface Protocols {
  /** Read or write W3C Baggage. */
  readonly baggage?: boolean;
  /** Read or write traceparent and tracestate as a pair. */
  readonly traceContext?: boolean;
}

/** @inline */
type Carrier = Headers | IncomingHttpHeaders;
type Initial = ConstructorParameters<typeof Headers>[0];
const token = /^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/;
const invalidValue = /[^\x21-\x7e]|["\\,;]|%(?![a-f0-9]{2})/i;

function properties(parts: string[]) {
  let suffix = "";
  for (const part of parts) {
    const equal = part.indexOf("=");
    const key = (equal < 0 ? part : part.slice(0, equal)).replace(/^[ \t]+|[ \t]+$/g, "");
    if (!token.test(key)) return;
    suffix += ";" + key;
    if (equal < 0) continue;
    const value = part.slice(equal + 1).replace(/^[ \t]+|[ \t]+$/g, "");
    if (invalidValue.test(value)) return;
    suffix += "=" + value;
  }
  return suffix;
}

function header(headers: Carrier, key: string) {
  if (headers instanceof Headers) return headers.get(key);
  const values: string[] = [];
  for (const name in headers) {
    if (!Object.hasOwn(headers, name) || name.toLowerCase() !== key) continue;
    const value = headers[name];
    if (Array.isArray(value)) values.push(...value);
    else if (value !== undefined) values.push(value);
  }
  return values.length ? values.join(",") : undefined;
}

function validState(raw: string) {
  if (raw.length > 8192 || /[^\t -~]/.test(raw)) return false;
  const parts = raw.split(",");
  const keys = new Set<string>();
  for (const rawPart of parts) {
    const part = rawPart.trim();
    if (!part) continue;
    const sep = part.indexOf("=");
    const key = part.slice(0, sep);
    const value = part.slice(sep + 1);
    if (keys.size >= 32 || sep < 1 || keys.has(key)) return false;
    if (!/^(?:[a-z][a-z0-9_*\/-]{0,255}|[a-z0-9][a-z0-9_*\/-]{0,240}@[a-z][a-z0-9_*\/-]{0,13})$/.test(key))
      return false;
    if (!/^[ -~]{1,256}$/.test(value) || value.includes("=")) return false;
    keys.add(key);
  }
  return keys.size > 0;
}

function remoteFrom(headers: Carrier): Remote | undefined {
  const parent = header(headers, "traceparent")?.replace(/^[ \t]+|[ \t]+$/g, "");
  if (!parent || parent.length > 512 || /[\r\n,]/.test(parent)) return;
  if (!/^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}(?:-[!-~]+)?$/.test(parent)) return;
  if (parent.startsWith("ff") || (parent.startsWith("00") && parent.length !== 55)) return;
  if (parent.slice(3, 35) === "0".repeat(32) || parent.slice(36, 52) === "0".repeat(16)) return;
  const raw = header(headers, "tracestate");
  return { parent, state: raw && validState(raw) ? raw : undefined };
}

function member(item: string) {
  const [pair = "", ...parts] = item.split(";");
  const index = pair.indexOf("=");
  if (index < 1) return;
  const key = pair.slice(0, index).replace(/^[ \t]+|[ \t]+$/g, "");
  const value = pair.slice(index + 1).replace(/^[ \t]+|[ \t]+$/g, "");
  if (!token.test(key) || invalidValue.test(value)) return;
  const suffix = properties(parts);
  if (suffix !== undefined) return { key, value, suffix };
}

function decode(headers: Carrier, annotations: Map<string, string>): Fields {
  const raw = header(headers, "baggage");
  if (!raw || Buffer.byteLength(raw) > 8192) return {};
  const entries = new Map<string, string>();
  const items = raw.split(",", 65);
  if (items.length > 64) return {};
  for (const item of items) {
    const parsed = member(item);
    if (!parsed) continue;
    const { key, value, suffix } = parsed;
    entries.set(key, decodeValue(value));
    if (suffix) annotations.set(key, suffix);
    else annotations.delete(key);
  }
  return Object.fromEntries(entries);
}

function baggage(previous: string | null): string | undefined {
  let bytes = Buffer.byteLength(previous ?? "");
  if (previous && bytes >= 8192) return previous;
  const members = previous ? previous.split(",") : [];
  if (members.length >= 64) return previous ?? undefined;
  const names = new Set(members.map((item) => member(item)?.key));
  const values = context();
  const annotations = metadata();
  const outgoing = previous ? [previous] : [];
  let count = members.length;
  for (const key of Object.keys(values).sort()) {
    if (!token.test(key) || names.has(key) || !Object.hasOwn(values, key)) continue;
    const value = values[key]!;
    if (count >= 64 || key.length + value.length + 1 > 8192 - bytes) return previous ?? undefined;
    const member = key + "=" + encodeURIComponent(toUSVString(value)) + (annotations?.get(key) ?? "");
    const size = member.length + (count ? 2 : 0);
    if (bytes + size > 8192) return previous ?? undefined;
    outgoing.push(member);
    bytes += size;
    count++;
  }
  return outgoing.length ? outgoing.join(", ") : undefined;
}

/**
 * Copy headers and add missing baggage. Forward Trace Context only when both trace headers are absent.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * import * as transport from "@monotelemetry/node/propagation";
 * const headers = mtel.scope({ file_id: "F42" }).run(() => transport.inject());
 * console.log(headers.get("baggage"));
 * ```
 */
export function inject(initial?: Initial, protocols: Protocols = {}): Headers {
  const headers = new Headers(initial);
  const value = protocols.baggage !== false && baggage(headers.get("baggage"));
  if (value) headers.set("baggage", value);
  const remote = forwarded.getStore();
  if (
    protocols.traceContext !== false &&
    remote &&
    !headers.has("traceparent") &&
    !headers.has("tracestate")
  ) {
    headers.set("traceparent", remote.parent);
    if (remote.state) headers.set("tracestate", remote.state);
  }
  return headers;
}

/**
 * Read headers once. Each run keeps the active emitter and fills missing IDs from Baggage.
 * With Trace Context enabled, a missing or invalid traceparent clears the forwarded trace.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * import * as transport from "@monotelemetry/node/propagation";
 * const incoming = transport.receive({ baggage: "file_id=F42" });
 * incoming.run(() => console.log(mtel.context().file_id));
 * ```
 */
export function receive(headers: Carrier, protocols: Protocols = {}): Scope {
  const incoming = new Map<string, string>();
  const fields = protocols.baggage === false ? {} : decode(headers, incoming);
  const trace = protocols.traceContext !== false;
  const remote = trace ? remoteFrom(headers) : undefined;
  return {
    run<T>(work: () => T): T {
      const local = context();
      const annotations = new Map(metadata());
      for (const [key, suffix] of incoming) {
        if (!Object.hasOwn(local, key)) annotations.set(key, suffix);
      }
      const values = { fields: Object.freeze({ ...fields, ...local }), metadata: annotations };
      const run = () => runtime.active.run(values, work);
      return trace ? forwarded.run(remote, run) : run();
    },
  };
}
