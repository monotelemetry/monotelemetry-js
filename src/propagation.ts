import { AsyncLocalStorage } from "node:async_hooks";
import { EventEmitter } from "node:events";
import type { IncomingHttpHeaders } from "node:http";
import { unescape } from "node:querystring";
import { toUSVString } from "node:util";
import { bind, context, metadata, remoteTrace, type Fields, type Remote } from "./context.js";
import { traceContext } from "./trace.js";

type Carrier = Headers | IncomingHttpHeaders;
type Initial = ConstructorParameters<typeof Headers>[0];
const token = /^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/;
const reserved = new Set(["traceId", "spanId", "traceFlags", "trace_id", "span_id", "trace_flags"]);

const invalidValue = /[^\x21-\x7e]|["\\,;]|%(?![a-f0-9]{2})/i;

function validKey(key: string) {
  return token.test(key) && !reserved.has(key) && !/^(traceparent|tracestate)$/i.test(key);
}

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
    if (
      !/^(?:[a-z][a-z0-9_*\/-]{0,255}|[a-z0-9][a-z0-9_*\/-]{0,240}@[a-z][a-z0-9_*\/-]{0,13})$/.test(
        key,
      )
    )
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

const lifecycle = new Set(["aborted", "close", "error", "finish", "timeout"]);
const tracked = new WeakSet<EventEmitter>();

function bindLifecycle(stream: unknown) {
  if (!(stream instanceof EventEmitter) || tracked.has(stream) || !Object.isExtensible(stream)) return;
  tracked.add(stream);
  const methods = ["on", "addListener", "once", "prependListener", "prependOnceListener"] as const;
  const { on, prependListener } = stream;
  for (const method of methods) {
    const subscribe = stream[method];
    const once = method === "once" || method === "prependOnceListener";
    const add = method === "prependOnceListener" ? prependListener : on;
    stream[method] = function (name, listener) {
      if (typeof name !== "string" || !lifecycle.has(name) || typeof listener !== "function") {
        return subscribe.call(this, name, listener);
      }
      const bound = AsyncLocalStorage.bind(listener);
      if (!once) return subscribe.call(this, name, Object.assign(bound, { listener }));
      const event: string = name;
      const target = this;
      let fired = false;
      function handler(...args: unknown[]) {
        if (fired) return;
        fired = true;
        target.removeListener(event, handler);
        return bound.apply(target, args);
      }
      handler.listener = listener;
      return add.call(this, name, handler);
    };
  }
}

export interface PropagationOptions {
  traceContext?: boolean;
}

export function propagation(options: PropagationOptions = {}) {
  if (
    !options ||
    typeof options !== "object" ||
    Array.isArray(options) ||
    Object.keys(options).some((key) => key !== "traceContext") ||
    (options.traceContext !== undefined && typeof options.traceContext !== "boolean")
  ) {
    throw new TypeError("Expected an options object with an optional boolean traceContext");
  }
  const trace = options.traceContext ?? true;

  function decode(headers: Carrier, annotations?: Map<string, string>): Fields {
    const raw = header(headers, "baggage");
    if (!raw || Buffer.byteLength(raw) > 8192) return {};
    const entries = new Map<string, string>();
    const local = context();
    const items = raw.split(",", 65);
    if (items.length > 64) return {};
    for (const item of items) {
      const [pair = "", ...parts] = item.split(";");
      const index = pair.indexOf("=");
      if (index < 1) continue;
      const key = pair.slice(0, index).replace(/^[ \t]+|[ \t]+$/g, "");
      if (!validKey(key) || Object.hasOwn(local, key)) continue;
      const value = pair.slice(index + 1).replace(/^[ \t]+|[ \t]+$/g, "");
      if (invalidValue.test(value)) continue;
      const suffix = properties(parts);
      if (suffix === undefined) continue;
      entries.set(key, unescape(value));
      if (suffix) annotations?.set(key, suffix);
      else annotations?.delete(key);
    }
    return Object.fromEntries(entries);
  }

  function extract(headers: Carrier): Fields {
    return decode(headers);
  }

  function baggage(previous?: string | null): string | undefined {
    let bytes = Buffer.byteLength(previous ?? "");
    if (previous && bytes >= 8192) return previous;
    const members = previous ? previous.split(",") : [];
    const names = new Set(members.map((item) => item.split("=", 1)[0]!.trim()));
    const values = context();
    const annotations = metadata();
    const outgoing = previous ? [previous] : [];
    let count = members.length;
    for (const key of Object.keys(values).sort()) {
      if (count >= 64) break;
      if (!validKey(key) || names.has(key) || !Object.hasOwn(values, key)) continue;
      const value = values[key]!;
      if (key.length + value.length + 1 > 8192 - bytes) continue;
      const member =
        key + "=" + encodeURIComponent(toUSVString(value)) + (annotations?.get(key) ?? "");
      const size = member.length + (count ? 2 : 0);
      if (bytes + size > 8192) continue;
      outgoing.push(member);
      bytes += size;
      count++;
    }
    return outgoing.length ? outgoing.join(", ") : undefined;
  }

  function inject(initial?: Initial): Headers {
    const headers = new Headers(initial);
    const value = baggage(headers.get("baggage"));
    if (value) headers.set("baggage", value);
    const remote = remoteTrace();
    if (
      trace &&
      remote &&
      !headers.has("traceparent") &&
      !headers.has("tracestate") &&
      !traceContext()
    ) {
      headers.set("traceparent", remote.parent);
      if (remote.state) headers.set("tracestate", remote.state);
    }
    return headers;
  }

  function receive(headers: Carrier) {
    const annotations = new Map<string, string>();
    const fields = decode(headers, annotations);
    return bind(fields, trace ? remoteFrom(headers) : undefined, annotations);
  }

  return {
    receive,
    extract,
    baggage,
    inject,
    middleware(req: { headers: IncomingHttpHeaders }, res: unknown, next: () => void) {
      bindLifecycle(req);
      bindLifecycle(res);
      receive(req.headers).run(next);
    },
    fetch(client: typeof fetch = globalThis.fetch): typeof fetch {
      return (input, init) => {
        const request = input instanceof Request ? input : undefined;
        const headers = inject(init?.headers ?? request?.headers);
        if (!headers.has("baggage") && !headers.has("traceparent") && !headers.has("tracestate"))
          return client(input, init);
        const mode = init?.redirect ?? request?.redirect;
        return client(input, {
          ...init,
          headers,
          redirect: mode === "manual" ? "manual" : "error",
        });
      };
    },
  };
}
