import type { IncomingHttpHeaders } from "node:http";
import { toUSVString } from "node:util";
import { context, scope, type Fields } from "./context.js";

type Carrier = Headers | IncomingHttpHeaders;
type Initial = ConstructorParameters<typeof Headers>[0];
const token = /^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/;
const reserved = new Set(["traceId", "spanId", "traceFlags", "trace_id", "span_id", "trace_flags"]);

export function propagation(keys: readonly string[]) {
  const allowed = new Set(keys.filter((key) => token.test(key) && !reserved.has(key)));

  function extract(headers: Carrier): Fields {
    const value = headers instanceof Headers ? headers.get("baggage") : headers.baggage;
    const raw = Array.isArray(value) ? value.join(",") : value;
    if (!raw || Buffer.byteLength(raw) > 8192) return {};
    const entries = new Map<string, string>();
    const local = context();
    for (const item of raw.split(",", 64)) {
      const pair = item.split(";", 1)[0]!;
      const index = pair.indexOf("=");
      if (index < 1) continue;
      const key = pair.slice(0, index).trim();
      if (!allowed.has(key) || Object.hasOwn(local, key)) continue;
      try {
        entries.set(key, decodeURIComponent(pair.slice(index + 1).trim()));
      } catch {
        continue;
      }
    }
    return Object.fromEntries(entries);
  }

  function baggage(previous?: string | null): string | undefined {
    let bytes = Buffer.byteLength(previous ?? "");
    if (previous && bytes >= 8192) return previous;
    const members = previous ? previous.split(",") : [];
    const names = new Set(members.map((item) => item.split("=", 1)[0]!.trim()));
    const values = context();
    const outgoing = previous ? [previous] : [];
    let count = members.length;
    for (const key of allowed) {
      if (count >= 64) break;
      if (names.has(key) || !Object.hasOwn(values, key)) continue;
      const value = values[key]!;
      if (key.length + value.length + 1 > 8192 - bytes) continue;
      const member = key + "=" + encodeURIComponent(toUSVString(value));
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
    return headers;
  }

  return {
    extract,
    baggage,
    inject,
    middleware(req: { headers: IncomingHttpHeaders }, _res: unknown, next: () => void) {
      scope(extract(req.headers)).run(next);
    },
    fetch(client: typeof fetch = globalThis.fetch): typeof fetch {
      return (input, init) => {
        const request = input instanceof Request ? input : undefined;
        const headers = inject(init?.headers ?? request?.headers);
        if (!headers.has("baggage")) return client(input, init);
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
