/**
 * Propagate W3C headers on trusted HTTP routes and clients.
 * @packageDocumentation
 */

import { AsyncLocalStorage } from "node:async_hooks";
import { EventEmitter } from "node:events";
import type { IncomingHttpHeaders } from "node:http";
import { inject, receive, type Protocols } from "./propagation.js";

const lifecycle = new Set([
  "aborted",
  "close",
  "data",
  "drain",
  "end",
  "error",
  "finish",
  "readable",
  "timeout",
]);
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

/**
 * Bind incoming context for downstream handlers on a trusted HTTP route.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * import * as transport from "@monotelemetry/node/http";
 * const request = { headers: { baggage: "file_id=F42" } };
 * transport.middleware()(request, {}, () => console.log(mtel.context()));
 * ```
 */
export function middleware(protocols: Protocols = {}) {
  return (req: { headers: IncomingHttpHeaders }, res: unknown, next: () => void) => {
    bindLifecycle(req);
    bindLifecycle(res);
    receive(req.headers, protocols).run(next);
  };
}

/**
 * Wrap fetch for trusted destinations. Only "manual" preserves the redirect response. All other modes, including "follow", use "error" even for same-origin redirects or requests without context.
 *
 * @example
 * ```ts
 * import * as mtel from "@monotelemetry/node";
 * import * as transport from "@monotelemetry/node/http";
 * const send = transport.wrapFetch(async (_url, options) => {
 *   return new Response(new Headers(options?.headers).get("baggage"));
 * });
 * const reply = await mtel.scope({ file_id: "F42" }).run(() => send("https://index.internal"));
 * console.log(await reply.text());
 * ```
 */
export function wrapFetch(client: typeof fetch = globalThis.fetch, protocols: Protocols = {}): typeof fetch {
  return (input, init) => {
    const request = input instanceof Request ? input : undefined;
    const headers = inject(init?.headers ?? request?.headers, protocols);
    const mode = init?.redirect ?? request?.redirect;
    return client(input, {
      ...init,
      headers,
      redirect: mode === "manual" ? "manual" : "error",
    });
  };
}
