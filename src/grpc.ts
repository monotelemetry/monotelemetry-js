/**
 * Carry W3C Baggage and Trace Context on trusted gRPC calls.
 * @packageDocumentation
 */

import { AsyncLocalStorage } from "node:async_hooks";
import {
  InterceptingCall,
  type InterceptingListener,
  ServerInterceptingCall,
  type Interceptor,
  type ServerInterceptor,
} from "@grpc/grpc-js";
import { scope } from "./context.js";
import { propagation } from "./propagation.js";

/**
 * Add shared context to outgoing RPC metadata on a trusted channel.
 *
 * @example
 * ```ts
 * import { Client, credentials } from "@grpc/grpc-js";
 * import { clientInterceptor } from "@monotelemetry/node/grpc";
 * const client = new Client("index.internal:443", credentials.createSsl(), {
 *   interceptors: [clientInterceptor()],
 * });
 * client.close();
 * ```
 */
export function clientInterceptor(): Interceptor {
  if (arguments.length) throw new TypeError("The interceptor takes no options");
  const wire = propagation();
  return (options, nextCall) =>
    new InterceptingCall(nextCall(options), {
      start(metadata, listener, next) {
        const initial = new Headers();
        for (const key of ["baggage", "traceparent", "tracestate"]) {
          for (const value of metadata.get(key)) initial.append(key, String(value));
        }
        const headers = wire.inject(initial);
        metadata = metadata.clone();
        for (const [key, value] of headers) {
          if (key === "baggage" || value !== initial.get(key)) metadata.set(key, value);
        }
        const run = AsyncLocalStorage.snapshot();
        next(metadata, {
          onReceiveMetadata: (md) => run(listener.onReceiveMetadata, md),
          onReceiveMessage: (message) => run(listener.onReceiveMessage, message),
          onReceiveStatus: (status) => run(listener.onReceiveStatus, status),
        } satisfies InterceptingListener);
      },
    });
}

/**
 * Bind incoming metadata for handlers on a trusted gRPC server.
 *
 * @example
 * ```ts
 * import { Server } from "@grpc/grpc-js";
 * import { serverInterceptor } from "@monotelemetry/node/grpc";
 * const server = new Server({ interceptors: [serverInterceptor()] });
 * server.forceShutdown();
 * ```
 */
export function serverInterceptor(): ServerInterceptor {
  if (arguments.length) throw new TypeError("The interceptor takes no options");
  const wire = propagation();
  class IncomingCall extends ServerInterceptingCall {
    override start(listener: Parameters<ServerInterceptingCall["start"]>[0]) {
      let incoming = scope({});
      super.start({
        onReceiveMetadata(metadata) {
          incoming = wire.receive({
            baggage: metadata.get("baggage").join(","),
            traceparent: metadata.get("traceparent").join(","),
            tracestate: metadata.get("tracestate").join(","),
          });
          incoming.run(() => listener.onReceiveMetadata(metadata));
        },
        onReceiveMessage(message) {
          incoming.run(() => listener.onReceiveMessage(message));
        },
        onReceiveHalfClose() {
          incoming.run(() => listener.onReceiveHalfClose());
        },
        onCancel() {
          incoming.run(() => listener.onCancel());
        },
      });
    }
  }
  return (_, call) => new IncomingCall(call);
}
