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
