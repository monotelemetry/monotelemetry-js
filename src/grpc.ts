import {
  InterceptingCall,
  ServerInterceptingCall,
  type Interceptor,
  type ServerInterceptor,
} from "@grpc/grpc-js";
import { scope } from "./context.js";
import { propagation, type PropagationOptions } from "./propagation.js";

export function clientInterceptor(options?: PropagationOptions): Interceptor {
  const wire = propagation(options);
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
          if (value !== initial.get(key)) metadata.set(key, value);
        }
        next(metadata, listener);
      },
    });
}

export function serverInterceptor(options?: PropagationOptions): ServerInterceptor {
  const wire = propagation(options);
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
