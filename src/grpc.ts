import {
  InterceptingCall,
  ServerInterceptingCall,
  type Interceptor,
  type ServerInterceptor,
} from "@grpc/grpc-js";
import { scope } from "./context.js";
import { propagation } from "./propagation.js";

export function clientInterceptor(keys: readonly string[]): Interceptor {
  const wire = propagation(keys);
  return (options, nextCall) =>
    new InterceptingCall(nextCall(options), {
      start(metadata, listener, next) {
        const current = metadata.get("baggage").join(",");
        const value = wire.baggage(current);
        if (value && value !== current) {
          metadata = metadata.clone();
          metadata.set("baggage", value);
        }
        next(metadata, listener);
      },
    });
}

export function serverInterceptor(keys: readonly string[]): ServerInterceptor {
  const wire = propagation(keys);
  return (_, call) =>
    new ServerInterceptingCall(call, {
      start(next) {
        let incoming = scope({});
        next({
          onReceiveMetadata(metadata, proceed) {
            incoming = scope(wire.extract({ baggage: metadata.get("baggage").join(",") }));
            incoming.run(() => proceed(metadata));
          },
          onReceiveMessage(message, proceed) {
            incoming.run(() => proceed(message));
          },
          onReceiveHalfClose(proceed) {
            incoming.run(proceed);
          },
        });
      },
    });
}
