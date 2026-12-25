import assert from "node:assert/strict";
import { once } from "node:events";
import { test } from "node:test";
import { setImmediate } from "node:timers/promises";
import * as grpc from "@grpc/grpc-js";
import * as mtel from "@monotelemetry/node";
import { clientInterceptor, serverInterceptor } from "@monotelemetry/node/grpc";

const method = {
  path: "/test.Delivery/Notify",
  requestStream: false,
  responseStream: false,
  requestSerialize: (value) => Buffer.from(JSON.stringify(value)),
  requestDeserialize: (value) => JSON.parse(value.toString()),
  responseSerialize: (value) => Buffer.from(JSON.stringify(value)),
  responseDeserialize: (value) => JSON.parse(value.toString()),
};

test("gRPC metadata follows unary and streaming handlers on a shared channel", async (t) => {
  const definition = {
    notify: method,
    stream: { ...method, path: "/test.Delivery/Stream", requestStream: true, responseStream: true },
  };
  const service = new grpc.Server({ interceptors: [serverInterceptor()] });
  service.addService(definition, {
    async notify(call, done) {
      await setImmediate();
      done(null, { ctx: mtel.context(), body: call.request });
    },
    stream(call) {
      call.on("data", (msg) => call.write({ ctx: mtel.context(), body: msg }));
      call.on("end", () => call.end());
    },
  });
  const port = await new Promise((resolve, reject) =>
    service.bindAsync("127.0.0.1:0", grpc.ServerCredentials.createInsecure(), (error, p) =>
      error ? reject(error) : resolve(p),
    ),
  );
  const Client = grpc.makeGenericClientConstructor(definition, "Delivery");
  const client = new Client("127.0.0.1:" + port, grpc.credentials.createInsecure(), {
    interceptors: [clientInterceptor()],
  });
  t.after(() => {
    client.close();
    service.forceShutdown();
  });
  const metadata = new grpc.Metadata();
  metadata.set("baggage", "foreign=ok");
  const send = () =>
    new Promise((resolve, reject) =>
      client.notify({ recipient_id: "U2" }, metadata, (err, response) =>
        err ? reject(err) : resolve(response),
      ),
    );
  await Promise.all(
    ["C1", "C2"].map((comment_id) =>
      mtel.scope({ comment_id, local: "x", remote: "y" }).run(async () => {
        assert.deepEqual(await send(), {
          ctx: { comment_id, local: "x", remote: "y", foreign: "ok" },
          body: { recipient_id: "U2" },
        });
        const stream = client.stream();
        const messages = [];
        stream.on("data", (message) => messages.push(message));
        const completed = once(stream, "end");
        stream.write("one");
        stream.end("two");
        await completed;
        assert.deepEqual(messages, [
          { ctx: { comment_id, local: "x", remote: "y" }, body: "one" },
          { ctx: { comment_id, local: "x", remote: "y" }, body: "two" },
        ]);
      }),
    ),
  );
  assert.deepEqual(metadata.get("baggage"), ["foreign=ok"]);
  assert.deepEqual((await send()).ctx, { foreign: "ok" });
});
