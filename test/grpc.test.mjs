import { TraceIdSink } from "@monotelemetry/node/tracecontext";
import * as wire from "@monotelemetry/node/propagation";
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

async function connect(t, definition, handlers) {
  const service = new grpc.Server({ interceptors: [serverInterceptor()] });
  service.addService(definition, handlers);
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
  return client;
}

test("gRPC metadata follows unary and streaming handlers on a shared channel", async (t) => {
  const definition = {
    notify: method,
    stream: { ...method, path: "/test.Delivery/Stream", requestStream: true, responseStream: true },
  };
  const client = await connect(t, definition, {
    async notify(call, done) {
      await setImmediate();
      done(null, { ctx: mtel.context(), body: call.request });
    },
    stream(call) {
      call.on("data", (msg) => call.write({ ctx: mtel.context(), body: msg }));
      call.on("end", () => call.end());
    },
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
        const callbacks = [];
        stream.on("data", (message) => {
          callbacks.push(mtel.context().comment_id);
          messages.push(message);
        });
        stream.on("end", () => callbacks.push(mtel.context().comment_id));
        const completed = once(stream, "end");
        stream.write("one");
        stream.end("two");
        await completed;
        assert.deepEqual(callbacks, [comment_id, comment_id, comment_id]);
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

test("outgoing gRPC baggage is a single value even without local additions", async (t) => {
  const client = await connect(
    t,
    { notify: method },
    {
      notify(call, done) {
        done(null, call.metadata.get("baggage"));
      },
    },
  );
  const md = new grpc.Metadata();
  md.add("baggage", "tenant=;origin=edge");
  md.add("baggage", "lib=otel");
  const send = () =>
    new Promise((resolve, reject) =>
      client.notify({}, md, (error, result) => (error ? reject(error) : resolve(result))),
    );
  assert.deepEqual(await send(), ["tenant=;origin=edge, lib=otel"]);
  assert.deepEqual(await mtel.scope({ tenant: "local", user: "U7" }).run(send), [
    "tenant=;origin=edge, lib=otel, user=U7",
  ]);
  assert.deepEqual(md.get("baggage"), ["tenant=;origin=edge", "lib=otel"]);
});

test("cancelled gRPC calls retain the IDs received on their own stream", { timeout: 10000 }, async (t) => {
  const rows = [];
  const emitter = mtel.createEmitter({
    source: {},
    sink: {
      emit(row) {
        rows.push(row);
      },
    },
  });
  const ids = ["R1", "R2"];
  const cancelled = new Map(ids.map((id) => [id, Promise.withResolvers()]));
  t.after(() => emitter.shutdown());
  const client = await connect(
    t,
    { notify: method },
    {
      notify(call) {
        const { id } = call.request;
        call.once("cancelled", () => {
          emitter.event("delivery.cancelled", { id });
          cancelled.get(id).resolve();
        });
        call.sendMetadata(new grpc.Metadata());
      },
    },
  );
  await Promise.all(
    ids.map((id) =>
      mtel.scope({ request_id: id }).run(async () => {
        const result = Promise.withResolvers();
        const call = client.notify({ id }, (err) => result.resolve([err.code, mtel.context()]));
        await once(call, "metadata");
        call.cancel();
        assert.deepEqual(await result.promise, [grpc.status.CANCELLED, { request_id: id }]);
        await cancelled.get(id).promise;
      }),
    ),
  );
  assert.equal(rows.length, ids.length);
  for (const row of rows) assert.deepEqual(row.context, { request_id: row.body.id });
  assert.deepEqual(mtel.context(), {});
});

test("responses on one channel restore the caller's scope on success and failure", {
  timeout: 10000,
}, async (t) => {
  const rows = [];
  const emitter = mtel.createEmitter({
    source: {},
    sink: new TraceIdSink({
      emit(row) {
        rows.push(row);
      },
    }),
  });
  t.after(() => emitter.shutdown());
  const client = await connect(
    t,
    { notify: method },
    {
      async notify(call, done) {
        await setImmediate();
        if (call.request.fail) done({ code: grpc.status.FAILED_PRECONDITION });
        else done(null, mtel.context());
      },
    },
  );
  const calls = Array.from({ length: 8 }, (_, i) => {
    const id = "R" + i;
    const trace = (i + 1).toString(16).padStart(32, "0");
    const fail = i % 2 === 1;
    return wire
      .receive({
        baggage: "request_id=" + id,
        traceparent: "00-" + trace + "-1111111111111111-01",
      })
      .run(() =>
        emitter.run(
          () =>
            new Promise((resolve) => {
              client.notify({ fail }, (err, value) => {
                mtel.event(err ? "delivery.failed" : "delivery.sent", { id, trace });
                resolve(err?.code ?? value.request_id);
              });
            }),
        ),
      )
      .then((result) => assert.equal(result, fail ? grpc.status.FAILED_PRECONDITION : id));
  });
  await Promise.all(calls);
  assert.equal(rows.length, calls.length);
  for (const row of rows) {
    assert.deepEqual(row.context, { request_id: row.body.id, trace_id: row.body.trace });
  }
  assert.deepEqual(mtel.context(), {});
});
