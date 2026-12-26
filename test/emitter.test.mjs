import assert from "node:assert/strict";
import { captureDiagnostics } from "./diagnostics.mjs";
import { test } from "node:test";
import { setImmediate } from "node:timers/promises";
import { TracerProvider } from "@opentelemetry/sdk-trace";
import * as mtel from "@monotelemetry/node";
import { spanProcessor } from "@monotelemetry/node/opentelemetry";

test("a local emitter follows async work and restores the enclosing emitter", async (t) => {
  const records = [];
  const options = (service) => ({
    source: { service },
    sink: {
      emit(record) {
        assert.equal(record.source.service, service);
        assert.match(record.source.code_location, /^emitter\.test\.mjs:\d+$/);
        records.push([service, record.name, record.context]);
        mtel.event("recursive");
      },
    },
  });
  const worker = mtel.createEmitter(options("worker"));
  const audit = mtel.createEmitter(options("audit"));
  t.after(() => mtel.shutdown());
  await mtel.scope({ file_id: "F42" }).run(async () => {
    await worker.run(async () => {
      assert.equal(mtel.propagation().baggage(), "file_id=F42");
      mtel.event("start");
      mtel.init(options("default"));
      assert.throws(() => mtel.init(options("another")), /already initialized/);
      audit.event("explicit");
      await assert.rejects(
        audit.run(async () => {
          await setImmediate();
          mtel.event("nested");
          throw new Error("stop");
        }),
        /stop/,
      );
      mtel.event("done");
    });
    mtel.event("default");
  });
  assert.deepEqual(records, [
    ["worker", "start", { file_id: "F42" }],
    ["audit", "explicit", { file_id: "F42" }],
    ["audit", "nested", { file_id: "F42" }],
    ["worker", "done", { file_id: "F42" }],
    ["default", "default", { file_id: "F42" }],
  ]);
});

test("concurrent emitters isolate events, flush and shutdown", async () => {
  const tasks = ["one", "two"].map(async (service) => {
    const calls = [];
    const app = mtel.createEmitter({
      source: { service },
      sink: {
        emit(record) {
          calls.push(record.context.file_id);
        },
        async flush() {
          calls.push("flush");
        },
        async shutdown() {
          calls.push("shutdown");
        },
      },
    });
    const file = mtel.scope({ file_id: service });
    const result = await app.run(() =>
      file.run(async () => {
        await setImmediate();
        mtel.event("uploaded");
        await app.flush();
        await app.shutdown();
        return service;
      }),
    );
    assert.deepEqual(calls, [service, "flush", "shutdown"]);
    return result;
  });
  assert.deepEqual(await Promise.all(tasks), ["one", "two"]);
});

test("log streams use the active emitter and spans keep the one captured at start", async (t) => {
  const local = [];
  const other = [];
  const worker = mtel.createEmitter({ source: { service: "worker" }, sink: { emit(r) { local.push(r); } } });
  const audit = mtel.createEmitter({ source: { service: "audit" }, sink: { emit(r) { other.push(r); } } });
  const stream = mtel.logStream();
  const provider = new TracerProvider({ spanProcessors: [spanProcessor()] });
  t.after(() => provider.shutdown());
  const file = mtel.scope({ file_id: "F42" });
  const span = worker.run(() =>
    file.run(() => {
      stream.write('{"msg":"hello"}');
      audit.logStream().write('{"msg":"explicit"}');
      return provider.getTracer("files").startSpan("index");
    }),
  );
  audit.run(() => {
    span.addEvent("indexed");
    span.end();
  });
  assert.deepEqual(
    local.map((r) => r.name),
    ["log", "span.started", "indexed", "span.ended"],
  );
  assert.ok(local.every((r) => r.context.file_id === "F42"));
  for (const record of [...local, ...other]) {
    assert.deepEqual(Object.keys(record), ["time", "name", "body", "source", "context"]);
  }
  assert.deepEqual(
    other.map((r) => r.name),
    ["log"],
  );
});

test("filters run at the right stage and fan-out isolates each branch", async () => {
  const received = [];
  const keep = (name) => name === "comment.posted";
  const selected = new mtel.FilterSink(
    { emit(row) { received.push(row.name); } },
    (row) =>
      row.source.service === "comments" && row.context.user_id === "U7" && row.body.mentions === 1,
  );
  const app = mtel.createEmitter({
    source: { service: "comments" },
    sink: new mtel.MultiSink(
      new mtel.TraceIdSink(
        new mtel.NameFilterSink({
          emit(row) {
            row.context.user_id = "other";
            row.body.mentions = 0;
            throw new Error("failed");
          },
        }, keep),
      ),
      new mtel.NameFilterSink(selected, keep),
      new mtel.NameFilterSink(
        { emit(row) { received.push(row.name); } },
        (name) => name === "notification.sent",
      ),
    ),
  });
  mtel.scope({ user_id: "U7" }).run(() => {
    app.event("ignored", {
      get check() {
        throw new Error("body evaluated");
      },
    });
    app.event("comment.posted", { mentions: 0 });
    app.event("comment.posted", { mentions: 1 });
    app.event("notification.sent");
  });
  assert.deepEqual(received, ["comment.posted", "notification.sent"]);
  await app.flush();
  await app.shutdown();
});

test("all nested wrappers reject names before the caller location is captured", async () => {
  const sink = new mtel.TraceIdSink(
    new mtel.FilterSink(
      new mtel.NameFilterSink(
        { emit() { assert.fail(); } },
        () => false,
      ),
      () => assert.fail(),
    ),
  );
  const app = mtel.createEmitter({ source: {}, sink });
  const original = Error.captureStackTrace;
  try {
    Error.captureStackTrace = () => {
      throw new Error("stack inspected");
    };
    app.event("ignored");
    await app.flush();
  } finally {
    Error.captureStackTrace = original;
  }
});

test("checking a name cannot feed diagnostic events back to the same emitter", () => {
  const received = [];
  const sink = new mtel.NameFilterSink(
    { emit(row) { received.push(row.name); } },
    (name) => {
      if (name !== "debug") app.event("debug");
      return true;
    },
  );
  const app = mtel.createEmitter({ source: {}, sink });
  app.event("task.started");
  assert.deepEqual(received, ["task.started"]);
});

test("obsolete output settings fail before recording events", () => {
  assert.throws(() => mtel.createEmitter({ source: {}, otlp: {} }), /OpenTelemetrySink/);
  assert.throws(() => mtel.createEmitter({ source: {}, captureLocation: false }), /locations/);
});

test("only string values can be bound to a scope", () => {
  for (const invalid of [null, 42, false, [], { key: 42 }, { key: false }]) {
    assert.throws(() => mtel.scope(invalid), TypeError);
  }
});

test("a broken name filter leaves native events, logs and spans available to other sinks", async (t) => {
  const stderr = captureDiagnostics(t);
  const seen = [];
  const app = mtel.createEmitter({
    source: { service: "comments" },
    sink: new mtel.MultiSink(
      new mtel.NameFilterSink(
        { emit() {} },
        () => { throw new Error("invalid filter"); },
      ),
      { emit(record) { seen.push(record.name); } },
    ),
  });
  const processor = spanProcessor(app);
  const provider = new TracerProvider({ spanProcessors: [processor] });
  app.run(() => mtel.event("comment.posted"));
  app.logStream().end('{"msg":"posted"}');
  const span = provider.getTracer("comments").startSpan("index");
  span.addEvent("indexed");
  span.end();
  assert.deepEqual(seen, ["comment.posted", "log", "span.started", "indexed", "span.ended"]);
  assert.equal(stderr().match(/could not filter/g)?.length, 1);
  await processor.forceFlush();
  await provider.shutdown();
  await app.shutdown();
});

test("shutdown waits for rejected writes and isolates lifecycle failures", async (t) => {
  const stderr = captureDiagnostics(t);
  const calls = [];
  const app = mtel.createEmitter({
    source: {},
    sink: new mtel.MultiSink(
      new mtel.FilterSink(
        {
          async emit() {
            await setImmediate();
            calls.push("write");
            throw Object.assign(new Error("private address"), { code: "ECONNREFUSED" });
          },
        },
        () => true,
      ),
      {
        emit() { calls.push("sibling"); },
        flush() { calls.push("flush"); },
      },
      {
        emit() {},
        async shutdown() {
          calls.push("shutdown");
          throw new Error("close failed");
        },
      },
    ),
  });
  app.event("file.uploaded");
  await app.shutdown();
  assert.match(stderr(), /could not deliver an event.*connection refused/);
  assert.match(stderr(), /sink shutdown failed/);
  assert.doesNotMatch(stderr(), /private address|close failed/);
  assert.deepEqual(calls, ["sibling", "write", "flush", "shutdown"]);
});

test("sync and async sink errors cannot interrupt flush", async () => {
  for (const output of [
    () => { throw new Error("offline"); },
    async () => { throw new Error("offline"); },
  ]) {
    const app = mtel.createEmitter({ source: {}, sink: new mtel.MultiSink({ emit: output }, { emit: output }) });
    app.event("comment.posted");
    await app.flush();
    await app.shutdown();
  }
});

test("asynchronous sinks see the same event snapshot alone and in a group", async () => {
  const seen = [];
  const output = {
    async emit(record) {
      await setImmediate();
      seen.push(record.body.file.id);
    },
  };
  for (const sink of [output, new mtel.MultiSink(output, output)]) {
    const app = mtel.createEmitter({ source: {}, sink });
    const file = { id: "F1" };
    app.event("file.uploaded", { file });
    file.id = "F2";
    await app.shutdown();
  }
  assert.deepEqual(seen, ["F1", "F1", "F1"]);
  assert.throws(() => mtel.createEmitter({ source: {}, sink: () => {} }), /emit/);
});

test("JSON values keep their wire representation across async sinks", async () => {
  const events = [];
  const output = {
    async emit(event) {
      await setImmediate();
      events.push(event);
    },
  };
  const source = { endpoint: new URL("https://example.com/files") };
  const app = mtel.createEmitter({ source, sink: new mtel.MultiSink(output, output) });
  source.endpoint.pathname = "/other";
  const file = new Proxy({ id: "F1" }, {});
  const bytes = Buffer.from([0, 42]);
  let calls = 0;
  app.event("file.uploaded", {
    file,
    bytes,
    url: new URL("https://example.com/files/F1"),
    meta: {
      toJSON() {
        calls++;
        return { file_id: file.id };
      },
    },
  });
  file.id = "F2";
  bytes.fill(1);
  await app.shutdown();
  assert.equal(calls, 1);
  assert.equal(events.length, 2);
  for (const event of events) {
    assert.equal(event.source.endpoint, "https://example.com/files");
    assert.deepEqual(event.body, {
      file: { id: "F1" },
      bytes: { type: "Buffer", data: [0, 42] },
      url: "https://example.com/files/F1",
      meta: { file_id: "F1" },
    });
  }
});
