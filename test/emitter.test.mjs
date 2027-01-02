import { TraceIdSink } from "@monotelemetry/node/tracecontext";
import { logStream } from "@monotelemetry/node/log";
import * as wire from "@monotelemetry/node/propagation";
import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { captureDiagnostics } from "./diagnostics.mjs";
import { test } from "node:test";
import { setImmediate } from "node:timers/promises";
import { TracerProvider } from "@opentelemetry/sdk-trace";
import * as mtel from "@monotelemetry/node";
import { spanProcessor } from "@monotelemetry/node/opentelemetry";

test("empty context keys are ignored while empty values shadow parent fields", async (t) => {
  const events = [];
  const app = mtel.createEmitter({
    source: {},
    sink: {
      emit(record) {
        events.push(record);
      },
    },
  });
  t.after(() => app.shutdown());
  await app.scope({ "": "ignored", file_id: "outer" }).run(async () => {
    await mtel.scope({ "": "ignored", file_id: "" }).run(async () => {
      await setImmediate();
      mtel.event("file.uploaded");
    });
    assert.deepEqual(mtel.context(), { file_id: "outer" });
  });
  assert.deepEqual(events[0].context, { file_id: "" });
});

test("renaming a body field keeps the same serialization rules", async () => {
  const records = [];
  const app = mtel.createEmitter({
    source: {},
    sink: {
      emit({ body }) {
        records.push(body);
      },
    },
  });
  const detail = { reason: new Error("offline") };
  app.run(() => mtel.event("retry", { error: detail, cause: detail }));
  await app.shutdown();
  assert.equal(records.length, 1);
  assert.deepEqual(records[0].error, records[0].cause);
});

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
      assert.equal(wire.inject().get("baggage"), "file_id=F42");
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

test("reusing a scope inherits each caller's fields, trace and emitter at run time", async (t) => {
  const events = [];
  function app(service) {
    const emitter = mtel.createEmitter({
      source: { service },
      sink: {
        emit(row) {
          events.push([row.context.project_id, row.name, row.source.service, row.context.file_id]);
        },
      },
    });
    t.after(() => emitter.shutdown());
    return emitter;
  }
  const indexer = app("indexer");
  const fields = { file_id: "F42", project_id: undefined };
  const [file, routed] = indexer
    .scope({ project_id: "initial" })
    .run(() => [mtel.scope(fields), indexer.scope(fields)]);
  fields.file_id = "F99";

  await Promise.all(
    ["A", "B"].map((id) => {
      const traceparent = "00-" + id.toLowerCase().repeat(32) + "-" + "1".repeat(16) + "-01";
      const baggage = `file_id=old;flag, project_id=${id};tag`;
      return app(id).run(() =>
        wire.receive({ baggage, traceparent }).run(async () => {
          for (const [name, scope] of [
            ["local", file],
            ["routed", routed],
          ]) {
            await scope.run(async () => {
              await setImmediate();
              assert.equal(wire.inject().get("traceparent"), traceparent);
              assert.equal(wire.inject().get("baggage"), `file_id=F42, project_id=${id};tag`);
              mtel.event(name);
            });
          }
          assert.equal(wire.inject().get("baggage"), baggage);
          mtel.event("resumed");
        }),
      );
    }),
  );

  for (const id of ["A", "B"]) {
    assert.deepEqual(
      events.filter(([project]) => project === id),
      [
        [id, "local", id, "F42"],
        [id, "routed", "indexer", "F42"],
        [id, "resumed", id, "old"],
      ],
    );
  }
});

test("snapshots retain baggage properties and the selected emitter after a rejected callback", async (t) => {
  const records = [];
  const sink = {
    emit(row) {
      records.push([row.source.service, row.name, row.context]);
    },
  };
  const worker = mtel.createEmitter({ source: { service: "worker" }, sink });
  const caller = mtel.createEmitter({ source: { service: "caller" }, sink });
  t.after(() => worker.shutdown());
  t.after(() => caller.shutdown());

  const fields = { file_id: "F42" };
  const incoming = wire.receive({ baggage: "project_id=P7;tag,file_id=F1;old" });
  const [original, updated] = incoming.run(() => [
    worker.run(mtel.snapshot),
    worker.scope(fields).run(mtel.snapshot),
  ]);
  fields.file_id = "F99";

  await caller.scope({ request_id: "R9" }).run(async () => {
    assert.equal(
      original.run(() => wire.inject().get("baggage")),
      "file_id=F1;old, project_id=P7;tag",
    );
    await assert.rejects(
      updated.run(async () => {
        await setImmediate();
        assert.equal(wire.inject().get("baggage"), "file_id=F42, project_id=P7;tag");
        mtel.event("file.indexed");
        caller.event("explicit");
        throw new Error("stop");
      }),
      /stop/,
    );
    mtel.event("resumed");
  });
  original.run(() => mtel.event("original"));
  assert.deepEqual(records, [
    ["worker", "file.indexed", { project_id: "P7", file_id: "F42" }],
    ["caller", "explicit", { project_id: "P7", file_id: "F42" }],
    ["caller", "resumed", { request_id: "R9" }],
    ["worker", "original", { project_id: "P7", file_id: "F1" }],
  ]);
});

test("queued snapshots restore only MonoTelemetry state and keep the worker isolated", async (t) => {
  const records = [];
  const request = new AsyncLocalStorage();
  const sink = {
    emit(row) {
      records.push([row.source.service, row.context, request.getStore()]);
    },
  };
  const uploader = mtel.createEmitter({ source: { service: "uploads" }, sink });
  const indexer = mtel.createEmitter({ source: { service: "indexer" }, sink });
  t.after(() => uploader.shutdown());
  t.after(() => indexer.shutdown());
  const background = mtel.snapshot();
  const [file, saved] = request.run("request", () =>
    uploader
      .scope({ project_id: "P7" })
      .run(() => [mtel.scope({ file_id: "F42" }).run(mtel.snapshot), mtel.snapshot()]),
  );
  await request.run("worker", () =>
    indexer.scope({ project_id: "P8" }).run(async () => {
      await assert.rejects(
        file.run(async () => {
          await setImmediate();
          mtel.event("file.opened");
          throw new Error("stop");
        }),
        /stop/,
      );
      saved.run(() => mtel.event("file.uploaded"));
      background.run(() => mtel.event("idle"));
      mtel.event("resumed");
    }),
  );
  assert.deepEqual(records, [
    ["uploads", { project_id: "P7", file_id: "F42" }, "worker"],
    ["uploads", { project_id: "P7" }, "worker"],
    ["indexer", { project_id: "P8" }, "worker"],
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
    const file = app.scope({ file_id: service });
    const result = await file.run(async () => {
      await setImmediate();
      mtel.event("uploaded");
      await app.flush();
      await app.shutdown();
      return service;
    });
    assert.deepEqual(calls, [service, "flush", "shutdown"]);
    return result;
  });
  assert.deepEqual(await Promise.all(tasks), ["one", "two"]);
});

test("spans use the emitter and context active at end", async (t) => {
  const local = [];
  const other = [];
  const worker = mtel.createEmitter({
    source: { service: "worker" },
    sink: {
      emit(r) {
        local.push(r);
      },
    },
  });
  const audit = mtel.createEmitter({
    source: { service: "audit" },
    sink: {
      emit(r) {
        other.push(r);
      },
    },
  });
  const stream = logStream();
  const provider = new TracerProvider({ spanProcessors: [spanProcessor()] });
  t.after(async () => {
    await provider.shutdown();
    await Promise.all([worker.shutdown(), audit.shutdown()]);
  });
  const file = mtel.scope({ file_id: "F42" });
  const span = file.run(() =>
    worker.run(() => {
      stream.write('{"msg":"hello"}');
      logStream(audit).write('{"msg":"explicit"}');
      return provider.getTracer("files").startSpan("index");
    }),
  );
  span.addEvent("indexed");
  await audit.run(() =>
    mtel.scope({ user_id: "U7" }).run(async () => {
      await Promise.resolve();
      span.end();
      assert.deepEqual(mtel.context(), { user_id: "U7" });
    }),
  );
  assert.deepEqual(
    local.map((r) => r.name),
    ["log"],
  );
  assert.equal(local[0].context.file_id, "F42");
  const { traceId, spanId } = span.spanContext();
  for (const record of other.slice(1)) {
    assert.equal(record.source.service, "audit");
    assert.deepEqual(record.context, { user_id: "U7", trace_id: traceId, span_id: spanId });
  }
  for (const record of [...local, ...other]) {
    assert.deepEqual(Object.keys(record), ["time", "name", "body", "source", "context"]);
  }
  assert.deepEqual(
    other.map((r) => r.name),
    ["log", "span", "indexed"],
  );
});

test("filters run at the right stage and fan-out isolates each branch", async () => {
  const received = [];
  const keep = (name) => name === "comment.posted";
  const selected = mtel.FilterSink.byEvent(
    {
      emit(row) {
        received.push(row.name);
      },
    },
    (row) => row.source.service === "comments" && row.context.user_id === "U7" && row.body.mentions === 1,
  );
  const app = mtel.createEmitter({
    source: { service: "comments" },
    sink: new mtel.MultiSink(
      new TraceIdSink(
        mtel.FilterSink.byName(
          {
            emit(row) {
              row.context.user_id = "other";
              row.body.mentions = 0;
              throw new Error("failed");
            },
          },
          keep,
        ),
      ),
      mtel.FilterSink.byName(selected, keep),
      mtel.FilterSink.byName(
        {
          emit(row) {
            received.push(row.name);
          },
        },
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

test("direct filter delivery respects the record's JSON representation", async (t) => {
  const lines = [];
  t.mock.method(process.stderr, "write", (line) => {
    lines.push(line);
    return true;
  });
  const sink = new mtel.TerminalSink({ color: false });
  const record = {
    time: "2026-01-01T00:00:00Z",
    name: "file.uploaded",
    body: { title: "private" },
    source: {},
    context: {},
    toJSON() {
      return { ...this, body: { title: "masked" } };
    },
  };
  await mtel.FilterSink.byName(sink, () => true).emit(record);
  await mtel.FilterSink.byEvent(sink, () => true).emit(record);
  assert.equal(lines.length, 2);
  assert.equal(lines[0], lines[1]);
  assert.match(lines[0], /title="masked"/);
  assert.doesNotMatch(lines[0], /private/);
});

test("nested filters check the name once before reading the body", async () => {
  const calls = [];
  const sink = new TraceIdSink(
    mtel.FilterSink.byEvent(
      mtel.FilterSink.byName(
        {
          emit(row) {
            calls.push(`emit ${row.name}`);
          },
        },
        (name) => {
          calls.push(`name ${name}`);
          return name === "accepted";
        },
      ),
      (row) => {
        calls.push(`event ${row.name}`);
        return true;
      },
    ),
  );
  const app = mtel.createEmitter({ source: {}, sink });
  const body = {
    get value() {
      calls.push("body");
      return 42;
    },
  };
  app.event("ignored", body);
  app.event("accepted", body);
  await app.flush();
  assert.deepEqual(calls, ["name ignored", "name accepted", "body", "event accepted", "emit accepted"]);
});

test("checking a name cannot feed diagnostic events back to the same emitter", () => {
  const received = [];
  const sink = mtel.FilterSink.byName(
    {
      emit(row) {
        received.push(row.name);
      },
    },
    (name) => {
      if (name !== "debug") app.event("debug");
      return true;
    },
  );
  const app = mtel.createEmitter({ source: {}, sink });
  app.event("task.started");
  assert.deepEqual(received, ["task.started"]);
});

test("a local emitter requires a sink and leaves service unset unless supplied", async () => {
  assert.throws(() => mtel.createEmitter({ source: {} }), /sink/);
  const rows = [];
  const app = mtel.createEmitter({
    source: {},
    sink: {
      emit(row) {
        rows.push(row);
      },
    },
  });
  app.event("start");
  await app.shutdown();
  assert.equal(Object.hasOwn(rows[0].source, "service"), false);
});

test("only string values can be bound to a scope", async () => {
  const app = mtel.createEmitter({ source: {}, sink: new mtel.TerminalSink() });
  assert.throws(() => mtel.scope(), TypeError);
  assert.throws(() => app.scope(), TypeError);
  for (const invalid of [null, 42, false, [], { key: 42 }, { key: false }]) {
    assert.throws(() => mtel.scope(invalid), TypeError);
    assert.throws(() => app.scope(invalid), TypeError);
  }
  await app.shutdown();
});

test("a broken name filter leaves native events, logs and spans available to other sinks", async (t) => {
  const stderr = captureDiagnostics(t);
  const seen = [];
  const app = mtel.createEmitter({
    source: { service: "comments" },
    sink: new mtel.MultiSink(
      mtel.FilterSink.byName({ emit() {} }, () => {
        throw new Error("invalid filter");
      }),
      {
        emit(record) {
          seen.push(record.name);
        },
      },
    ),
  });
  const processor = spanProcessor(app);
  const provider = new TracerProvider({ spanProcessors: [processor] });
  app.run(() => mtel.event("comment.posted"));
  logStream(app).end('{"msg":"posted"}');
  const span = provider.getTracer("comments").startSpan("index");
  span.addEvent("indexed");
  span.end();
  assert.deepEqual(seen, ["comment.posted", "log", "span", "indexed"]);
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
      mtel.FilterSink.byEvent(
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
        emit() {
          calls.push("sibling");
        },
        flush() {
          calls.push("flush");
        },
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
    () => {
      throw new Error("offline");
    },
    async () => {
      throw new Error("offline");
    },
  ]) {
    const app = mtel.createEmitter({
      source: {},
      sink: new mtel.MultiSink({ emit: output }, { emit: output }),
    });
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

test("custom sinks can use emit functions with their own call property", async () => {
  const sink = {
    names: [],
    emit(record) {
      this.names.push(record.name);
    },
  };
  sink.emit.call = "metadata";
  const app = mtel.createEmitter({ source: {}, sink });
  app.event("file.uploaded");
  await app.shutdown();
  assert.deepEqual(sink.names, ["file.uploaded"]);
});

test("an overridden built-in emit method receives a snapshot", async () => {
  const seen = [];
  class DeferredSink extends mtel.TerminalSink {
    async emit(record) {
      await setImmediate();
      seen.push(record.body.parts[0]);
    }
  }
  const app = mtel.createEmitter({ source: {}, sink: new DeferredSink() });
  const parts = [1];
  app.event("file.uploaded", { parts });
  parts[0] = 2;
  await app.shutdown();
  assert.deepEqual(seen, [1]);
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

test("terminal keeps repeated field names, hides source and preserves captured log fields", async (t) => {
  const lines = [];
  t.mock.method(process.stderr, "write", (line) => {
    lines.push(line);
    return true;
  });
  const sink = new mtel.TerminalSink({ color: false });
  const app = mtel.createEmitter({ source: { service: "comments" }, sink });
  app.scope({ post_id: "P42" }).run(() => app.event("comment.posted", { post_id: "local", note: "a\nb" }));
  logStream(app).end('{"level":40,"msg":"late"}\n');
  await app.shutdown();
  assert.equal(lines.length, 2);
  assert.match(
    lines[0],
    /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z comment\.posted post_id="local" note="a\\nb" post_id="P42"\n$/,
  );
  assert.match(lines[1], /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z log level="warn" message="late"\n$/);
});

test("log diagnostics ignore split records and never print malformed input", async (t) => {
  const stderr = captureDiagnostics(t);
  const seen = [];
  const app = mtel.createEmitter({ source: {}, sink: { emit: (record) => seen.push(record.name) } });
  const stream = logStream(app);
  stream.write('{"event":"work.');
  stream.write('started"}\n');
  assert.equal(stderr(), "");
  stream.write('{"private record"}\n{"private record"}\n');
  stream.end('{"event":"work.finished"}\n');
  await app.shutdown();
  assert.deepEqual(seen, ["work.started", "work.finished"]);
  assert.equal(stderr().match(/invalid JSON log record/g)?.length, 1);
  assert.doesNotMatch(stderr(), /private record/);
});

test("one unencodable field cannot discard other fields or sink branches", async (t) => {
  const lines = [],
    records = [];
  t.mock.method(process.stderr, "write", (line) => {
    lines.push(line);
    return true;
  });
  const sink = new mtel.MultiSink(
    new TraceIdSink(new mtel.TerminalSink({ color: false })),
    mtel.FilterSink.byEvent(
      {
        emit(r) {
          records.push(r.body);
        },
      },
      () => true,
    ),
  );
  const cycle = {};
  cycle.loop = cycle;
  const app = mtel.createEmitter({ source: {}, sink });
  app.event("attempt", {
    ok: 123,
    cycle,
    large: 3n,
    get unreadable() {
      throw new Error("private");
    },
    token: { toJSON: (key) => (key === "token" ? "masked" : "private") },
  });
  app.event("after", { ok: 456 });
  await app.shutdown();
  assert.deepEqual(records, [
    { ok: 123, cycle: null, large: null, unreadable: null, token: "masked" },
    { ok: 456 },
  ]);
  assert.equal(lines.length, 2);
  assert.match(lines[0], /ok=123 cycle=null large=null/);
});
