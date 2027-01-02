import { TraceIdSink } from "@monotelemetry/node/tracecontext";
import * as wire from "@monotelemetry/node/propagation";
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { test } from "node:test";
import { gunzipSync } from "node:zlib";
import * as mtel from "@monotelemetry/node";
import { PostgresSink } from "@monotelemetry/node/postgres";
import { ScopeDBSink } from "@monotelemetry/node/scopedb";
import { Client } from "scopedb";
import { captureDiagnostics } from "./diagnostics.mjs";

test("database delivery preserves incoming IDs without loading OpenTelemetry", async () => {
  const require = createRequire(import.meta.url);
  const api = require.resolve("@opentelemetry/api");
  const core = require.resolve("@opentelemetry/core");
  const rows = [];
  const postgres = new PostgresSink({
    async query(_sql, [data]) {
      rows.push(...JSON.parse(data));
      return { rowCount: 1 };
    },
  });
  const client = new Client("http://localhost", {
    async fetch(_url, init) {
      rows.push(JSON.parse(gunzipSync(init.body).toString()));
      return Response.json({ num_rows_inserted: 1 });
    },
  });
  const app = mtel.createEmitter({
    source: {},
    sink: new TraceIdSink(new mtel.MultiSink(postgres, new ScopeDBSink(client))),
  });
  const id = "a".repeat(32);
  const traceparent = "00-" + id + "-" + "b".repeat(16) + "-01";
  wire.receive({ traceparent }).run(() => app.event("file.saved"));
  await app.shutdown();
  assert.deepEqual(
    rows.map((row) => row.context),
    [{ trace_id: id }, { trace_id: id }],
  );
  assert.equal(require.cache[api], undefined);
  assert.equal(require.cache[core], undefined);
});

test("only captured spans suppress database tracing when using a span processor", async (t) => {
  const { context } = await import("@opentelemetry/api");
  const { isTracingSuppressed } = await import("@opentelemetry/core");
  const { AsyncLocalStorageContextManager } = await import("@opentelemetry/context-async-hooks");
  const otel = await import("@monotelemetry/node/opentelemetry");
  assert.ok(context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable()));
  t.after(() => context.disable());
  const writes = [];
  const sink = new PostgresSink({
    async query(_sql, [data]) {
      const rows = JSON.parse(data);
      for (const row of rows) writes.push([row.name, isTracingSuppressed(context.active())]);
      return { rowCount: rows.length };
    },
  });
  const app = mtel.createEmitter({ source: {}, sink });
  app.event("before.capture");
  await app.flush();
  const disconnected = new otel.SpanContextSink(new otel.OpenTelemetrySink({}));
  assert.equal(typeof disconnected.emit, "function");
  app.event("unused.sink");
  await app.flush();
  const other = mtel.createEmitter({ source: {}, sink });
  const processor = otel.spanProcessor(app);
  const second = otel.spanProcessor(app);
  app.event("during.capture");
  other.event("independent");
  await processor.shutdown();
  await processor.shutdown();
  app.event("still.attached");
  await second.shutdown();
  app.event("detached");
  const { TracerProvider } = await import("@opentelemetry/sdk-trace");
  const provider = new TracerProvider({ spanProcessors: [otel.spanProcessor()] });
  app.run(() => {
    app.event("ordinary");
    provider.getTracer("worker").startSpan("read").end();
  });
  await provider.shutdown();
  await app.shutdown();
  await other.shutdown();
  assert.deepEqual(writes, [
    ["before.capture", false],
    ["unused.sink", false],
    ["during.capture", false],
    ["independent", false],
    ["still.attached", false],
    ["detached", false],
    ["ordinary", false],
    ["span", true],
  ]);
  assert.equal(isTracingSuppressed(context.active()), false);
});

test("wrapper properties cannot redirect writes away from the sinks drained by the emitter", async () => {
  const calls = [];
  const output = (name) => ({
    emit() {
      calls.push(name + " emit");
    },
    flush() {
      calls.push(name + " flush");
    },
    shutdown() {
      calls.push(name + " shutdown");
    },
  });
  const mapped = new mtel.MapSink(output("original"), (event) => event);
  const fanout = new mtel.MultiSink(mapped);
  const app = mtel.createEmitter({ source: {}, sink: fanout });
  assert.equal("sink" in mapped, false);
  assert.equal("sinks" in fanout, false);
  mapped.sink = output("replacement");
  fanout.sinks = [output("other")];
  app.event("file.uploaded");
  await app.flush();
  await app.shutdown();
  assert.deepEqual(calls, ["original emit", "original flush", "original shutdown"]);
});

test("a custom sink error code does not imply database retries", async (t) => {
  const stderr = captureDiagnostics(t);
  const app = mtel.createEmitter({
    source: {},
    sink: {
      emit() {
        throw Object.assign(new Error("private data"), { code: "40001" });
      },
    },
  });
  app.event("file.saved");
  await app.shutdown();
  assert.match(stderr(), /could not deliver an event to a sink/);
  assert.doesNotMatch(stderr(), /retries|SQLSTATE|private data/);
});

test("correlating a database write and suppressing its tracing are independent", async (t) => {
  const { context, ROOT_CONTEXT, trace } = await import("@opentelemetry/api");
  const { isTracingSuppressed } = await import("@opentelemetry/core");
  const { AsyncLocalStorageContextManager } = await import("@opentelemetry/context-async-hooks");
  const { SpanContextSink, SuppressTracingSink } = await import("@monotelemetry/node/opentelemetry");
  assert.ok(context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable()));
  t.after(() => context.disable());
  const writes = [];
  const database = new PostgresSink({
    async query(_sql, [data]) {
      const rows = JSON.parse(data);
      for (const row of rows) writes.push([row.context, isTracingSuppressed(context.active())]);
      return { rowCount: rows.length };
    },
  });
  const app = mtel.createEmitter({
    source: {},
    sink: new mtel.MultiSink(
      new SpanContextSink(database),
      new SuppressTracingSink(database),
      new SuppressTracingSink(new SpanContextSink(database)),
      database,
    ),
  });
  const ids = { traceId: "a".repeat(32), spanId: "b".repeat(16), traceFlags: 1 };
  context.with(trace.setSpanContext(ROOT_CONTEXT, ids), () => app.event("file.uploaded"));
  await app.shutdown();
  const pair = { trace_id: ids.traceId, span_id: ids.spanId };
  assert.deepEqual(writes, [
    [pair, false],
    [{}, true],
    [pair, true],
    [{}, false],
  ]);
});

test("a slow write warns without resolving flush or shutdown", async (t) => {
  const stderr = captureDiagnostics(t);
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const gate = Promise.withResolvers();
  const started = Promise.withResolvers();
  const database = new PostgresSink({
    async query() {
      started.resolve();
      await gate.promise;
      return { rowCount: 1 };
    },
  });
  const app = mtel.createEmitter({ source: {}, sink: database });
  app.event("file.uploaded");
  const done = [];
  const flush = app.flush().then(() => done.push("flush"));
  const shutdown = app.shutdown().then(() => done.push("shutdown"));
  await started.promise;
  t.mock.timers.tick(30001);
  await new Promise((resolve) => setImmediate(resolve));
  assert.match(stderr(), /still waiting for pending writes/);
  assert.deepEqual(done, []);
  gate.resolve();
  await Promise.all([flush, shutdown]);
  assert.deepEqual(done.sort(), ["flush", "shutdown"]);
});
