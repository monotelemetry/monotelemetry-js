import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { test } from "node:test";
import { gunzipSync } from "node:zlib";
import * as mtel from "@monotelemetry/node";
import { PostgresSink } from "@monotelemetry/node/postgres";
import { ScopeDBSink } from "@monotelemetry/node/scopedb";
import { Client } from "scopedb";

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
    sink: new mtel.TraceIdSink(new mtel.MultiSink(postgres, new ScopeDBSink(client))),
  });
  const id = "a".repeat(32);
  const traceparent = "00-" + id + "-" + "b".repeat(16) + "-01";
  mtel
    .propagation()
    .receive({ traceparent })
    .run(() => app.event("file.saved"));
  await app.shutdown();
  assert.deepEqual(
    rows.map((row) => row.context),
    [{ trace_id: id }, { trace_id: id }],
  );
  assert.equal(require.cache[api], undefined);
  assert.equal(require.cache[core], undefined);
});

test("only configuring the OpenTelemetry integration suppresses tracing during batch writes", async (t) => {
  const { context } = await import("@opentelemetry/api");
  const { isTracingSuppressed } = await import("@opentelemetry/core");
  const { AsyncLocalStorageContextManager } = await import("@opentelemetry/context-async-hooks");
  const otel = await import("@monotelemetry/node/opentelemetry");
  assert.ok(context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable()));
  t.after(() => context.disable());
  const writes = [];
  const sink = new PostgresSink({
    async query(_sql, [data]) {
      writes.push([JSON.parse(data)[0].name, isTracingSuppressed(context.active())]);
      return { rowCount: 1 };
    },
  });
  const app = mtel.createEmitter({ source: {}, sink });
  app.event("before.capture");
  await app.flush();
  const disconnected = new otel.SpanContextSink(new otel.OpenTelemetrySink({}));
  assert.equal(typeof disconnected.emit, "function");
  app.event("unused.sink");
  await app.flush();
  const processor = otel.spanProcessor(app);
  app.event("during.capture");
  await app.shutdown();
  await processor.shutdown();
  assert.deepEqual(writes, [
    ["before.capture", false],
    ["unused.sink", false],
    ["during.capture", true],
  ]);
  assert.equal(isTracingSuppressed(context.active()), false);
});
