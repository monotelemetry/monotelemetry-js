import assert from "node:assert/strict";
import { test } from "node:test";
import { gunzipSync } from "node:zlib";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { isTracingSuppressed } from "@opentelemetry/core";
import * as mtel from "@monotelemetry/node";
import * as otel from "@monotelemetry/node/opentelemetry";
import { ScopeDBSink } from "@monotelemetry/node/scopedb";
import { context, ROOT_CONTEXT, trace } from "otel-api-1-9";
import { Client } from "scopedb";

test("OTel 1.9 context correlates events and suppresses database requests", async (t) => {
  assert.ok(context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable()));
  t.after(() => context.disable());
  const rows = [];
  const client = new Client("http://localhost", {
    async fetch(url, init) {
      const row = JSON.parse(gunzipSync(init.body).toString());
      rows.push({ context: row.context, suppressed: isTracingSuppressed(context.active()) });
      return Response.json({ num_rows_inserted: 1 });
    },
  });
  const app = mtel.createEmitter({
    source: { service: "comments" },
    sink: new otel.SpanContextSink(new otel.SuppressTracingSink(new ScopeDBSink(client))),
  });
  const ids = { traceId: "a".repeat(32), spanId: "b".repeat(16), traceFlags: 1 };
  context.with(trace.setSpanContext(ROOT_CONTEXT, ids), () => app.event("comment.posted"));
  await app.shutdown();
  assert.deepEqual(rows, [{ context: { trace_id: ids.traceId, span_id: ids.spanId }, suppressed: true }]);
});
