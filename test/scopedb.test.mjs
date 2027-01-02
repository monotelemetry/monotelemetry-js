import { collectorSink } from "./collector.mjs";
import assert from "node:assert/strict";
import { captureDiagnostics } from "./diagnostics.mjs";
import { channel } from "node:diagnostics_channel";
import { once } from "node:events";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { buffer } from "node:stream/consumers";
import { test } from "node:test";
import { gunzipSync } from "node:zlib";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { isTracingSuppressed } from "@opentelemetry/core";
import * as mtel from "@monotelemetry/node";
import * as otel from "@monotelemetry/node/opentelemetry";
import { ScopeDBSink } from "@monotelemetry/node/scopedb";
import { context } from "@opentelemetry/api";
import { ROOT_CONTEXT, trace } from "otel-api-1-9";
import { Client } from "scopedb";

async function receiver(t, respond) {
  const server = createServer(async (req, res) => {
    const body = gunzipSync(await buffer(req)).toString();
    respond(req, res, body.trim().split("\n").map(JSON.parse));
  });
  server.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  return "http://127.0.0.1:" + server.address().port;
}

test("CommonJS can connect with the ESM ScopeDB client", async (t) => {
  const require = createRequire(import.meta.url);
  const batches = [];
  const endpoint = await receiver(t, (req, res, rows) => {
    batches.push([req.url, req.headers.authorization, rows[0].name]);
    res.end(JSON.stringify({ num_rows_inserted: rows.length }));
  });
  const { ScopeDBSink } = require("@monotelemetry/node/scopedb");
  const { Client } = await import("scopedb");
  const sink = new ScopeDBSink(new Client(endpoint, { apiKey: "test" }), { table: "comments" });
  const app = require("@monotelemetry/node").createEmitter({ source: {}, sink });
  app.event("comment.posted");
  await app.shutdown();
  assert.deepEqual(batches, [
    ["/v1/catalog/databases/scopedb/schemas/public/tables/comments/ingest", "Bearer test", "comment.posted"],
  ]);
});

test("OTel correlates spans from 1.9 instrumentation and skips database and collector requests", async (t) => {
  const rows = [];
  const endpoint = await receiver(t, (req, res, batch) => {
    rows.push(...batch);
    res.end(JSON.stringify({ num_rows_inserted: batch.length }));
  });
  const sink = new ScopeDBSink(new Client(endpoint));
  const records = [];
  const collector = createServer(async (req, res) => {
    const { resourceLogs } = JSON.parse((await buffer(req)).toString());
    records.push(...resourceLogs[0].scopeLogs[0].logRecords);
    res.end("{}");
  });
  collector.listen(0, "127.0.0.1");
  await once(collector, "listening");
  const requests = [];
  const watch = () => requests.push(isTracingSuppressed(context.active()));
  const channels = [channel("undici:request:create"), channel("http.client.request.start")];
  for (const ch of channels) ch.subscribe(watch);
  t.after(() => {
    for (const ch of channels) ch.unsubscribe(watch);
    context.disable();
    collector.close();
  });
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  const output = collectorSink(t, "http://127.0.0.1:" + collector.address().port);
  const app = mtel.createEmitter({
    source: { service: "comments" },
    sink: new mtel.MultiSink(output.sink, new otel.SpanContextSink(new otel.SuppressTracingSink(sink))),
  });
  const ids = { traceId: "a".repeat(32), spanId: "b".repeat(16) };
  context.with(trace.setSpanContext(ROOT_CONTEXT, { ...ids, traceFlags: 1 }), () => {
    app.event("comment.posted");
    mtel.scope({ trace_id: "own" }).run(() => app.event("comment.hidden"));
  });
  app.event("comment.restored");
  await app.shutdown();
  await output.flush();
  assert.deepEqual(
    rows.map((r) => r.context),
    [{ trace_id: ids.traceId, span_id: ids.spanId }, { trace_id: "own" }, {}],
  );
  assert.deepEqual(
    records.map((r) => r.traceId),
    [ids.traceId, undefined, undefined],
  );
  assert.deepEqual(
    records.map((r) => r.spanId),
    [ids.spanId, undefined, undefined],
  );
  assert.deepEqual(requests, [true, true]);
});

test("ScopeDB exports scoped events on flush and shutdown without capturing its own requests", async (t) => {
  const batches = [];
  const endpoint = await receiver(t, (req, res, rows) => {
    batches.push({ method: req.method, path: req.url, rows });
    res.end(JSON.stringify({ num_rows_inserted: rows.length }));
  });
  const client = new Client(endpoint, {
    fetch(url, init) {
      mtel.event("client.request");
      return fetch(url, init);
    },
  });
  const sink = new ScopeDBSink(client, { table: "telemetry.audit.comments" });
  const source = { service: "comments", service_version: "1.0" };
  mtel.init({ source, sink });
  t.after(mtel.shutdown);
  const context = { user_id: "U7", comment_id: "C9" };
  const body = { count: 2, recipients: ["U1", "U2"], review: { done: false, reason: null } };
  mtel.scope(context).run(() => {
    mtel.event("comment.posted", body);
    mtel.event("mention.sent", { recipient_id: "U1" });
  });
  await mtel.flush();
  assert.equal(batches.length, 1);
  const [posted, sent] = batches[0].rows;
  const time = new Date(posted.time).toISOString();
  assert.deepEqual(Object.keys(posted), ["time", "name", "body", "source", "context"]);
  assert.match(posted.source.code_location, /^scopedb[.]test[.]mjs:\d+$/);
  assert.deepEqual(posted, {
    time,
    name: "comment.posted",
    body,
    source: { ...source, component: "scopedb.test", code_location: posted.source.code_location },
    context,
  });
  assert.deepEqual(sent.context, context);
  mtel.event("worker.stopped");
  await Promise.all([mtel.shutdown(), mtel.shutdown()]);
  assert.deepEqual(
    batches.map(({ rows }) => rows.map((row) => row.name)),
    [["comment.posted", "mention.sent"], ["worker.stopped"]],
  );
  for (const batch of batches) {
    assert.equal(batch.method, "POST");
    assert.equal(batch.path, "/v1/catalog/databases/telemetry/schemas/audit/tables/comments/ingest");
  }
});

test("ScopeDB reports missing tables without exposing credentials or modifying the catalog", async (t) => {
  const stderr = captureDiagnostics(t);
  const requests = [];
  const endpoint = await receiver(t, (req, res, rows) => {
    requests.push([req.method, req.url, rows[0].name]);
    if (requests.length === 1) {
      const error = { code: "not_found", message: "missing table " + req.headers.authorization };
      return res.writeHead(404).end(JSON.stringify({ error }));
    }
    res.end(JSON.stringify({ num_rows_inserted: rows.length }));
  });
  const client = new Client(endpoint, { apiKey: "local-test-key" });
  const sdk = mtel.createEmitter({ source: {}, sink: new ScopeDBSink(client) });
  t.after(sdk.shutdown);
  sdk.event("first");
  await sdk.flush();
  assert.match(stderr(), /ScopeDB.*HTTP 404/);
  assert.doesNotMatch(stderr(), /local-test-key|private address|private detail/);
  sdk.event("second");
  await sdk.shutdown();
  const path = "/v1/catalog/databases/scopedb/schemas/public/tables/events/ingest";
  assert.deepEqual(requests, [
    ["POST", path, "first"],
    ["POST", path, "second"],
  ]);
});

test("ScopeDB counts the row being sent until the request completes", async (t) => {
  const stderr = captureDiagnostics(t);
  const started = Promise.withResolvers();
  const resume = Promise.withResolvers();
  const writes = [];
  const client = new Client("http://localhost", {
    async fetch(_url, init) {
      const rows = gunzipSync(init.body).toString().trim().split("\n").map(JSON.parse);
      writes.push(...rows);
      started.resolve();
      await resume.promise;
      return Response.json({ num_rows_inserted: rows.length });
    },
  });
  const sink = new ScopeDBSink(client, { maxQueueSize: 1 });
  const app = mtel.createEmitter({ source: {}, sink });
  app.event("first");
  await started.promise;
  app.event("overflow");
  resume.resolve();
  await app.flush();
  app.event("after");
  await app.shutdown();
  assert.deepEqual(
    writes.map((r) => r.name),
    ["first", "after"],
  );
  assert.match(stderr(), /row limit/);
});

test("shared ScopeDB writes isolate tracing without doubling queue capacity", async (t) => {
  const stderr = captureDiagnostics(t);
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  t.after(() => context.disable());
  const writes = [];
  const client = new Client("http://localhost", {
    async fetch(_url, init) {
      const rows = gunzipSync(init.body).toString().trim().split("\n").map(JSON.parse);
      for (const row of rows) writes.push([row.name, isTracingSuppressed(context.active())]);
      return Response.json({ num_rows_inserted: rows.length });
    },
  });
  const sink = new ScopeDBSink(client, { maxQueueSize: 2, maxBufferedBytes: 2048 });
  const app = mtel.createEmitter({ source: {}, sink: new otel.SuppressTracingSink(sink) });
  const other = mtel.createEmitter({ source: {}, sink });
  const body = { text: "x".repeat(1200) };
  app.event("attached", body);
  other.event("over.bytes", body);
  other.event("independent");
  app.event("over.limit");
  await app.flush();
  other.event("detached");
  await app.shutdown();
  await other.shutdown();
  assert.match(stderr(), /byte limit/);
  assert.deepEqual(writes.sort(), [
    ["attached", true],
    ["detached", false],
    ["independent", false],
  ]);
});

test("ScopeDB auto creation checks the catalog version and preserves a concurrent create", async (t) => {
  const requests = [];
  const server = createServer(async (req, res) => {
    requests.push([req.method, req.url]);
    res.setHeader("Content-Type", "application/json");
    if (requests.length === 1) {
      res.writeHead(404).end(JSON.stringify({ error: { code: "not_found", message: "absent" } }));
      return;
    }
    if (req.method === "GET") {
      res.setHeader("ETag", '"13"');
      res.end(JSON.stringify({ name: "custom", comment: "ours" }));
      return;
    }
    const definition = JSON.parse((await buffer(req)).toString());
    assert.equal(definition.name, "custom");
    assert.equal(definition.comment, "One row per MonoTelemetry event");
    assert.deepEqual(definition.columns[2].indexes, [{ type: "search" }]);
    if (req.url.endsWith("?dry_run=true")) {
      res.setHeader("ETag", '"12"');
      res.end(JSON.stringify({ before: null, after: definition, destructive: false }));
      return;
    }
    assert.equal(req.headers["if-match"], '"12"');
    res.writeHead(412).end(JSON.stringify({ error: { code: "precondition_failed", message: "changed" } }));
  });
  server.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  const client = new Client("http://127.0.0.1:" + server.address().port);
  const sink = await ScopeDBSink.create(client, { table: "db.logs.custom", autoCreateTable: true });
  await sink.shutdown();
  const path = "/v1/catalog/databases/db/schemas/logs/tables/custom";
  assert.deepEqual(requests, [
    ["GET", path],
    ["PUT", path + "?dry_run=true"],
    ["PUT", path],
    ["GET", path],
  ]);
});

test("ScopeDB only repeats confirmed catalog precondition failures", async (t) => {
  const calls = [];
  const server = createServer((req, res) => {
    res.setHeader("Content-Type", "application/json");
    if (req.method === "GET") {
      calls.push("get");
      res.writeHead(404).end(JSON.stringify({ error: { code: "not_found", message: "missing" } }));
    } else if (req.url.endsWith("?dry_run=true")) {
      calls.push("preview");
      res.setHeader("ETag", '"12"');
      res.end(
        JSON.stringify({
          before: null,
          after: { name: req.url.split("?")[0].split("/").at(-1) },
          destructive: false,
        }),
      );
    } else {
      calls.push("apply");
      const error = req.url.endsWith("/unknown")
        ? { code: "precondition_failed" }
        : { code: "proxy_error", message: "proxy" };
      res.writeHead(412).end(JSON.stringify({ error }));
    }
  });
  server.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  const client = new Client("http://127.0.0.1:" + server.address().port);
  for (const table of ["unknown", "other"]) {
    await assert.rejects(ScopeDBSink.create(client, { table, autoCreateTable: true }), { httpStatus: 412 });
    assert.deepEqual(calls.splice(0), ["get", "preview", "apply"]);
  }
});
