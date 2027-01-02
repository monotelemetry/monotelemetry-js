import assert from "node:assert/strict";
import { captureDiagnostics } from "./diagnostics.mjs";
import { test } from "node:test";
import { BigQuery } from "@google-cloud/bigquery";
import * as mtel from "@monotelemetry/node";
import { BigQuerySink } from "@monotelemetry/node/bigquery";

test("BigQuery sends native JSON values through insertAll and reports row errors", async (t) => {
  const stderr = captureDiagnostics(t);
  const table = new BigQuery({ projectId: "demo-project" }).dataset("logs").table("events");
  const calls = [];
  table.request = async (request) => {
    calls.push(request);
    if (calls.length === 1) return [{}];
    return [{ insertErrors: [{ index: 0, errors: [{ reason: "invalid", message: "bad row" }] }] }];
  };
  const sink = new BigQuerySink(table);
  const app = mtel.createEmitter({ source: { service: "comments" }, sink });
  mtel.scope({ user_id: "U7" }).run(() => app.event("comment.posted", { data: ["中文", null, 2] }));
  await app.flush();
  assert.equal(calls[0].uri, "/insertAll");
  const { json } = calls[0].json.rows[0];
  assert.deepEqual(JSON.parse(json.body), { data: ["中文", null, 2] });
  assert.deepEqual(JSON.parse(json.context), { user_id: "U7" });
  assert.equal(JSON.parse(json.source).service, "comments");
  app.event("missing");
  await app.flush();
  assert.match(stderr(), /some rows were rejected/);
  assert.equal(calls.length, 2);
  await app.shutdown();
});

test("BigQuery preserves microseconds from high-resolution span timestamps", async () => {
  const batches = [];
  const sink = new BigQuerySink({ insert: async (rows) => batches.push(rows) });
  sink.emit({
    time: "2026-12-25T07:15:00.123456789Z",
    name: "span",
    body: {},
    source: {},
    context: {},
  });
  await sink.shutdown();
  assert.equal(batches[0][0].time, "2026-12-25T07:15:00.123456Z");
});

const endpoint = process.env.MTEL_BIGQUERY_EMULATOR;
test("BigQuery emulator stores all event fields", { skip: !endpoint }, async () => {
  const client = new BigQuery({ projectId: "mtel-local", apiEndpoint: endpoint });
  const name = "events_" + crypto.randomUUID().replaceAll("-", "");
  const table = client.dataset("telemetry").table(name);
  const open = () => BigQuerySink.create(table, { autoCreateTable: true });
  await (await open()).shutdown();
  const [metadata] = await table.getMetadata();
  assert.equal(metadata.description, "One row per MonoTelemetry event");
  await table.setMetadata({ description: "custom" });
  const sink = await open();
  const [existing] = await table.getMetadata();
  assert.equal(existing.description, "custom");
  const app = mtel.createEmitter({ source: { service: "node" }, sink });
  const id = crypto.randomUUID();
  mtel.scope({ request_id: id }).run(() => app.event("comment.posted", { data: ["中文", true, 42] }));
  await app.shutdown();
  const [rows] = await client.query(`
    SELECT time, name, JSON_VALUE(source, '$.service') AS service, JSON_VALUE(body, '$.data[0]') AS item
    FROM telemetry.${name} WHERE JSON_VALUE(context, '$.request_id') = '${id}'`);
  assert.equal(rows.length, 1);
  assert.ok(rows[0].time.value);
  assert.equal(rows[0].name, "comment.posted");
  assert.equal(rows[0].service, "node");
  assert.equal(rows[0].item, "中文");
});

test("BigQuery skips oversized rows without losing adjacent events or sending empty batches", async (t) => {
  const stderr = captureDiagnostics(t);
  const batches = [];
  const sink = new BigQuerySink({ insert: async (rows) => batches.push(rows.map((row) => row.name)) });
  const app = mtel.createEmitter({ source: {}, sink });
  const body = { text: "x".repeat(10_000_000) };
  app.event("before");
  app.event("oversized", body);
  app.event("after");
  await app.flush();
  app.event("oversized", body);
  await app.shutdown();
  assert.deepEqual(batches, [["before", "after"]]);
  assert.equal(stderr().match(/oversized event/g)?.length, 1);
});
