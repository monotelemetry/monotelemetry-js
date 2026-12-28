import assert from "node:assert/strict";
import { captureDiagnostics } from "./diagnostics.mjs";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { Client } from "pg";
import * as mtel from "@monotelemetry/node";
import { PostgresSink } from "@monotelemetry/node/postgres";

test("PostgreSQL validates and binds a qualified table and preserves nested JSON", async () => {
  const calls = [];
  const client = {
    async query(sql, [rows]) {
      calls.push({ sql, rows: JSON.parse(rows) });
      return { rowCount: 1 };
    },
  };
  assert.throws(() => new PostgresSink(client, { table: "events;select 1" }));
  const sink = new PostgresSink(client, { table: "app.events" });
  const emitter = mtel.createEmitter({ source: { service: "comments" }, sink });
  mtel.scope({ user_id: "U7" }).run(() => emitter.event("comment.posted", { data: ["中文", null, true] }));
  await emitter.shutdown();
  assert.match(calls[0].sql, /INSERT INTO "app"\."events"/);
  assert.deepEqual(calls[0].rows[0].body.data, ["中文", null, true]);
  assert.deepEqual(calls[0].rows[0].context, { user_id: "U7" });
});

const connectionString = process.env.MTEL_POSTGRES_URL;
test("PostgreSQL round trip and write diagnostics", { skip: !connectionString }, async (t) => {
  const stderr = captureDiagnostics(t);
  const client = new Client({ connectionString });
  await client.connect();
  t.after(() => client.end());
  const schema = await readFile(
    new URL(import.meta.resolve("@monotelemetry/node/postgres/schema.sql")),
    "utf8",
  );
  await client.query(schema.replace("CREATE TABLE", "CREATE TEMP TABLE"));
  const sink = new PostgresSink(client, { table: "pg_temp.events" });
  const emitter = mtel.createEmitter({ source: { service: "comments" }, sink });
  mtel.scope({ user_id: "U7" }).run(() => emitter.event("comment.posted", { count: 3 }));
  await emitter.flush();
  const { rows } = await client.query("SELECT time, name, body, source, context FROM events");
  assert.equal(rows.length, 1);
  assert.ok(rows[0].time.getTime() > 0);
  assert.equal(rows[0].name, "comment.posted");
  assert.equal(rows[0].source.service, "comments");
  assert.deepEqual(rows[0].context, { user_id: "U7" });
  assert.deepEqual(rows[0].body, { count: 3 });
  emitter.event("index.started");
  emitter.event("index.raw", { files: ["a\0b"] });
  emitter.event("index.finished", { text: "\\u0000" });
  await emitter.flush();
  assert.match(stderr(), /NUL in JSON string/);
  const indexed = await client.query("SELECT name, body FROM events WHERE name LIKE 'index.%' ORDER BY name");
  assert.deepEqual(indexed.rows, [
    { name: "index.finished", body: { text: "\\u0000" } },
    { name: "index.started", body: {} },
  ]);
  await client.query("DROP TABLE pg_temp.events");
  emitter.event("missing");
  await emitter.flush();
  assert.match(stderr(), /table does not exist/);
  await emitter.shutdown();
});

test("async submission waits for queue space and preserves the submitted event", async (t) => {
  const stderr = captureDiagnostics(t);
  const seen = [];
  const sink = new PostgresSink(
    {
      async query(_, [rows]) {
        seen.push(...JSON.parse(rows));
        return { rowCount: 1 };
      },
    },
    { maxQueueSize: 1 },
  );
  const record = { name: "saved", source: {}, context: {}, body: { id: 1 } };
  sink.emit(record);
  sink.emit(record);
  record.body.id = 2;
  const accepted = sink.emitAsync(record);
  record.body.id = 3;
  await accepted;
  await sink.shutdown();
  await sink.emitAsync(record);
  assert.deepEqual(
    seen.map((r) => r.body.id),
    [1, 2],
  );
  assert.match(stderr(), /queue is full .*row limit/);
  assert.match(stderr(), /sink is closed/);
});

test("only final failures are reported and byte pressure is distinct from oversized events", async (t) => {
  const stderr = captureDiagnostics(t);
  let attempts = 0;
  const sink = new PostgresSink(
    {
      async query() {
        ++attempts;
        if (attempts === 3) return { rowCount: 1 };
        throw Object.assign(new Error(), { code: attempts < 3 ? "40001" : "ETIMEDOUT" });
      },
    },
    { maxBufferedBytes: 64 },
  );
  sink.emit({ name: "x".repeat(64) });
  sink.emit({ name: "a".repeat(30) });
  sink.emit({ name: "b".repeat(30) });
  await sink.flush();
  assert.doesNotMatch(stderr(), /write failed/);
  sink.emit({ name: "c" });
  await sink.shutdown();
  assert.equal(attempts, 4);
  assert.match(stderr(), /oversized event/);
  assert.match(stderr(), /queue is full .*byte limit/);
  assert.match(stderr(), /PostgresSink batch write failed .*timed out.*batch size: 1/);
});

test("batch sizes do not defeat diagnostic throttling", async (t) => {
  const stderr = captureDiagnostics(t);
  const sink = new PostgresSink({
    async query() {
      throw Object.assign(new Error("private data"), { code: "40P01" });
    },
  });
  sink.emit({ name: "a" });
  sink.emit({ name: "b" });
  await sink.flush();
  sink.emit({ name: "c" });
  await sink.shutdown();
  assert.equal(stderr().match(/batch write failed/g)?.length, 1);
  assert.match(stderr(), /deadlock after retries.*batch size: 2/);
  assert.doesNotMatch(stderr(), /private data/);
});
