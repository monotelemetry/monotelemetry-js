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
  const schema = await readFile(new URL(import.meta.resolve("@monotelemetry/node/postgres/schema.sql")), "utf8");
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
  assert.match(stderr(), /invalid or oversized/);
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
