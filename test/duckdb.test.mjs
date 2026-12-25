import assert from "node:assert/strict";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { json } from "node:stream/consumers";
import { test } from "node:test";
import { DuckDBInstance } from "@duckdb/node-api";
import * as mtel from "monotelemetry";
import { DuckDBSink } from "monotelemetry/duckdb";

const schema = await readFile(
  new URL(import.meta.resolve("monotelemetry/duckdb/schema.sql")),
  "utf8",
);

async function connect(t) {
  const db = await DuckDBInstance.create(":memory:", { enable_external_access: "false" });
  const connection = await db.connect();
  t.after(() => {
    connection.closeSync();
    db.closeSync();
  });
  return connection;
}

async function query(connection, sql) {
  const result = await connection.runAndReadAll(sql);
  try {
    return result.getRows();
  } finally {
    result.closeSync();
  }
}

test("DuckDB writes scoped events and nested values only after the table exists", async (t) => {
  const connection = await connect(t);
  const source = { service: "comments", version: "2.4.1", runtime: { apps: [3, true, null] } };
  const context = { user_id: "U7", comment_id: "C9" };
  const sdk = mtel.createEmitter({
    source,
    captureLocation: false,
    sink: new DuckDBSink(connection, { batchSize: 2 }),
  });
  sdk.event("before.setup");
  await assert.rejects(sdk.flush(), { message: "DuckDBSink write failed (1 failed, 0 dropped)" });
  await query(connection, schema);

  const body = { mentions: 2, items: [true, null, 0.125, { text: "O'Brien 的评论" }] };
  mtel.scope(context).run(() => {
    sdk.event("comment.posted", body);
    sdk.event("mention.queued", { recipient_id: "U2" });
  });
  await sdk.shutdown();
  const rows = await query(
    connection,
    "SELECT to_json(e) FROM (SELECT name, source, context, body FROM events) e ORDER BY name",
  );
  assert.deepEqual(
    rows.map(([row]) => JSON.parse(row)),
    [
      { name: "comment.posted", source, context, body },
      { name: "mention.queued", source, context, body: { recipient_id: "U2" } },
    ],
  );
});

test("DuckDB preserves UTC nanoseconds and supports field queries on a qualified table", async (t) => {
  const connection = await connect(t);
  await query(connection, `SET TimeZone = 'Asia/Hong_Kong'; ${schema}`);
  const sink = new DuckDBSink(connection, { table: "memory.main.events" });
  const time = "2026-05-14T09:12:08.120456789Z";
  sink.emit({
    time,
    name: "comment.posted",
    source: { service: "comments", version: "2.4.1" },
    context: { user_id: "U7", post_id: "P42" },
    body: { mentions: 2 },
  });
  await sink.shutdown();
  const rows = await query(
    connection,
    `
    SELECT strftime(min(time), '%Y-%m-%dT%H:%M:%S.%nZ'), count(*), sum(body.mentions)
    FROM events
    WHERE name = 'comment.posted' AND source.service = 'comments'
      AND context.user_id = 'U7' AND context.post_id IN ('P42', 'P45')
      AND time >= TIMESTAMP '2026-05-14 09:12:00' AND time < TIMESTAMP '2026-05-14 09:24:00'
    GROUP BY date_trunc('minute', time)
  `,
  );
  assert.deepEqual(rows, [[time, 1n, 2n]]);
});

test("flush waits for OTLP and bounded database writes even when the queue fills", async (t) => {
  const received = [];
  const server = createServer(async (req, res) => {
    const { resourceLogs } = await json(req);
    for (const scope of resourceLogs[0].scopeLogs) {
      for (const log of scope.logRecords) received.push(log.eventName);
    }
    res.end("{}");
  });
  server.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  const connection = await connect(t);
  await query(connection, schema);

  mtel.init({
    source: { service: "comments" },
    sink: new DuckDBSink(connection, { batchSize: 1, maxQueueSize: 2 }),
    otlp: { endpoint: "http://127.0.0.1:" + server.address().port },
  });
  const body = { recipients: ["U1"] };
  mtel.event("first", body);
  body.recipients.push("U2");
  mtel.event("second", body);
  mtel.event("third");
  await assert.rejects(mtel.flush(), /1 dropped/);
  assert.deepEqual(received, ["first", "second", "third"]);

  mtel.event("fourth");
  await mtel.shutdown();
  assert.deepEqual(received, ["first", "second", "third", "fourth"]);
  const rows = await query(connection, "SELECT name, to_json(body) FROM events ORDER BY name");
  assert.deepEqual(
    rows.map(([name, row]) => [name, JSON.parse(row)]),
    [
      ["first", { recipients: ["U1"] }],
      ["fourth", {}],
      ["second", body],
    ],
  );
});
