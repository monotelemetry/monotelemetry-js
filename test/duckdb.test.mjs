import { TraceIdSink } from "@monotelemetry/node/tracecontext";
import { execFileSync } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import assert from "node:assert/strict";
import { captureDiagnostics } from "./diagnostics.mjs";
import { test } from "node:test";
import { DuckDBInstance } from "@duckdb/node-api";
import * as mtel from "@monotelemetry/node";
import { DuckDBSink } from "@monotelemetry/node/duckdb";

const schema = await readFile(new URL(import.meta.resolve("@monotelemetry/node/duckdb/schema.sql")), "utf8");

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
  const stderr = captureDiagnostics(t);
  const connection = await connect(t);
  const source = { service: "comments", service_version: "2.4.1", runtime: { apps: [3, true, null] } };
  const context = { user_id: "U7", comment_id: "C9" };
  const sdk = mtel.createEmitter({
    source,
    sink: new DuckDBSink(connection),
  });
  sdk.event("before.setup");
  await sdk.flush();
  assert.match(stderr(), /table does not exist/);
  await query(connection, schema);

  const body = { mentions: 2, items: [true, null, 0.125, { text: "O'Brien 的评论" }] };
  mtel.scope(context).run(() => {
    sdk.event("comment.posted", body);
    sdk.event("mention.queued", { recipient_id: "U2" });
  });
  await sdk.shutdown();
  const rows = await query(
    connection,
    "SELECT to_json(e) FROM (SELECT name, body, source, context FROM events) e ORDER BY name",
  );
  assert.deepEqual(
    rows.map(([row]) => {
      const event = JSON.parse(row);
      assert.match(event.source.code_location, /^duckdb[.]test[.]mjs:\d+$/);
      assert.equal(event.source.component, "duckdb.test");
      delete event.source.code_location;
      delete event.source.component;
      return event;
    }),
    [
      { name: "comment.posted", body, source, context },
      { name: "mention.queued", body: { recipient_id: "U2" }, source, context },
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
    source: { service: "comments", service_version: "2.4.1" },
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

test("a full database queue drops the newest event without blocking a second sink", async (t) => {
  const stderr = captureDiagnostics(t);
  const received = [];
  const connection = await connect(t);
  await query(connection, schema);
  const app = mtel.createEmitter({
    source: { service: "comments" },
    sink: new mtel.MultiSink(new DuckDBSink(connection, { maxQueueSize: 2048 }), {
      emit(record) {
        received.push(record.name);
      },
    }),
  });
  const body = { recipients: ["U1"] };
  app.event("first", body);
  body.recipients.push("U2");
  for (let i = 1; i < 2048; ++i) app.event("queued");
  app.event("dropped");
  await app.flush();
  assert.match(stderr(), /queue is full/);
  assert.equal(received.length, 2049);
  assert.equal(received.at(-1), "dropped");
  app.event("recovered");
  await app.shutdown();
  assert.equal(received.at(-1), "recovered");
  assert.deepEqual(await query(connection, "SELECT count(*) FROM events WHERE name = 'queued'"), [[2047n]]);
  const rows = await query(
    connection,
    "SELECT name, to_json(body) FROM events WHERE name <> 'queued' ORDER BY name",
  );
  assert.deepEqual(
    rows.map(([name, row]) => [name, JSON.parse(row)]),
    [
      ["first", { recipients: ["U1"] }],
      ["recovered", {}],
    ],
  );
});

test("nested filters decide once and native errors remain queryable", async (t) => {
  const connection = await connect(t);
  await query(connection, schema);
  let calls = 0;
  let evaluated = 0;
  const sink = mtel.FilterSink.byName(new DuckDBSink(connection), () => calls++ % 2 === 0);
  const app = mtel.createEmitter({
    source: { service: "worker" },
    sink: new mtel.MultiSink(new TraceIdSink(mtel.FilterSink.byEvent(sink, () => true))),
  });
  const error = Object.assign(new TypeError("invalid input"), { code: "INVALID" });
  for (let index = 0; index < 6; ++index) {
    app.event("task.failed", {
      index,
      get error() {
        ++evaluated;
        app.event("recursive");
        return error;
      },
    });
  }
  await app.shutdown();
  assert.equal(calls, 6);
  assert.equal(evaluated, 3);
  const rows = await query(
    connection,
    `
    SELECT body.index::INT, body.error.name::VARCHAR, body.error.message::VARCHAR,
           body.error.code::VARCHAR, body.error.stack::VARCHAR
    FROM events ORDER BY 1`,
  );
  assert.deepEqual(
    rows,
    [0, 2, 4].map((i) => [i, "TypeError", "invalid input", "INVALID", error.stack]),
  );
});

test("body field names preserve values and bounded error chains through DuckDB", async (t) => {
  const connection = await connect(t);
  await query(connection, schema);
  const app = mtel.createEmitter({ source: {}, sink: new DuckDBSink(connection) });
  const root = Object.assign(new TypeError("offline"), { code: "ECONNREFUSED", socket: {} });
  const error = new Error("send failed", { cause: root });
  root.cause = error;
  const circular = {};
  circular.self = circular;
  let deep = new Error("root");
  for (let i = 0; i < 100; i++) deep = new Error("retry", { cause: deep });
  const failed = new Error("workers failed", { cause: [new TypeError("worker offline")] });
  const inputs = [
    error,
    "closed",
    { status: 503 },
    new Error("code", { cause: 42n }),
    new Error("cycle", { cause: circular }),
    deep,
    failed,
  ];
  mtel.scope({ job_id: "J1" }).run(() => {
    for (const [index, value] of inputs.entries())
      app.event("job.failed", { index, error: value, reason: value });
  });
  await app.shutdown();
  const rows = await query(
    connection,
    `
    SELECT to_json(body) FROM events WHERE context.job_id = 'J1' ORDER BY body.index::INT`,
  );
  const errors = rows.map(([row]) => {
    const { error, reason } = JSON.parse(row);
    assert.deepEqual(error, reason);
    return error;
  });
  assert.equal(errors.length, inputs.length);
  assert.deepEqual(errors[0], {
    name: "Error",
    message: error.message,
    stack: error.stack,
    cause: { name: "TypeError", message: root.message, stack: root.stack, code: root.code },
  });
  assert.equal(root.cause, error);
  assert.deepEqual(errors.slice(1, 3), ["closed", { status: 503 }]);
  assert.equal(errors[3].cause, "42");
  assert.equal(errors[4].cause, "[Unserializable]");
  let count = 0;
  for (let item = errors[5]; item; item = item.cause) count++;
  assert.equal(count, 8);
  assert.equal(errors[6].cause[0].message, "worker offline");
});

test("a short-lived process delivers its last DuckDB batch on natural exit", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "monotelemetry-duckdb-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, "events.duckdb");
  const source = `
    import { DuckDBInstance } from "@duckdb/node-api";
    import * as mtel from "@monotelemetry/node";
    import { DuckDBSink } from "@monotelemetry/node/duckdb";
    const db = await DuckDBInstance.create(process.argv[1]);
    const conn = await db.connect();
    await conn.run(${JSON.stringify(schema)});
    mtel.init({ source: { service: "files" }, sink: new DuckDBSink(conn) });
    mtel.event("file.saved");
  `;
  execFileSync(process.execPath, ["--input-type=module", "-e", source, file], { timeout: 10000 });
  const db = await DuckDBInstance.create(file);
  const conn = await db.connect();
  try {
    assert.deepEqual(await query(conn, "SELECT name FROM events"), [["file.saved"]]);
  } finally {
    conn.closeSync();
    db.closeSync();
  }
});

test("closing a local emitter keeps a shared DuckDB sink open for the process", async (t) => {
  const connection = await connect(t);
  await query(connection, schema);
  const sink = new DuckDBSink(connection);
  mtel.init({ source: { service: "uploads" }, sink });
  const worker = mtel.createEmitter({
    source: { service: "indexer" },
    sink: new mtel.MultiSink(
      new TraceIdSink(sink),
      mtel.FilterSink.byName(sink, () => false),
    ),
  });
  mtel.event("file.uploaded");
  worker.event("file.indexed");
  await worker.shutdown();
  assert.deepEqual(await query(connection, "SELECT count(*) FROM events"), [[2n]]);
  mtel.event("file.updated");
  await mtel.shutdown();
  assert.deepEqual(await query(connection, "SELECT name FROM events ORDER BY name"), [
    ["file.indexed"],
    ["file.updated"],
    ["file.uploaded"],
  ]);
});

test("a filtered DuckDB writer drains after the direct emitter shuts down", async (t) => {
  const connection = await connect(t);
  await query(connection, schema);
  const sink = new DuckDBSink(connection);
  const app = mtel.createEmitter({ source: { service: "uploads" }, sink });
  const worker = mtel.createEmitter({
    source: { service: "indexer" },
    sink: new mtel.MapSink(
      mtel.FilterSink.byName(sink, (name) => name === "file.indexed"),
      (event) => ({ ...event, name: event.body.alias }),
    ),
  });
  worker.event("internal", { alias: "file.indexed" });
  await worker.flush();
  assert.deepEqual(await query(connection, "SELECT name FROM events"), [["file.indexed"]]);
  app.event("file.uploaded");
  await app.shutdown();
  assert.deepEqual(await query(connection, "SELECT count(*) FROM events"), [[2n]]);
  worker.event("internal", { alias: "file.indexed" });
  await worker.shutdown();
  assert.deepEqual(await query(connection, "SELECT name FROM events ORDER BY name"), [
    ["file.indexed"],
    ["file.indexed"],
    ["file.uploaded"],
  ]);
  const stderr = captureDiagnostics(t);
  sink.emit({ time: new Date().toISOString(), name: "closed", body: {}, source: {}, context: {} });
  assert.match(stderr(), /sink is closed/);
});

test("DuckDB creates a qualified table once and preserves the owner's comment", async (t) => {
  const db = await connect(t);
  const options = { table: "main.custom", autoCreateTable: true };
  assert.throws(() => new DuckDBSink(db, options), /create/);
  await assert.rejects(DuckDBSink.create(db, { ...options, autoCreateTable: "false" }), TypeError);
  await assert.rejects(DuckDBSink.create(db, { ...options, maxQueueSize: 0 }), RangeError);
  const comment = "SELECT comment FROM duckdb_tables() WHERE table_name='custom'";
  assert.deepEqual(await query(db, comment), []);
  const app = mtel.createEmitter({ source: {}, sink: await DuckDBSink.create(db, options) });
  app.event("test.written");
  await app.shutdown();
  assert.deepEqual(await query(db, comment), [["One row per MonoTelemetry event"]]);
  await query(db, "COMMENT ON TABLE main.custom IS 'ours'");
  await (await DuckDBSink.create(db, options)).shutdown();
  assert.deepEqual(await query(db, comment), [["ours"]]);
  assert.deepEqual(await query(db, "SELECT name FROM main.custom"), [["test.written"]]);
});

test("DuckDB concurrent setup on separate connections creates one table", async () => {
  const db = await DuckDBInstance.create(":memory:");
  const connections = [await db.connect(), await db.connect()];
  try {
    await Promise.all(
      connections.map(async (conn) => {
        const sink = await DuckDBSink.create(conn, { autoCreateTable: true });
        await sink.shutdown();
      }),
    );
    assert.deepEqual(
      await query(connections[0], "SELECT comment FROM duckdb_tables() WHERE table_name='events'"),
      [["One row per MonoTelemetry event"]],
    );
  } finally {
    for (const connection of connections) connection.closeSync();
    db.closeSync();
  }
});
