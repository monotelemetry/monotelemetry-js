import assert from "node:assert/strict";
import { captureDiagnostics } from "./diagnostics.mjs";
import { once } from "node:events";
import { createServer } from "node:http";
import { json } from "node:stream/consumers";
import { test } from "node:test";
import { promisify } from "node:util";
import { createEmitter, scope } from "@monotelemetry/node";
import { SnowflakeSink } from "@monotelemetry/node/snowflake";

test("Snowflake binds typed event batches and leaves the caller's session open", async (t) => {
  const stderr = captureDiagnostics(t);
  process.env.SNOWFLAKE_DISABLE_PLATFORM_DETECTION = "true";
  const { default: snowflake } = await import("snowflake-sdk");
  snowflake.configure({ logLevel: "OFF", useEnvProxy: false });
  const queries = [];
  let fail = false;
  const server = createServer(async (req, res) => {
    res.setHeader("content-type", "application/json");
    if (req.url.startsWith("/session?delete=true")) return res.end('{"success":true}');
    if (!req.url.startsWith("/queries/v1/query-request?")) return res.writeHead(400).end();
    queries.push(await json(req));
    if (fail) {
      return res.end(JSON.stringify({ success: false, code: "002003", message: "private details" }));
    }
    res.end(JSON.stringify({ success: true, data: { rowtype: [], rowset: [], total: 0 } }));
  });
  server.listen(0, "127.0.0.1");
  let connection;
  t.after(async () => {
    try {
      if (connection?.isUp()) await promisify(connection.destroy).call(connection);
    } finally {
      server.close();
    }
  });
  await once(server, "listening");
  connection = snowflake.createConnection({
    account: "local",
    accessUrl: "http://127.0.0.1:" + server.address().port,
    sessionToken: "local-session",
  });
  for (const table of ["org.db.schema.events", "events; SELECT 1"]) {
    assert.throws(() => new SnowflakeSink(connection, { table }), TypeError);
  }

  const table = "analytics.public.events";
  const source = { service: "comments", service_version: "2.4.1" };
  const context = { user_id: "U7", post_id: "P42", comment_id: "C9" };
  const body = { mentions: 2, nested: { ids: ["U2", "U5", null], enabled: true, ratio: 0.125 } };
  const emitter = createEmitter({
    source,
    sink: await SnowflakeSink.create(connection, { table, autoCreateTable: true }),
  });
  scope(context).run(() => {
    emitter.event("comment.posted", body);
    emitter.event("mention.queued", { recipient_id: "U2" });
    emitter.event("mention.queued", { recipient_id: "U5" });
  });
  await emitter.shutdown();
  const create = queries.shift();
  assert.match(create.sqlText, /^CREATE TABLE IF NOT EXISTS IDENTIFIER\(\?\)/);
  assert.match(create.sqlText, /One row per MonoTelemetry event/);
  assert.equal(create.bindings[1].value, table);
  assert.equal(queries.length, 1);
  for (const { sqlText, bindings } of queries) {
    assert.equal(
      sqlText.replace(/\s+/g, " "),
      "INSERT INTO IDENTIFIER(?) (time, name, body, source, context) " +
        `SELECT TO_TIMESTAMP_NTZ(value:time::VARCHAR, 'YYYY-MM-DD"T"HH24:MI:SS.FF9"Z"'), ` +
        "value:name::VARCHAR, value:body, value:source, value:context " +
        "FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?)))",
    );
    assert.deepEqual(bindings[1], { type: "TEXT", value: table });
    assert.equal(bindings[2].type, "TEXT");
  }
  const batches = queries.map(({ bindings }) => JSON.parse(bindings[2].value));
  assert.deepEqual(
    batches.map((batch) => batch.length),
    [3],
  );
  const [posted, first, second] = batches.flat();
  assert.equal(posted.time, new Date(posted.time).toISOString());
  assert.deepEqual(Object.keys(posted), ["time", "name", "body", "source", "context"]);
  assert.match(posted.source.code_location, /^snowflake[.]test[.]mjs:\d+$/);
  assert.deepEqual(posted, {
    time: posted.time,
    name: "comment.posted",
    body,
    source: { ...source, component: "snowflake.test", code_location: posted.source.code_location },
    context,
  });
  assert.deepEqual([first.body, second.body], [{ recipient_id: "U2" }, { recipient_id: "U5" }]);

  const sink = new SnowflakeSink(connection);
  const event = {
    time: "2026-05-14T09:12:08.123456789Z",
    name: "comment.'posted?",
    source,
    context,
    body: { text: "中文\n'?" },
  };
  fail = true;
  sink.emit({ ...event, name: "before.setup" });
  await sink.flush();
  assert.match(stderr(), /SnowflakeSink batch write failed/);
  assert.doesNotMatch(stderr(), /local-test-key|private address|private detail/);
  assert.equal(queries.length, 2);
  assert.equal(queries[1].sqlText, queries[0].sqlText);
  fail = false;
  sink.emit(event);
  await sink.shutdown();
  assert.equal(queries.length, 3);
  assert.equal(queries[2].sqlText, queries[0].sqlText);
  assert.deepEqual(queries[2].bindings[1], { type: "TEXT", value: "events" });
  assert.deepEqual(JSON.parse(queries[2].bindings[2].value), [event]);
  assert.equal(connection.isUp(), true);
});
