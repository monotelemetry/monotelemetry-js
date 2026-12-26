import assert from "node:assert/strict";
import { captureDiagnostics } from "./diagnostics.mjs";
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { text } from "node:stream/consumers";
import { test } from "node:test";
import { setTimeout } from "node:timers/promises";
import { ClickHouseLogLevel, createClient } from "@clickhouse/client";
import { createEmitter, scope } from "@monotelemetry/node";
import { ClickHouseSink } from "@monotelemetry/node/clickhouse";

const source = { service: "comments", service_version: "2.4.1", node: { primary: true, cores: 4 } };
const context = { user_id: "U7", post_id: "P42", comment_id: "C9" };
const posted = {
  time: "2026-05-14T09:14:08.120456789Z",
  name: "comment.posted",
  source,
  context,
  body: {
    mentions: 2,
    text: 'O\'Brien 的评论\n"quoted"',
    day: "2026-05-14",
    stats: {
      empty: {},
      items: [{ a: 1 }, { b: 2 }],
      score: 0.125,
      flags: [true, false],
      missing: null,
      "trace.id": "literal",
      trace: { id: "007" },
    },
    mixed: [false, "true", 1],
  },
};
const queued = {
  time: "2026-05-14T09:14:08.200000000Z",
  name: "mention.queued",
  source,
  context,
  body: { recipient_id: "U2" },
};

test("ClickHouse binds identifiers and sends scoped events in one JSONEachRow insert", async (t) => {
  const requests = [];
  const server = createServer(async (req, res) => {
    const params = new URL(req.url, "http://127.0.0.1").searchParams;
    requests.push({ params, rows: (await text(req)).trim().split("\n").map(JSON.parse) });
    res.end();
  });
  server.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  const client = createClient({
    url: "http://127.0.0.1:" + server.address().port,
    log: { level: ClickHouseLogLevel.OFF },
  });
  t.after(() => client.close());
  for (const table of ["db.schema.events", "events; DROP TABLE events"]) {
    assert.throws(() => new ClickHouseSink(client, { table }), TypeError);
  }
  const sdk = createEmitter({
    source,
    sink: new ClickHouseSink(client, { table: "analytics.events" }),
  });
  scope(context).run(() => {
    sdk.event(posted.name, posted.body);
    sdk.event(queued.name, queued.body);
  });
  await sdk.shutdown();
  assert.equal(requests.length, 1);
  const [{ params, rows }] = requests;
  assert.equal(params.get("param_database"), "analytics");
  assert.equal(params.get("param_table"), "events");
  assert.equal(params.get("async_insert"), "0");
  assert.equal(params.get("json_type_escape_dots_in_keys"), "1");
  assert.equal(params.get("wait_end_of_query"), "1");
  assert.equal(
    params.get("query"),
    "INSERT INTO {database:Identifier}.{table:Identifier} (time, name, body, source, context) FORMAT JSONEachRow",
  );
  assert.deepEqual(Object.keys(rows[0]), ["time", "name", "body", "source", "context"]);
  for (const row of rows) {
    assert.match(row.source.code_location, /^clickhouse[.]test[.]mjs:\d+$/);
    assert.equal(row.source.component, "clickhouse.test");
    delete row.source.code_location;
    delete row.source.component;
  }
  assert.deepEqual(rows, [
    { ...posted, time: new Date(rows[0].time).toISOString() },
    { ...queued, time: new Date(rows[1].time).toISOString() },
  ]);
});

test(
  "ClickHouse stores nanoseconds and nested values in the deployment schema",
  {
    skip: process.env.MONOTELEMETRY_TEST_CLICKHOUSE !== "1",
  },
  async (t) => {
    const stderr = captureDiagnostics(t);
    const password = randomUUID();
    function docker(...args) {
      return execFileSync("docker", ["--host=unix:///var/run/docker.sock", ...args], {
        encoding: "utf8",
        env: { PATH: process.env.PATH, CLICKHOUSE_PASSWORD: password },
      }).trim();
    }
    const id = docker(
      "run",
      "--rm",
      "--detach",
      "--pull=never",
      "--publish",
      "127.0.0.1::8123",
      "--env",
      "CLICKHOUSE_PASSWORD",
      "clickhouse/clickhouse-server:25.8",
    );
    t.after(() => docker("rm", "--force", "--volumes", id));
    const address = docker("port", id, "8123/tcp");
    assert.match(address, /^127\.0\.0\.1:\d+$/);
    const client = createClient({
      url: "http://" + address,
      password,
      log: { level: ClickHouseLogLevel.OFF },
      clickhouse_settings: {
        date_time_output_format: "iso",
        output_format_json_quote_64bit_integers: 0,
        json_type_escape_dots_in_keys: 1,
      },
    });
    t.after(() => client.close());
    for (let i = 0; ; i++) {
      const ping = await client.ping({ select: true });
      if (ping.success) break;
      if (i === 99) throw ping.error;
      await setTimeout(100);
    }

    const sink = new ClickHouseSink(client);
    sink.emit(posted);
    await sink.flush();
    assert.match(stderr(), /ClickHouseSink batch write failed/);
    assert.doesNotMatch(stderr(), /local-test-key|private address|private detail/);
    const schema = new URL(import.meta.resolve("@monotelemetry/node/clickhouse/schema.sql"));
    await client.command({ query: await readFile(schema, "utf8") });
    sink.emit(posted);
    await sink.flush();
    sink.emit(queued);
    await sink.shutdown();
    const result = await client.query({
      query: `SELECT time, name, body, source, context,
        body.recipient_id.:String AS recipient
      FROM events WHERE context['comment_id'] = 'C9' ORDER BY time`,
      format: "JSONEachRow",
    });
    const rows = await result.json();
    const stored = structuredClone(posted);
    delete stored.body.stats.empty;
    delete stored.body.stats.missing;
    assert.deepEqual(rows, [
      { ...stored, recipient: null },
      { ...queued, recipient: "U2" },
    ]);
    const totals = await client.query({
      query: `SELECT sum(body.mentions.:Int64) AS mentions FROM events
      WHERE name = 'comment.posted' AND source.service_version.:String = '2.4.1' AND source.node.cores.:Int64 = 4
        AND time >= toDateTime('2026-05-14 09:12:00', 'UTC')
        AND time < toDateTime('2026-05-14 09:24:00', 'UTC')
      GROUP BY toStartOfMinute(time)`,
      format: "JSONEachRow",
    });
    assert.deepEqual(await totals.json(), [{ mentions: 2 }]);
  },
);

test("rejections and timeouts reach stderr without logging the payload", async (t) => {
  const stderr = captureDiagnostics(t);
  const sink = new ClickHouseSink({
    async exec() {
      throw Object.assign(new Error("private address"), { code: "ETIMEDOUT" });
    },
  });
  const app = createEmitter({ source, sink });
  app.event("invalid", { value: 1n });
  app.event("posted");
  await app.flush();
  assert.match(stderr(), /invalid or oversized.*\n.*timed out/);
  assert.doesNotMatch(stderr(), /local-test-key|private address|private detail/);
  await app.flush();
  await app.shutdown();
});
