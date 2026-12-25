import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { test } from "node:test";
import * as mtel from "monotelemetry";

function fields(items) {
  return Object.fromEntries(items.map(({ key, value }) => [key, value]));
}

test("OTLP/HTTP exports batches, preserves value types and reports rejected records", async (t) => {
  const requests = [];
  const server = createServer(async (req, res) => {
    let text = "";
    for await (const chunk of req) text += chunk;
    requests.push({ headers: req.headers, path: req.url, ...JSON.parse(text).resourceLogs[0] });
    if (req.url === "/error") return res.writeHead(503).end();
    if (req.url === "/partial")
      return res.end(JSON.stringify({ partialSuccess: { rejectedLogRecords: "1" } }));
    if (req.url === "/redirect") return res.writeHead(307, { location: "/leaked" }).end();
    res.end("{}");
  });
  server.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  const base = "http://127.0.0.1:" + server.address().port;
  const source = { service: "comments", version: "1.0", region: "west", "cloud.region": "east" };
  mtel.init({ source, otlp: { endpoint: base, headers: { "x-tenant": "example" }, batchSize: 2 } });
  const ids = ["U2", "U5"];
  mtel.scope({ user_id: "U7", comment_id: "C9", service: "upstream" }).run(() => {
    mtel.event("comment.posted", {
      service: "details",
      mentions: 2,
      ids,
      user_id: undefined,
      optional: undefined,
      missing: [null, undefined],
      body: { complete: true, optional: undefined },
    });
    ids.push("later");
    mtel.event("mention.queued", { recipient_id: "U2" });
    mtel.event("mention.queued", { recipient_id: "U5" });
  });
  await mtel.flush();
  assert.deepEqual(
    requests.map((r) => r.scopeLogs[0].logRecords.length),
    [2, 1],
  );
  const first = requests[0];
  assert.equal(first.path, "/v1/logs");
  assert.equal(first.headers["content-type"], "application/json");
  assert.equal(first.headers["x-tenant"], "example");
  assert.deepEqual(first.resource.attributes, [
    { key: "service.name", value: { stringValue: "comments" } },
    { key: "service.version", value: { stringValue: "1.0" } },
    { key: "cloud.region", value: { stringValue: "east" } },
  ]);
  const log = first.scopeLogs[0].logRecords[0];
  assert.equal(log.eventName, "comment.posted");
  assert.match(log.timeUnixNano, /^\d{19}$/);
  assert.match(log.observedTimeUnixNano, /^\d{19}$/);
  const attrs = fields(log.attributes);
  const body = fields(attrs["mtel.body"].kvlistValue.values);
  const origin = fields(attrs["mtel.source"].kvlistValue.values);
  const context = fields(attrs["mtel.context"].kvlistValue.values);
  assert.deepEqual(Object.keys(attrs).sort(), [
    "code.file.path",
    "code.line.number",
    "mtel.body",
    "mtel.context",
    "mtel.source",
  ]);
  assert.deepEqual(body.service, { stringValue: "details" });
  assert.deepEqual(Object.keys(origin).sort(), ["component", "region"]);
  assert.deepEqual(origin.region, { stringValue: "west" });
  assert.deepEqual(context.service, { stringValue: "upstream" });
  assert.deepEqual(origin.component, { stringValue: "otlp.test" });
  assert.equal(Object.hasOwn(body, "optional"), false);
  assert.deepEqual(body.missing.arrayValue.values, [{}, {}]);
  assert.deepEqual(context.user_id, { stringValue: "U7" });
  assert.deepEqual(body.mentions, { intValue: 2 });
  assert.deepEqual(body.ids.arrayValue.values, [{ stringValue: "U2" }, { stringValue: "U5" }]);
  assert.deepEqual(body.body.kvlistValue.values, [{ key: "complete", value: { boolValue: true } }]);
  assert.equal(attrs["code.file.path"].stringValue, "otlp.test.mjs");
  assert.ok(Number(attrs["code.line.number"].intValue) > 0);
  const local = {
    service: "app",
    instance_id: "A",
    env: "prod",
    zone: "zone-1",
    host: "worker",
    process_id: 531,
    runtime: { workers: 3, ready: true },
    "process.pid": "0",
    cluster: "cluster-a",
    namespace: "test",
    pod: "pod-1",
    container: "app-node",
    "service.namespace": "business",
    location: "C:\\src\\app.ts:42",
    "error.type": "domain",
  };
  mtel.init({ source: local, otlp: { endpoint: base } });
  mtel.event("request.done");
  await mtel.flush();
  const scoped = requests.at(-1);
  const attrs2 = fields(scoped.scopeLogs[0].logRecords[0].attributes);
  assert.deepEqual(fields(scoped.resource.attributes), {
    "service.name": { stringValue: "app" },
    "service.instance.id": { stringValue: "A" },
    "deployment.environment.name": { stringValue: "production" },
    "cloud.availability_zone": { stringValue: "zone-1" },
    "host.name": { stringValue: "worker" },
    "process.pid": { intValue: 531 },
    "k8s.cluster.name": { stringValue: "cluster-a" },
    "k8s.namespace.name": { stringValue: "test" },
    "k8s.pod.name": { stringValue: "pod-1" },
    "k8s.container.name": { stringValue: "app-node" },
    "service.namespace": { stringValue: "business" },
  });
  const localFields = fields(attrs2["mtel.source"].kvlistValue.values);
  assert.deepEqual(Object.keys(localFields).sort(), [
    "component",
    "error.type",
    "process.pid",
    "runtime",
  ]);
  assert.equal(localFields["process.pid"].stringValue, "0");
  assert.deepEqual(fields(localFields.runtime.kvlistValue.values), {
    workers: { intValue: 3 },
    ready: { boolValue: true },
  });
  assert.equal(localFields["error.type"].stringValue, "domain");
  assert.equal(attrs2["error.type"], undefined);
  assert.equal(attrs2["code.file.path"].stringValue, "C:\\src\\app.ts");
  assert.equal(attrs2["code.line.number"].intValue, 42);
  mtel.init({
    source: {
      service: "alias",
      "service.name": "configured",
      env: "prod",
      "deployment.environment.name": "prod",
      process_id: "0",
    },
    otlp: { endpoint: base },
  });
  mtel.event("request.done");
  await mtel.flush();
  assert.deepEqual(fields(requests.at(-1).resource.attributes), {
    "service.name": { stringValue: "configured" },
    "deployment.environment.name": { stringValue: "prod" },
  });
  for (const location of [
    "app.ts",
    "app.ts:0",
    "app.ts:4:5",
    ":12",
    "app.ts:-1",
    "app.ts:9007199254740992",
  ]) {
    mtel.init({ source: { location, process_id: "bad" }, otlp: { endpoint: base } });
    mtel.event("request.done");
    await mtel.flush();
    const item = requests.at(-1);
    const invalid = fields(item.scopeLogs[0].logRecords[0].attributes);
    assert.equal(invalid["code.file.path"], undefined);
    assert.equal(invalid["code.line.number"], undefined);
    assert.equal(fields(invalid["mtel.source"].kvlistValue.values).location.stringValue, location);
    assert.equal(fields(item.resource.attributes)["process.pid"], undefined);
  }
  mtel.init({ source: {}, captureLocation: false, otlp: { endpoint: base } });
  mtel.event("service.started");
  await mtel.flush();
  assert.deepEqual(
    requests.at(-1).scopeLogs[0].logRecords[0].attributes,
    ["mtel.body", "mtel.source", "mtel.context"].map((key) => ({
      key,
      value: { kvlistValue: { values: [] } },
    })),
  );
  for (const path of ["/error", "/partial", "/redirect"]) {
    mtel.init({ source, otlp: { endpoint: base + path } });
    mtel.event("comment.posted");
    await assert.rejects(mtel.flush());
    assert.equal(requests.at(-1).path, path);
  }
});

test("shutdown drains records queued during a flush and reports final rejections", async (t) => {
  const first = Promise.withResolvers();
  const release = Promise.withResolvers();
  const received = [];
  const server = createServer(async (req, res) => {
    let data = "";
    for await (const chunk of req) data += chunk;
    const { logRecords } = JSON.parse(data).resourceLogs[0].scopeLogs[0];
    received.push(...logRecords.map((record) => record.eventName));
    if (received.length === 1) {
      first.resolve();
      await release.promise;
    }
    if (req.url === "/partial")
      return res.end(JSON.stringify({ partialSuccess: { rejectedLogRecords: "1" } }));
    res.end("{}");
  });
  server.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  const endpoint = "http://127.0.0.1:" + server.address().port;
  const app = mtel.createEmitter({ source: {}, otlp: { endpoint } });
  app.event("comment.posted");
  const flushing = app.flush();
  await first.promise;
  app.event("comment.indexed");
  const closing = app.shutdown();
  app.event("comment.deleted");
  release.resolve();
  await Promise.all([flushing, closing, app.shutdown()]);
  assert.deepEqual(received, ["comment.posted", "comment.indexed"]);

  mtel.init({ source: {}, otlp: { endpoint: endpoint + "/partial" } });
  mtel.event("comment.flagged");
  await assert.rejects(mtel.shutdown(), /OTLP rejected 1 records/);
  assert.equal(received.at(-1), "comment.flagged");
});

test("API requests and audit records share scoped IDs but use independent exporters", async (t) => {
  const received = [];
  async function receiver(service) {
    const server = createServer(async (req, res) => {
      let text = "";
      for await (const chunk of req) text += chunk;
      const { resource, scopeLogs } = JSON.parse(text).resourceLogs[0];
      const name = resource.attributes.find((item) => item.key === "service.name").value
        .stringValue;
      for (const record of scopeLogs[0].logRecords) {
        const attrs = fields(record.attributes);
        const body = fields(attrs["mtel.body"].kvlistValue.values);
        const context = fields(attrs["mtel.context"].kvlistValue.values);
        const origin = fields(attrs["mtel.source"].kvlistValue.values);
        received.push({
          service,
          name,
          route: req.url,
          event: record.eventName,
          attrs,
          body,
          context,
          origin,
        });
      }
      res.end("{}");
    });
    server.listen(0, "127.0.0.1");
    t.after(() => server.close());
    await once(server, "listening");
    return { source: { service }, otlp: { endpoint: "http://127.0.0.1:" + server.address().port } };
  }
  mtel.init(await receiver("api"));
  const audit = mtel.createEmitter(await receiver("audit"));
  await Promise.all(
    ["U1", "U2"].map((user_id) =>
      mtel.scope({ user_id }).run(async () => {
        mtel.event("request.accepted", { method: "POST" });
        await new Promise((resolve) => setImmediate(resolve));
        audit.event("permission.changed", { role: "editor" });
      }),
    ),
  );
  await Promise.all([mtel.flush(), audit.flush()]);
  assert.equal(received.length, 4);
  for (const service of ["api", "audit"]) {
    const events = received.filter((entry) => entry.service === service);
    assert.deepEqual(events.map((entry) => entry.context.user_id.stringValue).sort(), ["U1", "U2"]);
    for (const entry of events) {
      assert.equal(entry.name, service);
      assert.equal(entry.origin.service, undefined);
      assert.equal(entry.route, "/v1/logs");
      assert.equal(entry.event, service === "api" ? "request.accepted" : "permission.changed");
      assert.equal(entry.attrs["code.file.path"].stringValue, "otlp.test.mjs");
      assert.equal(Object.hasOwn(entry.body, "role"), service === "audit");
      assert.equal(Object.hasOwn(entry.body, "method"), service === "api");
    }
  }
});
