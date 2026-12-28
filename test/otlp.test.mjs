import { resourceFromAttributes } from "@opentelemetry/resources";
import { collectorSink } from "./collector.mjs";
import { OTLPLogExporter } from "@opentelemetry/exporter-logs-otlp-proto";
import { BatchLogRecordProcessor, LoggerProvider } from "@opentelemetry/sdk-logs";
import { OpenTelemetrySink } from "@monotelemetry/node/opentelemetry";
import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { test } from "node:test";
import * as mtel from "@monotelemetry/node";

function groupFields(attrs, group) {
  assert.equal(Object.hasOwn(attrs, group), false);
  const prefix = group + ".";
  return Object.fromEntries(
    Object.entries(attrs)
      .filter(([key]) => key.startsWith(prefix))
      .map(([key, value]) => [key.slice(prefix.length), value]),
  );
}

function fields(items) {
  return Object.fromEntries(items.map(({ key, value }) => [key, value]));
}

test("An application-owned OTel processor preserves field types and batches", async (t) => {
  const requests = [];
  const server = createServer(async (req, res) => {
    let text = "";
    for await (const chunk of req) text += chunk;
    requests.push({ headers: req.headers, path: req.url, ...JSON.parse(text).resourceLogs[0] });
    res.end("{}");
  });
  server.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  const base = "http://127.0.0.1:" + server.address().port;
  const source = {
    service: "comments",
    service_version: "1.0",
    cloud_region: "west",
    "cloud.region": "east",
  };
  const output = collectorSink(t, base, { headers: { "x-tenant": "example" }, batchSize: 2 });
  const app = mtel.createEmitter({ source, sink: output.sink });
  const ids = ["U2", "U5"];
  mtel.scope({ user_id: "U7", comment_id: "C9", service: "upstream" }).run(() => {
    app.event("comment.posted", {
      service: "details",
      mentions: 2,
      ids,
      user_id: undefined,
      optional: undefined,
      missing: [null, undefined],
      body: { complete: true, optional: undefined },
    });
    ids.push("later");
    app.event("mention.queued", { recipient_id: "U2" });
    app.event("mention.queued", { recipient_id: "U5" });
  });
  await app.shutdown();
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
  assert.deepEqual(log.body, { stringValue: "comment.posted" });
  assert.match(log.timeUnixNano, /^\d{19}$/);
  assert.match(log.observedTimeUnixNano, /^\d{19}$/);
  const attrs = fields(log.attributes);
  const body = groupFields(attrs, "body");
  const origin = groupFields(attrs, "source");
  const context = groupFields(attrs, "context");
  assert.deepEqual(Object.keys(attrs).sort(), [
    "body.body",
    "body.ids",
    "body.mentions",
    "body.missing",
    "body.service",
    "code.file.path",
    "code.line.number",
    "context.comment_id",
    "context.service",
    "context.user_id",
    "source.cloud_region",
    "source.component",
  ]);
  assert.deepEqual(body.service, { stringValue: "details" });
  assert.deepEqual(Object.keys(origin).sort(), ["cloud_region", "component"]);
  assert.deepEqual(origin.cloud_region, { stringValue: "west" });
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
  const custom = {
    env: "prod",
    deployment_environment: "development",
    location: "rack:12",
    version: "protocol-v1",
    instance_id: "i1",
    region: "north",
    zone: "private",
    cluster: "orders",
    namespace: "billing",
    pod: "group-a",
    container: "invoices",
  };
  const local = {
    ...custom,
    service: "app",
    service_instance_id: "A",
    environment: "prod",
    cloud_availability_zone: "zone-1",
    host: "worker",
    process_id: 531,
    runtime: { workers: 3, ready: true },
    "process.pid": "0",
    k8s_cluster: "cluster-a",
    k8s_namespace: "test",
    k8s_pod: "pod-1",
    k8s_container: "app-node",
    "service.namespace": "business",
    code_location: "C:\\src\\app.ts:42",
    "error.type": "domain",
  };
  const worker = mtel.createEmitter({ source: local, sink: output.sink });
  worker.event("request.done");
  await worker.flush();
  const scoped = requests.at(-1);
  const attrs2 = fields(scoped.scopeLogs[0].logRecords[0].attributes);
  assert.deepEqual(fields(scoped.resource.attributes), {
    "service.name": { stringValue: "app" },
    "service.instance.id": { stringValue: "A" },
    "deployment.environment.name": { stringValue: "prod" },
    "cloud.availability_zone": { stringValue: "zone-1" },
    "host.name": { stringValue: "worker" },
    "process.pid": { intValue: 531 },
    "k8s.cluster.name": { stringValue: "cluster-a" },
    "k8s.namespace.name": { stringValue: "test" },
    "k8s.pod.name": { stringValue: "pod-1" },
    "k8s.container.name": { stringValue: "app-node" },
    "service.namespace": { stringValue: "business" },
  });
  const localFields = groupFields(attrs2, "source");
  for (const [key, value] of Object.entries(custom)) {
    assert.equal(localFields[key].stringValue, value);
  }
  assert.deepEqual(
    Object.keys(localFields).sort(),
    [...Object.keys(custom), "component", "error.type", "process.pid", "runtime"].sort(),
  );
  assert.equal(localFields["process.pid"].stringValue, "0");
  assert.deepEqual(fields(localFields.runtime.kvlistValue.values), {
    workers: { intValue: 3 },
    ready: { boolValue: true },
  });
  assert.equal(localFields["error.type"].stringValue, "domain");
  assert.equal(attrs2["error.type"], undefined);
  assert.equal(attrs2["code.file.path"].stringValue, "C:\\src\\app.ts");
  assert.equal(attrs2["code.line.number"].intValue, 42);
  mtel
    .createEmitter({
      source: {
        ...custom,
        service: "alias",
        "service.name": "configured",
        environment: "prod",
        "deployment.environment.name": "prod",
        process_id: "0",
      },
      sink: output.sink,
    })
    .event("request.done");
  await output.flush();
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
    mtel
      .createEmitter({ source: { code_location: location, process_id: "bad" }, sink: output.sink })
      .event("request.done");
    await output.flush();
    const item = requests.at(-1);
    const invalid = fields(item.scopeLogs[0].logRecords[0].attributes);
    assert.equal(invalid["code.file.path"], undefined);
    assert.equal(invalid["code.line.number"], undefined);
    assert.equal(groupFields(invalid, "source").code_location.stringValue, location);
    assert.equal(fields(item.resource.attributes)["process.pid"], undefined);
  }
});

test("the application owns OTLP transport, partial success and provider shutdown", async (t) => {
  const received = [];
  const server = createServer(async (req, res) => {
    assert.equal(req.headers["content-type"], "application/x-protobuf");
    assert.equal(req.url, "/custom");
    const parts = [];
    for await (const chunk of req) parts.push(chunk);
    received.push(Buffer.concat(parts));
    res.writeHead(200, { "content-type": "application/x-protobuf" });
    res.end(Buffer.from([10, 2, 8, 1]));
  });
  server.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  const exporter = new OTLPLogExporter({
    url: "http://127.0.0.1:" + server.address().port + "/custom",
  });
  const processor = new BatchLogRecordProcessor({ exporter, scheduledDelayMillis: 60000 });
  const provider = new LoggerProvider({
    resource: resourceFromAttributes({ "service.name": "comments" }),
    processors: [processor],
  });
  const app = mtel.createEmitter({ source: { service: "comments" }, sink: new OpenTelemetrySink(provider) });
  app.event("comment.posted");
  await app.shutdown();
  assert.equal(received.length, 0);
  provider.getLogger("app").emit({ eventName: "after.close" });
  await provider.shutdown();
  assert.equal(received.length, 1);
  assert.ok(received[0].includes("comment.posted"));
  assert.ok(received[0].includes("after.close"));
  assert.ok(received[0].includes("source.service"));
});

test("API requests and audit records share scoped IDs but use independent exporters", async (t) => {
  const received = [];
  async function receiver(service) {
    const server = createServer(async (req, res) => {
      let text = "";
      for await (const chunk of req) text += chunk;
      const { resource, scopeLogs } = JSON.parse(text).resourceLogs[0];
      const name = resource.attributes.find((item) => item.key === "service.name").value.stringValue;
      for (const record of scopeLogs[0].logRecords) {
        const attrs = fields(record.attributes);
        const body = groupFields(attrs, "body");
        const context = groupFields(attrs, "context");
        const origin = groupFields(attrs, "source");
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
    return collectorSink(t, "http://127.0.0.1:" + server.address().port);
  }
  const requests = await receiver("api");
  const changes = await receiver("audit");
  mtel.init({ source: { service: "api" }, sink: requests.sink });
  const audit = mtel.createEmitter({ source: { service: "audit" }, sink: changes.sink });
  await Promise.all(
    ["U1", "U2"].map((user_id) =>
      mtel.scope({ user_id }).run(async () => {
        mtel.event("request.accepted", { method: "POST" });
        await new Promise((resolve) => setImmediate(resolve));
        audit.event("permission.changed", { role: "editor" });
      }),
    ),
  );
  await Promise.all([requests.flush(), changes.flush()]);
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
