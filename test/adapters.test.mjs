import assert from "node:assert/strict";
import { channel } from "node:diagnostics_channel";
import { once } from "node:events";
import { createServer } from "node:http";
import { test } from "node:test";
import {
  context,
  trace,
  createTraceState,
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
} from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { resourceFromAttributes } from "@opentelemetry/resources";
import { TracerProvider } from "@opentelemetry/sdk-trace";
import pino from "pino";
import winston from "winston";
import * as mtel from "monotelemetry";

async function collector(t) {
  const groups = [];
  const logs = [];
  const receiver = createServer(async (req, res) => {
    let data = "";
    for await (const chunk of req) data += chunk;
    for (const group of JSON.parse(data).resourceLogs) {
      groups.push(group);
      for (const scope of group.scopeLogs) logs.push(...scope.logRecords);
    }
    res.end("{}");
  });
  receiver.listen(0, "127.0.0.1");
  t.after(() => receiver.close());
  await once(receiver, "listening");
  return { logs, groups, endpoint: "http://127.0.0.1:" + receiver.address().port };
}

function attributes(record) {
  return Object.fromEntries(record.attributes.map(({ key, value }) => [key, value]));
}

test("Pino, Winston and recorded span events share the OTLP exporter without feeding back into it", async (t) => {
  const { logs, endpoint } = await collector(t);
  const records = [];
  mtel.init({
    source: { service: "comments" },
    otlp: { endpoint },
    sink(record) {
      records.push(record);
      if (records.length <= 2) {
        logger.info("writing to sink");
        mtel.event("sink.writing");
      }
    },
  });
  const logger = pino(
    {
      base: null,
      timestamp: () => ',"time":1700000000123',
    },
    mtel.logStream(),
  );
  const audit = mtel.createEmitter({ source: { service: "audit" }, otlp: { endpoint } });
  const win = winston.createLogger({
    format: winston.format.combine(
      winston.format.timestamp({ format: () => "2025-06-05T04:03:02.001Z" }),
      winston.format.json(),
    ),
    transports: [new winston.transports.Stream({ stream: audit.logStream() })],
  });
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  const provider = new TracerProvider({ spanProcessors: [mtel.spanProcessor()] });
  const tracer = provider.getTracer("moderation");
  const outgoing = channel("http.client.request.start");
  let requests = 0;
  function onRequest() {
    if (++requests > 2) return;
    logger.info("sending to collector");
    const request = tracer.startSpan("export");
    request.addEvent("collector.request");
    request.end();
  }
  outgoing.subscribe(onRequest);
  t.after(async () => {
    outgoing.unsubscribe(onRequest);
    await provider.shutdown();
    context.disable();
    win.close();
  });

  const span = mtel.scope({ comment_id: "C9" }).run(() =>
    tracer.startActiveSpan("post", { startTime: [1700000000, 123] }, (span) => {
      logger.info({ event: "comment.posted", characters: 128, message: "field" }, "published C9");
      win.warn("pending review", { eventName: "review.queued", reasons: ["link"] });
      span.addEvent("review.started", { mentions: 2 }, [1700000000, 123456789]);
      return span;
    }),
  );
  const child = mtel.scope({ comment_id: "C10" }).run(() =>
    tracer.startActiveSpan(
      "other",
      {
        kind: SpanKind.CLIENT,
        startTime: [1700000000, 200000000],
        attributes: { method: "submit" },
        links: [{ context: span.spanContext(), attributes: { reason: "followup" } }],
      },
      trace.setSpan(ROOT_CONTEXT, span),
      (other) => {
        span.end([1700000001, 1000]);
        other.setStatus({ code: SpanStatusCode.ERROR, message: "timeout" });
        other.end([1700000002, 987654321]);
        return other;
      },
    ),
  );
  logger.warn("missing C11");
  await provider.forceFlush();
  await audit.flush();
  assert.equal(requests, 2);
  assert.deepEqual(
    records.map((record) => record.name),
    [
      "span.started",
      "comment.posted",
      "span.started",
      "review.started",
      "span.ended",
      "span.ended",
      "log",
    ],
  );
  assert.equal(records[3].time, "2023-11-14T22:13:20.123456789Z");
  assert.equal(logs.length, 8);
  const events = Object.fromEntries(logs.map((log) => [log.eventName, log]));
  const { traceId, spanId, traceFlags } = span.spanContext();
  function fields(name, group) {
    const values = events[name].attributes.find((item) => item.key === "mtel." + group).value
      .kvlistValue.values;
    return Object.fromEntries(values.map((item) => [item.key, Object.values(item.value)[0]]));
  }
  for (const name of ["comment.posted", "review.queued", "review.started"]) {
    assert.equal(events[name].traceId, traceId);
    assert.equal(events[name].spanId, spanId);
    assert.equal(events[name].flags, traceFlags);
    assert.deepEqual(fields(name, "context"), {
      comment_id: "C9",
      traceId,
      spanId,
    });
  }
  const boundaries = logs.filter((log) => log.eventName.startsWith("span."));
  assert.deepEqual(
    boundaries.map((record) => record.timeUnixNano),
    ["1700000000000000123", "1700000000200000000", "1700000001000001000", "1700000002987654321"],
  );
  const id = child.spanContext().spanId;
  assert.deepEqual(
    boundaries.map((log) => log.spanId),
    [spanId, id, spanId, id],
  );
  assert.equal(
    boundaries.every((log) => log.traceId === traceId),
    true,
  );
  assert.deepEqual(fields("span.ended", "context"), {
    comment_id: "C10",
    traceId,
    spanId: id,
  });
  assert.deepEqual(records[0].body, { spanName: "post", kind: "internal", traceFlags });
  assert.deepEqual(records[4].body, {
    spanName: "post",
    kind: "internal",
    traceFlags,
    status: "unset",
    attributes: {},
    links: [],
  });
  assert.deepEqual(records[5].body, {
    spanName: "other",
    kind: "client",
    traceFlags,
    parentSpanId: spanId,
    status: "error",
    statusMessage: "timeout",
    attributes: { method: "submit" },
    links: [{ traceId, spanId, traceFlags, attributes: { reason: "followup" } }],
  });
  assert.deepEqual(fields("comment.posted", "source"), { service: "comments", component: "pino" });
  assert.deepEqual(fields("comment.posted", "body"), {
    event: "comment.posted",
    msg: "published C9",
    message: "field",
    level: 30,
    characters: 128,
  });
  assert.equal(events["comment.posted"].timeUnixNano, "1700000000123000000");
  assert.deepEqual(events["comment.posted"].body, { stringValue: "published C9" });
  assert.equal(events["comment.posted"].severityNumber, 9);
  assert.equal(events["comment.posted"].severityText, "info");
  assert.deepEqual(fields("review.queued", "source"), { service: "audit", component: "winston" });
  assert.deepEqual(fields("review.queued", "body"), {
    eventName: "review.queued",
    message: "pending review",
    level: "warn",
    reasons: { values: [{ stringValue: "link" }] },
  });
  assert.equal(events["review.queued"].timeUnixNano, "1749096182001000000");
  assert.deepEqual(events["review.queued"].body, { stringValue: "pending review" });
  assert.equal(events["review.queued"].severityNumber, 13);
  assert.equal(events["review.queued"].severityText, "warn");
  assert.deepEqual(fields("review.started", "source"), {
    service: "comments",
    component: "moderation",
  });
  assert.deepEqual(fields("review.started", "body"), { mentions: 2 });
  assert.equal(events["review.started"].timeUnixNano, "1700000000123456789");
  assert.equal(events["log"].traceId, undefined);
  assert.deepEqual(fields("log", "context"), {});
  assert.deepEqual(fields("log", "body"), { level: 40, msg: "missing C11" });
});

test("logs share native severity and message fields across capture and direct emission", async (t) => {
  const { logs, endpoint } = await collector(t);
  const records = [];
  const sdk = mtel.createEmitter({
    source: { service: "comments", component: "pino" },
    sink: (event) => records.push(event),
    otlp: { endpoint },
  });
  const logger = pino({ level: "trace", base: null, customLevels: { audit: 55 } }, sdk.logStream());
  const win = winston.createLogger({
    levels: { ...winston.config.npm.levels, audit: 7 },
    level: "audit",
    transports: [new winston.transports.Stream({ stream: sdk.logStream() })],
  });
  const syslog = winston.createLogger({
    levels: winston.config.syslog.levels,
    level: "debug",
    transports: [new winston.transports.Stream({ stream: sdk.logStream() })],
  });
  const cli = winston.createLogger({
    levels: winston.config.cli.levels,
    level: "silly",
    transports: [new winston.transports.Stream({ stream: sdk.logStream() })],
  });
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  const provider = new TracerProvider({ spanProcessors: [sdk.spanProcessor()] });
  t.after(async () => {
    await provider.shutdown();
    context.disable();
    win.close();
    syslog.close();
    cli.close();
  });
  const pinoLevels = [
    ["trace", 10, 1],
    ["debug", 20, 5],
    ["info", 30, 9],
    ["warn", 40, 13],
    ["error", 50, 17],
    ["fatal", 60, 21],
    ["audit", 55, 19],
  ];
  const winstonLevels = [
    ["error", 17],
    ["warn", 13],
    ["info", 9],
    ["http", 7],
    ["verbose", 6],
    ["debug", 5],
    ["silly", 1],
    ["audit", undefined],
    ["emerg", 23, syslog],
    ["alert", 22, syslog],
    ["crit", 21, syslog],
    ["warning", 13, syslog],
    ["notice", 10, syslog],
    ["help", 11, cli],
    ["data", 10, cli],
    ["prompt", 4, cli],
    ["input", 2, cli],
  ];
  const ids = { traceId: "domain", spanId: "custom", trace_id: "tenant", span_id: "order" };
  const fields = { level: "error", msg: "pino field", message: "winston field" };
  const span = mtel.scope(ids).run(() =>
    provider.getTracer("pino").startActiveSpan("log", { attributes: fields }, (active) => {
      for (const [level] of pinoLevels) logger[level]("pino " + level);
      for (const [level, , logger = win] of winstonLevels) {
        logger.log(level, "winston " + level, { msg: "metadata" });
      }
      sdk.event("log", fields);
      sdk.event("log", { level: 40, msg: "pino warn" });
      sdk.event("log.record", fields);
      sdk.event("log", { level: "error" });
      active.addEvent("log", fields);
      active.end();
      return active.spanContext();
    }),
  );
  await provider.forceFlush();
  assert.equal(logs.length, pinoLevels.length + winstonLevels.length + 7);
  assert.equal(records.length, logs.length);
  for (const [i, log] of logs.entries()) {
    assert.deepEqual(Object.keys(records[i]).sort(), ["body", "context", "name", "source", "time"]);
    assert.deepEqual(records[i].context, ids);
    assert.equal(log.traceId, span.traceId);
    assert.equal(log.spanId, span.spanId);
    const values = log.attributes.find((attr) => attr.key === "mtel.context").value.kvlistValue
      .values;
    assert.deepEqual(
      Object.fromEntries(values.map(({ key, value }) => [key, value.stringValue])),
      ids,
    );
  }
  const byMessage = (msg) => logs.find((entry) => entry.body?.stringValue === msg);
  let index = 1;
  for (const [level, raw, expected] of pinoLevels) {
    const log = byMessage("pino " + level);
    assert.deepEqual(records[index++].body, { level: raw, msg: "pino " + level });
    assert.equal(log.severityNumber, expected);
    assert.equal(log.severityText, level === "audit" ? undefined : level);
    assert.deepEqual(log.body, { stringValue: "pino " + level });
  }
  for (const [level, expected] of winstonLevels) {
    const log = byMessage("winston " + level);
    assert.deepEqual(records[index++].body, {
      level,
      message: "winston " + level,
      msg: "metadata",
    });
    assert.equal(log.severityNumber, expected);
    assert.equal(log.severityText, level);
    assert.deepEqual(log.body, { stringValue: "winston " + level });
  }
  for (const [msg, severity, label] of [
    ["winston field", 17, "error"],
    ["pino warn", 13, "warn"],
  ]) {
    const matches = logs.filter((log) => log.body?.stringValue === msg);
    assert.equal(matches.length, 2);
    for (const log of matches) {
      assert.equal(log.severityNumber, severity);
      assert.equal(log.severityText, label);
    }
  }
  const plain = logs.filter((log) => log.body === undefined);
  assert.deepEqual(plain.map((log) => log.eventName).sort(), ["log", "log.record", "span.ended", "span.started"]);
  for (const log of plain) {
    assert.equal(log.severityNumber, undefined);
    assert.equal(log.severityText, undefined);
    assert.equal(log.body, undefined);
  }
});

test("Pino and Winston keep exception details without inferring failures from log severity", async (t) => {
  const { logs, groups, endpoint } = await collector(t);
  const records = [];
  const sdk = mtel.createEmitter({
    source: { service: "posts" },
    otlp: { endpoint },
    sink: (event) => records.push(event),
  });
  const logger = pino({ name: "api", base: {} }, sdk.logStream());
  const win = winston.createLogger({
    format: winston.format.combine(winston.format.label({ label: "audit" }), winston.format.json()),
    transports: [new winston.transports.Stream({ stream: sdk.logStream() })],
  });
  t.after(() => win.close());
  const failures = [new TypeError("input"), new RangeError("price"), new SyntaxError("json")];
  logger.warn({ err: failures[0], other: 7 }, "retry");
  win.error(failures[1]);
  win.warn("caught", { error: failures[2], "error.type": "invalid_json" });
  win.error("failure without details");
  logger.error("no exception");
  const custom = {
    level: "error",
    "error.type": "custom",
    "exception.type": "custom",
    traceId: "a".repeat(32),
    spanId: "b".repeat(16),
    trace_id: "c".repeat(32),
    span_id: "d".repeat(16),
  };
  sdk.event("exception", custom);
  await sdk.flush();
  assert.equal(logs.length, 6);
  assert.deepEqual(
    groups[0].scopeLogs.map((s) => s.scope.name),
    ["api", "audit", "monotelemetry"],
  );
  for (const failure of failures) {
    const attrs = attributes(logs.find((log) =>
      attributes(log)["exception.message"]?.stringValue === failure.message
    ));
    assert.equal(attrs["exception.type"].stringValue, failure.name);
    assert.equal(attrs["exception.message"].stringValue, failure.message);
    assert.equal(attrs["exception.stacktrace"].stringValue, failure.stack);
    assert.equal(attrs["error.type"], undefined);
    assert.equal(attrs.other, undefined);
  }
  assert.equal(records[0].body.err.type, "TypeError");
  assert.equal(records[1].body.message, "price");
  assert.equal(records[1].body.stack, failures[1].stack);
  assert.equal(records[2].body.error.name, "SyntaxError");
  assert.equal(records[2].body["error.type"], "invalid_json");
  assert.equal(logs.find((log) => attributes(log)["exception.type"]?.stringValue === "RangeError").body.stringValue, "price");
  const plain = logs.filter((log) => !attributes(log)["exception.message"]);
  assert.equal(plain.length, 3);
  for (const log of plain) {
    const attrs = attributes(log);
    assert.equal(attrs["error.type"], undefined);
    assert.equal(attrs["exception.type"], undefined);
    assert.equal(log.traceId, undefined);
    assert.equal(log.spanId, undefined);
  }
  assert.deepEqual(records.at(-1).body, custom);
  assert.equal(logs.at(-1).body, undefined);
  assert.equal(logs.at(-1).severityNumber, undefined);
});

test("recorded spans preserve OTLP resource, scope, links, original attributes and dropped counts", async (t) => {
  const { logs, groups, endpoint } = await collector(t);
  const records = [];
  const sdk = mtel.createEmitter({
    source: {
      service: "orders",
      "service.name": "configured",
      "process.pid": "42",
      host: "fallback",
    },
    otlp: { endpoint },
    sink: (e) => records.push(e),
  });
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  const resource = resourceFromAttributes(
    { "service.name": "detected", "process.pid": 51, "host.name": "db" },
    { schemaUrl: "https://example.org/resource" },
  );
  const provider = new TracerProvider({
    resource,
    spanProcessors: [sdk.spanProcessor()],
    spanLimits: {
      attributeCountLimit: 6,
      eventCountLimit: 2,
      attributePerEventCountLimit: 4,
      linkCountLimit: 1,
      attributePerLinkCountLimit: 1,
    },
  });
  t.after(async () => {
    await provider.shutdown();
    context.disable();
  });
  const tracer = provider.getTracer("store", "1.2.3", { schemaUrl: "https://example.org/scope" });
  const parent = {
    traceId: "a".repeat(32),
    spanId: "b".repeat(16),
    traceFlags: 1,
    traceState: createTraceState("tenant=red"),
    isRemote: true,
  };
  const error = new TypeError("invalid");
  const span = await mtel.scope({ traceId: "domain", span_id: "custom" }).run(() =>
    tracer.startActiveSpan(
      "select",
      {
        attributes: {
          "db.operation.name": "SELECT",
          "code.file.path": "C:\\src\\db.ts",
          "code.line.number": 12,
          "error.type": "denied",
          "mtel.source": "inside",
          success: false,
          discarded: 1,
        },
        links: [{ context: parent }, { context: parent, attributes: { role: "origin", extra: 2 } }],
      },
      trace.setSpanContext(ROOT_CONTEXT, parent),
      async (current) => {
        await new Promise((resolve) => setImmediate(resolve));
        current.addEvent("discarded");
        current.recordException(error);
        current.addEvent("response", {
          "http.response.status_code": 403,
          "error.type": "unauthorized",
          "mtel.body": "inside",
          ids: [1, 2],
          extra: 3,
        });
        current.setStatus({ code: SpanStatusCode.ERROR, message: "failed" });
        current.end();
        return current.spanContext();
      },
    ),
  );
  await provider.forceFlush();
  assert.equal(groups.length, 1);
  assert.equal(groups[0].schemaUrl, "https://example.org/resource");
  assert.deepEqual(attributes(groups[0].resource), {
    "service.name": { stringValue: "detected" },
    "host.name": { stringValue: "db" },
    "process.pid": { intValue: 51 },
  });
  const scope = groups[0].scopeLogs[0];
  assert.equal(scope.schemaUrl, "https://example.org/scope");
  assert.deepEqual(scope.scope, { name: "store", version: "1.2.3" });
  assert.deepEqual(
    logs.map((x) => x.eventName),
    ["span.started", "exception", "response", "span.ended"],
  );
  for (const [i, log] of logs.entries()) {
    assert.equal(log.traceId, span.traceId);
    assert.equal(log.spanId, span.spanId);
    assert.equal(log.flags, span.traceFlags);
    assert.match(log.observedTimeUnixNano, /^\d{19}$/);
    assert.deepEqual(records[i].context, {
      traceId: "domain",
      spanId: span.spanId,
      span_id: "custom",
    });
  }
  const ex = attributes(logs[1]);
  assert.equal(ex["exception.type"].stringValue, error.name);
  assert.equal(ex["exception.stacktrace"].stringValue, error.stack);
  assert.equal(ex["error.type"], undefined);
  const event = attributes(logs[2]);
  assert.equal(event["http.response.status_code"].intValue, 403);
  assert.equal(event["error.type"].stringValue, "unauthorized");
  assert.deepEqual(event.ids.arrayValue.values, [{ intValue: 1 }, { intValue: 2 }]);
  assert(event["mtel.body"].kvlistValue);
  assert.equal(records[2].body["mtel.body"], "inside");
  assert.equal(logs[2].droppedAttributesCount, 1);
  const last = attributes(logs[3]);
  assert.equal(last["db.operation.name"].stringValue, "SELECT");
  assert.equal(last["error.type"].stringValue, "denied");
  assert.equal(last["code.line.number"].intValue, 12);
  assert.equal(last.success.boolValue, false);
  assert(last["mtel.source"].kvlistValue);
  assert.equal(records[3].source.location, "C:\\src\\db.ts:12");
  const body = records[3].body;
  assert.equal(body.attributes["mtel.source"], "inside");
  assert.equal(body.traceState, "tenant=red");
  assert.equal(body.parentSpanId, parent.spanId);
  assert.equal(body.links[0].traceFlags, 1);
  assert.equal(body.links[0].traceState, "tenant=red");
  assert.equal(body.links[0].droppedAttributesCount, 1);
  for (const key of ["droppedAttributesCount", "droppedEventsCount", "droppedLinksCount"])
    assert.equal(body[key], 1);
});

test("a logger keeps the emitting service when it enters another provider's span", async (t) => {
  const { groups, logs, endpoint } = await collector(t);
  const sdk = mtel.createEmitter({
    source: { service: "comments", version: "2" },
    otlp: { endpoint },
  });
  const logger = pino({ base: null }, sdk.logStream());
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  const provider = new TracerProvider({
    resource: resourceFromAttributes({ "service.name": "worker", "service.version": "1" }),
  });
  t.after(async () => {
    await provider.shutdown();
    context.disable();
  });
  logger.info("ready");
  const ids = provider.getTracer("jobs").startActiveSpan("publish", (span) => {
    logger.info("posting");
    sdk.event("comment.posted");
    span.end();
    return span.spanContext();
  });
  await sdk.flush();
  assert.equal(logs.length, 3);
  assert.equal(logs[0].traceId, undefined);
  for (const log of logs.slice(1)) {
    assert.equal(log.traceId, ids.traceId);
    assert.equal(log.spanId, ids.spanId);
  }
  for (const group of groups) {
    assert.deepEqual(attributes(group.resource), {
      "service.name": { stringValue: "comments" },
      "service.version": { stringValue: "2" },
    });
  }
});
