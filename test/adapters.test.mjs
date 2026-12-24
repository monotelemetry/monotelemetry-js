import assert from "node:assert/strict";
import { channel } from "node:diagnostics_channel";
import { once } from "node:events";
import { createServer } from "node:http";
import { test } from "node:test";
import { context, trace, ROOT_CONTEXT, SpanKind, SpanStatusCode } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { TracerProvider } from "@opentelemetry/sdk-trace";
import pino from "pino";
import winston from "winston";
import * as mtel from "monotelemetry";

test("Pino, Winston and recorded span events share the OTLP exporter without feeding back into it", async (t) => {
  const logs = [];
  const receiver = createServer(async (req, res) => {
    let data = "";
    for await (const chunk of req) data += chunk;
    logs.push(...JSON.parse(data).resourceLogs[0].scopeLogs[0].logRecords);
    res.end("{}");
  });
  receiver.listen(0, "127.0.0.1");
  await once(receiver, "listening");
  const records = [];
  const endpoint = "http://127.0.0.1:" + receiver.address().port;
  mtel.init({
    source: { service: "comments" },
    otlp: { endpoint },
    sink(record) {
      records.push(record);
      if (records.length <= 2) logger.info("writing to sink");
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
  const outgoing = channel("undici:request:create");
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
    receiver.close();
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
      "log.record",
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
      trace_id: traceId,
      span_id: spanId,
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
    trace_id: traceId,
    span_id: id,
  });
  assert.deepEqual(records[0].body, { span_name: "post", kind: "internal" });
  assert.deepEqual(records[4].body, {
    span_name: "post",
    kind: "internal",
    status: "unset",
    attributes: {},
    links: [],
  });
  assert.deepEqual(records[5].body, {
    span_name: "other",
    kind: "client",
    parent_span_id: spanId,
    status: "error",
    status_message: "timeout",
    attributes: { method: "submit" },
    links: [{ trace_id: traceId, span_id: spanId, attributes: { reason: "followup" } }],
  });
  assert.deepEqual(fields("comment.posted", "source"), { service: "comments", component: "pino" });
  assert.deepEqual(fields("comment.posted", "body"), {
    msg: "published C9",
    message: "field",
    level: "30",
    characters: "128",
  });
  assert.equal(events["comment.posted"].timeUnixNano, "1700000000123000000");
  assert.deepEqual(events["comment.posted"].body, { stringValue: "published C9" });
  assert.equal(events["comment.posted"].severityNumber, 9);
  assert.equal(events["comment.posted"].severityText, "info");
  assert.deepEqual(fields("review.queued", "source"), { service: "audit", component: "winston" });
  assert.deepEqual(fields("review.queued", "body"), {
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
  assert.deepEqual(fields("review.started", "body"), { mentions: "2" });
  assert.equal(events["review.started"].timeUnixNano, "1700000000123456789");
  assert.equal(events["log.record"].traceId, undefined);
  assert.deepEqual(fields("log.record", "context"), {});
  assert.deepEqual(fields("log.record", "body"), { level: "40", msg: "missing C11" });
});

test("only native logs promote their message and level, even with matching names and components", async (t) => {
  const logs = [];
  const receiver = createServer(async (req, res) => {
    let data = "";
    for await (const chunk of req) data += chunk;
    logs.push(...JSON.parse(data).resourceLogs[0].scopeLogs[0].logRecords);
    res.end("{}");
  });
  receiver.listen(0, "127.0.0.1");
  await once(receiver, "listening");
  const records = [];
  const sdk = mtel.createEmitter({
    source: { service: "comments", component: "pino" },
    sink: (event) => records.push(event),
    otlp: { endpoint: "http://127.0.0.1:" + receiver.address().port },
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
    receiver.close();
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
  const ids = { trace_id: "domain", span_id: "custom" };
  const fields = { level: "error", msg: "pino field", message: "winston field" };
  const span = mtel.scope(ids).run(() =>
    provider.getTracer("pino").startActiveSpan("log.record", { attributes: fields }, (active) => {
      for (const [level] of pinoLevels) logger[level]("pino " + level);
      for (const [level, , logger = win] of winstonLevels) {
        logger.log(level, "winston " + level, { msg: "metadata" });
      }
      sdk.event("log.record", fields);
      active.addEvent("log.record", fields);
      active.end();
      return active.spanContext();
    }),
  );
  await provider.forceFlush();
  assert.equal(logs.length, pinoLevels.length + winstonLevels.length + 4);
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
  let index = 1;
  for (const [level, raw, expected] of pinoLevels) {
    const log = logs[index];
    assert.deepEqual(records[index++].body, { level: raw, msg: "pino " + level });
    assert.equal(log.severityNumber, expected);
    assert.equal(log.severityText, level === "audit" ? undefined : level);
    assert.deepEqual(log.body, { stringValue: "pino " + level });
  }
  for (const [level, expected] of winstonLevels) {
    const log = logs[index];
    assert.deepEqual(records[index++].body, {
      level,
      message: "winston " + level,
      msg: "metadata",
    });
    assert.equal(log.severityNumber, expected);
    assert.equal(log.severityText, level);
    assert.deepEqual(log.body, { stringValue: "winston " + level });
  }
  for (const log of [logs[0], ...logs.slice(index)]) {
    assert.equal(log.severityNumber, undefined);
    assert.equal(log.severityText, undefined);
    assert.equal(log.body, undefined);
  }
});
