import { TraceIdSink } from "@monotelemetry/node/tracecontext";
import { logStream } from "@monotelemetry/node/log";
import * as wire from "@monotelemetry/node/propagation";
import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { channel } from "node:diagnostics_channel";
import { once } from "node:events";
import { createServer } from "node:http";
import { hostname } from "node:os";
import { test } from "node:test";
import { runInNewContext } from "node:vm";
import * as mtel from "@monotelemetry/node";
import { OpenTelemetrySink, SpanContextSink, spanProcessor } from "@monotelemetry/node/opentelemetry";
import { context, createTraceState, ROOT_CONTEXT, SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { resourceFromAttributes } from "@opentelemetry/resources";
import { TracerProvider } from "@opentelemetry/sdk-trace";
import pino from "pino";
import winston from "winston";
import { collectorSink } from "./collector.mjs";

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

function groupFields(attrs, group) {
  assert.equal(Object.hasOwn(attrs, group), false);
  const prefix = group + ".";
  return Object.fromEntries(
    Object.entries(attrs)
      .filter(([key]) => key.startsWith(prefix))
      .map(([key, value]) => [key.slice(prefix.length), value]),
  );
}

function attributes(record) {
  return Object.fromEntries((record.attributes ?? record.values).map(({ key, value }) => [key, value]));
}

test("SpanContextSink and captured logs only fill compatible IDs", async (t) => {
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  t.after(() => context.disable());
  const events = [];
  const app = mtel.createEmitter({
    source: { service: "jobs" },
    sink: new SpanContextSink({
      emit(event) {
        events.push(event.context);
      },
    }),
  });
  t.after(() => app.shutdown());
  const logger = pino({ base: null }, logStream(app));
  const span = { traceId: "a".repeat(32), spanId: "b".repeat(16), traceFlags: 1 };
  const pair = { trace_id: span.traceId, span_id: span.spanId };
  context.with(trace.setSpanContext(ROOT_CONTEXT, span), () => {
    for (const [fields, expected] of [
      [{}, pair],
      [{ trace_id: span.traceId }, pair],
      [{ span_id: span.spanId }, pair],
      [pair, pair],
      [{ trace_id: "other" }, { trace_id: "other" }],
      [{ span_id: "" }, { span_id: "" }],
      [
        { trace_id: "A", span_id: "B" },
        { trace_id: "A", span_id: "B" },
      ],
    ]) {
      mtel.scope(fields).run(() => {
        app.event("job.started");
        logger.info("working");
        assert.deepEqual(events.splice(0), [expected, expected]);
        assert.deepEqual(mtel.context(), fields);
      });
    }
  });
});

test("buffered logs keep the emitter, fields and active span from each write", (t) => {
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  t.after(() => context.disable());
  const records = [];
  const app = (service) =>
    mtel.createEmitter({
      source: { service },
      sink: new SpanContextSink({
        emit(r) {
          records.push([r.source.service, r.body.message, r.context]);
        },
      }),
    });
  const worker = app("worker");
  const audit = app("audit");
  const stream = logStream();
  const logger = pino({ base: null }, stream);
  const first = { traceId: "1".repeat(32), spanId: "a".repeat(16) };
  const second = { traceId: "2".repeat(32), spanId: "b".repeat(16) };
  stream.cork();
  worker.run(() =>
    mtel.scope({ job: "A" }).run(() => {
      logger.info("before");
      context.with(trace.setSpanContext(ROOT_CONTEXT, { ...first, traceFlags: 1 }), () =>
        logger.info("inside"),
      );
    }),
  );
  audit.run(() =>
    mtel.scope({ job: "B" }).run(() =>
      context.with(trace.setSpanContext(ROOT_CONTEXT, { ...second, traceFlags: 1 }), () => {
        logger.info("other");
        stream.uncork();
      }),
    ),
  );
  assert.deepEqual(records, [
    ["worker", "before", { job: "A" }],
    ["worker", "inside", { job: "A", trace_id: first.traceId, span_id: first.spanId }],
    ["audit", "other", { job: "B", trace_id: second.traceId, span_id: second.spanId }],
  ]);
});

test("a queued failure and its Pino log keep the submitting request, not the caller", async (t) => {
  const rows = [];
  const app = mtel.createEmitter({
    source: { service: "uploads" },
    sink: {
      emit(row) {
        rows.push([row.name, row.context]);
      },
    },
  });
  t.after(() => app.shutdown());
  const logger = pino({ base: null }, logStream());
  const drain = app.run(() =>
    AsyncLocalStorage.bind(async (job) => {
      try {
        await job();
      } catch {
        mtel.event("worker.failed");
      }
    }),
  );
  const job = app.run(() =>
    mtel.scope({ file_id: "B" }).run(() =>
      AsyncLocalStorage.bind(async () => {
        try {
          await Promise.reject(new Error("invalid file"));
        } catch (error) {
          logger.error(error);
          mtel.event("upload.failed", { error });
          throw error;
        }
      }),
    ),
  );
  await mtel.scope({ file_id: "A" }).run(async () => {
    await drain(job);
    app.event("upload.resumed");
  });
  assert.deepEqual(rows, [
    ["log", { file_id: "B" }],
    ["upload.failed", { file_id: "B" }],
    ["worker.failed", {}],
    ["upload.resumed", { file_id: "A" }],
  ]);
});

test("a shared span processor flushes the emitters used at span end", async (t) => {
  const { logs, endpoint } = await collector(t);
  const output = collectorSink(t, endpoint);
  const worker = mtel.createEmitter({ source: { service: "worker" }, sink: output.sink });
  const audit = mtel.createEmitter({ source: { service: "audit" }, sink: output.sink });
  const provider = new TracerProvider({ spanProcessors: [spanProcessor()] });
  const tracer = provider.getTracer("files");
  const span = worker.run(() => tracer.startSpan("index"));
  worker.run(() => tracer.startSpan("check").end());
  await provider.forceFlush();
  await output.flush();
  assert.deepEqual(
    logs.map((r) => r.eventName),
    ["span"],
  );
  audit.run(() => {
    span.addEvent("indexed");
    span.end();
  });
  await provider.shutdown();
  await output.flush();
  assert.deepEqual(
    logs.slice(1).map((r) => r.eventName),
    ["span", "indexed"],
  );
  assert.ok(logs.slice(1).every((r) => r.spanId === span.spanContext().spanId));
  await Promise.all([worker.shutdown(), audit.shutdown()]);
});

test("processors still flush the bound or active emitter when only logs were written", async (t) => {
  const { logs, endpoint } = await collector(t);
  const output = collectorSink(t, endpoint);
  const worker = mtel.createEmitter({
    source: { service: "worker" },
    sink: output.sink,
  });
  for (const app of [worker, undefined]) {
    const provider = new TracerProvider({ spanProcessors: [spanProcessor(app)] });
    const stream = logStream(app);
    worker.run(() => {
      stream.cork();
      stream.write('{"msg":"first"}');
      stream.write('{"event":"job.queued"}');
      stream.write('{"msg":""}');
      stream.end('{"msg":"last"}');
    });
    if (app) await provider.forceFlush();
    else await worker.run(() => provider.forceFlush());
    await output.flush();
    assert.deepEqual(
      logs.splice(0).map((r) => r.body.stringValue),
      ["first", "job.queued", "", "last"],
    );
    await provider.shutdown();
  }
  await worker.shutdown();
});

test("processor shutdown waits for a flush in progress without closing the emitter", async () => {
  const gate = Promise.withResolvers();
  const calls = [];
  const worker = mtel.createEmitter({
    source: { service: "worker" },
    sink: {
      emit() {},
      async flush() {
        calls.push("start");
        await gate.promise;
        calls.push("finish");
      },
      async shutdown() {
        calls.push("close");
      },
    },
  });
  const provider = new TracerProvider({ spanProcessors: [spanProcessor()] });
  worker.run(() => provider.getTracer("files").startSpan("index").end());
  const flushing = provider.forceFlush();
  const closing = provider.shutdown().then(() => calls.push("shutdown"));
  setImmediate(gate.resolve);
  await Promise.all([flushing, closing]);
  assert.deepEqual(calls, ["start", "finish", "shutdown"]);
  await worker.shutdown();
  assert.equal(calls.at(-1), "close");
});

test("Pino, Winston and recorded span events share the OTLP exporter without feeding back into it", async (t) => {
  const { logs, endpoint } = await collector(t);
  const records = [];
  const output = collectorSink(t, endpoint);
  mtel.init({
    source: { service: "comments" },
    sink: new mtel.MultiSink(output.sink, {
      emit(record) {
        records.push(record);
        if (records.length <= 2) {
          logger.info("writing to sink");
          mtel.event("sink.writing");
        }
      },
    }),
  });
  const logger = pino(
    {
      base: null,
      timestamp: () => ',"time":1700000000123',
    },
    logStream(),
  );
  const auditOutput = collectorSink(t, endpoint);
  const audit = mtel.createEmitter({ source: { service: "audit" }, sink: auditOutput.sink });
  const win = winston.createLogger({
    format: winston.format.combine(
      winston.format.timestamp({ format: () => "2025-06-05T04:03:02.001Z" }),
      winston.format.json(),
    ),
    transports: [new winston.transports.Stream({ stream: logStream(audit) })],
  });
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  const provider = new TracerProvider({ spanProcessors: [spanProcessor()] });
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
        other.updateName("submit");
        other.setAttribute("body.duration_s", 42);
        other.setStatus({ code: SpanStatusCode.ERROR, message: "timeout" });
        other.end([1700000002, 987654321]);
        return other;
      },
    ),
  );
  logger.warn("missing C11");
  await provider.forceFlush();
  await output.flush();
  await auditOutput.flush();
  assert.equal(requests, 2);
  assert.deepEqual(
    records.map((record) => record.name),
    ["comment.posted", "span", "review.started", "span", "log", "log"],
  );
  assert.equal(records.at(-1).body.message, "sending to collector");
  assert.equal(records[2].time, "2023-11-14T22:13:20.123456789Z");
  assert.equal(logs.length, 6);
  const events = Object.fromEntries(logs.map((log) => [log.eventName, log]));
  const { traceId, spanId, traceFlags } = span.spanContext();
  function fields(name, group) {
    const values = groupFields(attributes(events[name]), group);
    return Object.fromEntries(Object.entries(values).map(([key, value]) => [key, Object.values(value)[0]]));
  }
  for (const name of ["comment.posted", "review.queued", "review.started"]) {
    assert.equal(events[name].traceId, traceId);
    assert.equal(events[name].spanId, spanId);
    assert.equal(events[name].flags ?? 0, name === "review.started" ? 0 : traceFlags);
    assert.deepEqual(fields(name, "context"), {
      comment_id: name === "review.started" ? "C10" : "C9",
    });
  }
  const spans = logs.filter((log) => log.eventName === "span");
  assert.deepEqual(
    spans.map((record) => record.timeUnixNano),
    ["1700000001000001000", "1700000002987654321"],
  );
  assert.deepEqual(
    spans.map((log) => log.spanId),
    [spanId, child.spanContext().spanId],
  );
  assert.ok(spans.every((log) => log.traceId === traceId));
  const childAttrs = attributes(spans[1]);
  assert.equal(childAttrs["body.duration_s"].doubleValue, 2.787654321);
  assert.equal(attributes(childAttrs["body.attributes"].kvlistValue)["body.duration_s"].intValue, 42);
  assert.equal(records[1].context.comment_id, "C10");
  assert.deepEqual(fields("span", "context"), {
    comment_id: "C10",
  });
  assert.deepEqual(records[1].body, {
    span_name: "post",
    kind: "internal",
    trace_flags: traceFlags,
    duration_s: 1.000000877,
    status: "unset",
    attributes: {},
    links: [],
  });
  assert.deepEqual(records[3].body, {
    span_name: "submit",
    kind: "client",
    trace_flags: traceFlags,
    parent_span_id: spanId,
    duration_s: 2.787654321,
    status: "error",
    status_message: "timeout",
    attributes: { method: "submit", "body.duration_s": 42 },
    links: [
      {
        trace_id: traceId,
        span_id: spanId,
        trace_flags: traceFlags,
        attributes: { reason: "followup" },
      },
    ],
  });
  assert.deepEqual(fields("comment.posted", "source"), {});
  assert.deepEqual(fields("comment.posted", "body"), {
    msg: "published C9",
    characters: 128,
  });
  assert.equal(events["comment.posted"].timeUnixNano, "1700000000123000000");
  assert.deepEqual(events["comment.posted"].body, { stringValue: "field" });
  assert.equal(events["comment.posted"].severityNumber, 9);
  assert.equal(events["comment.posted"].severityText, "info");
  assert.deepEqual(fields("review.queued", "source"), {});
  assert.deepEqual(fields("review.queued", "body"), {
    reasons: { values: [{ stringValue: "link" }] },
  });
  assert.equal(events["review.queued"].timeUnixNano, "1749096182001000000");
  assert.deepEqual(events["review.queued"].body, { stringValue: "pending review" });
  assert.equal(events["review.queued"].severityNumber, 13);
  assert.equal(events["review.queued"].severityText, "warn");
  assert.equal(Object.hasOwn(records[2].source, "trace_flags"), false);
  assert.deepEqual(fields("review.started", "body"), { mentions: 2 });
  assert.equal(events["review.started"].timeUnixNano, "1700000000123456789");
  assert.equal(events["log"].traceId, undefined);
  assert.deepEqual(fields("log", "context"), {});
  assert.deepEqual(fields("log", "body"), {});
  assert.equal(events.log.severityNumber, 13);
  assert.equal(events.log.body.stringValue, "missing C11");
});

test("direct events, Pino and Winston share level and message fields", async (t) => {
  const { logs, endpoint } = await collector(t);
  const records = [];
  const output = collectorSink(t, endpoint);
  const sdk = mtel.createEmitter({
    source: { service: "comments", component: "pino" },
    sink: new mtel.MultiSink(output.sink, {
      emit(event) {
        records.push(event);
      },
    }),
  });
  const logger = pino({ level: "trace", base: null, customLevels: { audit: 55 } }, logStream(sdk));
  const win = winston.createLogger({
    levels: { ...winston.config.npm.levels, audit: 7 },
    level: "audit",
    transports: [new winston.transports.Stream({ stream: logStream(sdk) })],
  });
  const syslog = winston.createLogger({
    levels: winston.config.syslog.levels,
    level: "debug",
    transports: [new winston.transports.Stream({ stream: logStream(sdk) })],
  });
  const cli = winston.createLogger({
    levels: winston.config.cli.levels,
    level: "silly",
    transports: [new winston.transports.Stream({ stream: logStream(sdk) })],
  });
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  const provider = new TracerProvider({ spanProcessors: [spanProcessor(sdk)] });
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
    ["audit", 55, undefined],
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
  mtel.scope(ids).run(() =>
    provider.getTracer("pino").startActiveSpan("log", { attributes: fields }, (active) => {
      for (const [level] of pinoLevels) logger[level]("pino " + level);
      for (const [level, , logger = win] of winstonLevels) {
        logger.log(level, "winston " + level, { msg: "metadata" });
      }
      sdk.event("comment.saved", { level: "warn", message: "saved" });
      active.addEvent("log", fields);
      active.end();
      return active.spanContext();
    }),
  );
  await provider.forceFlush();
  await output.flush();
  assert.equal(logs.length, pinoLevels.length + winstonLevels.length + 3);
  assert.equal(records.length, logs.length);
  for (const [i, log] of logs.entries()) {
    assert.deepEqual(Object.keys(records[i]).sort(), ["body", "context", "name", "source", "time"]);
    assert.deepEqual(records[i].context, ids);
    assert.equal(log.traceId, undefined);
    assert.equal(log.spanId, undefined);
    const values = groupFields(attributes(log), "context");
    assert.deepEqual(
      Object.fromEntries(Object.entries(values).map(([key, value]) => [key, value.stringValue])),
      ids,
    );
  }
  const byMessage = (msg) => logs.find((entry) => entry.body?.stringValue === msg);
  let index = 0;
  for (const [level, raw, expected] of pinoLevels) {
    const log = byMessage("pino " + level);
    assert.deepEqual(records[index++].body, {
      level: level === "audit" ? raw : level,
      message: "pino " + level,
    });
    assert.equal(log.severityNumber, expected);
    assert.equal(log.severityText, level === "audit" ? undefined : level);
    if (level === "audit") assert.equal(attributes(log)["body.level"].intValue, raw);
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
    assert.equal(log.severityText, expected === undefined ? undefined : level);
    if (expected === undefined) assert.equal(attributes(log)["body.level"].stringValue, level);
    assert.deepEqual(log.body, { stringValue: "winston " + level });
  }
  const plain = logs.filter((log) => log.body?.stringValue === log.eventName);
  assert.deepEqual(
    plain.map((log) => log.eventName),
    ["span"],
  );
  for (const record of records) assert.equal(Object.hasOwn(record.source, "instrumentation"), false);
  const spanEvent = byMessage("winston field");
  assert.equal(spanEvent.eventName, "log");
  assert.equal(spanEvent.severityNumber, 17);
  assert.equal(spanEvent.severityText, "error");
  assert.equal(attributes(spanEvent)["body.msg"].stringValue, "pino field");
  assert.equal(attributes(plain[0]).level.stringValue, "error");
  assert.equal(attributes(plain[0]).message.stringValue, "winston field");
  const domain = byMessage("saved");
  assert.equal(domain.eventName, "comment.saved");
  assert.equal(domain.severityText, "warn");
  assert.equal(domain.severityNumber, 13);
  for (const log of plain) {
    assert.equal(log.severityNumber, undefined);
    assert.equal(log.severityText, undefined);
  }
});

test("Pino and Winston keep exception details without inferring failures from log severity", async (t) => {
  const { logs, groups, endpoint } = await collector(t);
  const records = [];
  const output = collectorSink(t, endpoint);
  const sdk = mtel.createEmitter({
    source: { service: "posts" },
    sink: new mtel.MultiSink(output.sink, {
      emit(event) {
        records.push(event);
      },
    }),
  });
  const logger = pino({ name: "api", base: {} }, logStream(sdk));
  const win = winston.createLogger({
    format: winston.format.combine(winston.format.label({ label: "audit" }), winston.format.json()),
    transports: [new winston.transports.Stream({ stream: logStream(sdk) })],
  });
  t.after(() => win.close());
  const failures = [
    new TypeError("input"),
    new RangeError("price"),
    new SyntaxError("json"),
    runInNewContext('new TypeError("flow")'),
  ];
  logger.warn({ err: failures[0], other: 7 }, "retry");
  win.error(failures[1]);
  win.warn("caught", { error: failures[2], "error.type": "invalid_json" });
  win.error("flow failed", { err: failures[3] });
  win.error("failure without details");
  logger.error("no exception");
  const custom = {
    "error.type": "custom",
    "exception.type": "custom",
    traceId: "a".repeat(32),
    spanId: "b".repeat(16),
    trace_id: "c".repeat(32),
    span_id: "d".repeat(16),
  };
  sdk.event("exception", custom);
  await output.flush();
  assert.equal(logs.length, 7);
  assert.deepEqual(
    groups[0].scopeLogs.map((s) => s.scope.name),
    ["api", "audit", "monotelemetry"],
  );
  for (const failure of failures) {
    const attrs = attributes(
      logs.find((log) => attributes(log)["exception.message"]?.stringValue === failure.message),
    );
    assert.equal(attrs["exception.type"].stringValue, failure.name);
    assert.equal(attrs["exception.message"].stringValue, failure.message);
    assert.equal(attrs["exception.stacktrace"].stringValue, failure.stack);
    assert.equal(attrs["error.type"], undefined);
    assert.equal(attrs.other, undefined);
    const body = groupFields(attrs, "body");
    for (const key of ["err", "error", "name", "label", "stack", "message", "msg", "level"])
      assert.equal(body[key], undefined);
  }
  for (const [i, failure] of failures.entries()) {
    const { source, body } = records[i];
    assert.equal(source.component, i === 0 ? "api" : "audit");
    assert.deepEqual(body.error, {
      name: failure.name,
      message: failure.message,
      stack: failure.stack,
    });
    for (const key of ["err", "name", "stack", "label"]) assert.equal(body[key], undefined);
  }
  assert.equal(records[0].body.message, "retry");
  assert.equal(records[1].body.message, "price");
  assert.equal(records[2].body["error.type"], "invalid_json");
  assert.equal(
    logs.find((log) => attributes(log)["exception.type"]?.stringValue === "RangeError").body.stringValue,
    "price",
  );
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
  assert.deepEqual(logs.at(-1).body, { stringValue: "exception" });
  assert.equal(logs.at(-1).severityNumber, undefined);
});

test("captured logs share field paths before and after OTLP projection", async (t) => {
  const { groups, logs, endpoint } = await collector(t);
  const records = [];
  const output = collectorSink(t, endpoint);
  const sdk = mtel.createEmitter({
    source: { service: "files", service_instance_id: "worker-7" },
    sink: new mtel.MultiSink(output.sink, {
      emit(event) {
        records.push(event);
      },
    }),
  });
  const stream = logStream(sdk);
  const logger = pino({ name: "store" }, stream);
  const win = winston.createLogger({
    format: winston.format.combine(winston.format.label({ label: "store" }), winston.format.json()),
    transports: [new winston.transports.Stream({ stream })],
  });
  t.after(() => win.close());
  const error = Object.assign(new TypeError("bad key"), { code: "EKEY" });
  logger.warn({ err: error, event: "file.failed", message: "metadata", error: "field" }, "failed");
  win.warn("failed", { err: error, eventName: "file.failed" });
  win.warn("failed", { error, eventName: "file.failed" });
  win.error({ message: error });
  win.error(error);
  win.warn("data", { error: { name: "label", message: "meta" } });
  await sdk.shutdown();
  await output.flush();
  assert.equal(logs.length, 6);
  assert.deepEqual(records[0].source, {
    service: "files",
    component: "store",
    service_instance_id: "worker-7",
    host: hostname(),
    process_id: process.pid,
  });
  assert.equal(records[0].body.error, "field");
  assert.equal(records[0].body.message, "metadata");
  assert.equal(records[0].body.msg, "failed");
  assert.deepEqual(records[1].body, records[2].body);
  for (const record of records.slice(0, 5)) {
    assert.equal(record.source.component, "store");
    assert.deepEqual(record.body.err ?? record.body.error, {
      name: error.name,
      message: error.message,
      stack: error.stack,
      code: "EKEY",
    });
    for (const key of ["name", "label", "pid", "hostname", "event", "eventName"])
      assert.equal(record.body[key], undefined);
  }
  for (const record of records.slice(0, 3)) {
    assert.equal(record.name, "file.failed");
    assert.equal(record.body.message, record === records[0] ? "metadata" : "failed");
  }
  const fromPino = groups.find((group) => attributes(group.resource)["process.pid"]);
  assert.deepEqual(attributes(fromPino.resource), {
    "service.name": { stringValue: "files" },
    "service.instance.id": { stringValue: "worker-7" },
    "process.pid": { intValue: process.pid },
    "host.name": { stringValue: hostname() },
  });
  assert.equal(fromPino.scopeLogs[0].logRecords.length, 1);
  const first = attributes(fromPino.scopeLogs[0].logRecords[0]);
  assert.deepEqual(groupFields(first, "source"), {});
  assert.equal(first["body.error"].stringValue, "field");
  assert.equal(fromPino.scopeLogs[0].logRecords[0].body.stringValue, "metadata");
  assert.equal(groupFields(first, "body").msg.stringValue, "failed");
  for (const log of logs) {
    const attrs = attributes(log);
    const body = groupFields(attrs, "body");
    if (log.body.stringValue === "data") {
      assert.equal(attrs["exception.message"], undefined);
      assert.equal(attributes(body.error.kvlistValue).message.stringValue, "meta");
      continue;
    }
    assert.equal(attrs["exception.type"].stringValue, "TypeError");
    assert.equal(attrs["exception.message"].stringValue, "bad key");
    assert.equal(attrs["exception.stacktrace"].stringValue, error.stack);
    assert.deepEqual(attributes((body.err ?? body.error).kvlistValue), { code: { stringValue: "EKEY" } });
  }
});

test("native events, Winston and Pino retain structured causes through OTLP", async (t) => {
  const { logs, endpoint } = await collector(t);
  const output = collectorSink(t, endpoint);
  const records = [];
  const sdk = mtel.createEmitter({
    source: { service: "files" },
    sink: new mtel.MultiSink(output.sink, {
      emit(record) {
        records.push(record);
      },
    }),
  });
  const logger = winston.createLogger({
    format: winston.format.json(),
    transports: [new winston.transports.Stream({ stream: logStream(sdk) })],
  });
  t.after(() => logger.close());
  const pinoLogger = pino({ serializers: { err: pino.stdSerializers.errWithCause } }, logStream(sdk));
  const cause = runInNewContext('new TypeError("invalid path", { cause: "empty" })');
  const error = new Error("read failed", { cause });
  sdk.event("read.failed", { error });
  logger.error("read failed", { error });
  pinoLogger.error({ err: error }, "read failed");
  await sdk.shutdown();
  await output.flush();
  assert.equal(records.length, 3);
  assert.deepEqual(records[0].body.error, records[1].body.error);
  assert.equal(records[0].body.error.cause.cause, "empty");
  assert.equal(logs.length, 3);
  for (const log of logs) {
    const attrs = attributes(log);
    assert.equal(attrs["exception.type"].stringValue, error.name);
    assert.equal(attrs["exception.message"].stringValue, error.message);
    assert.equal(attrs["exception.stacktrace"].stringValue, error.stack);
    const body = attrs["body.error"].kvlistValue;
    assert.deepEqual(Object.keys(attributes(body)), ["cause"]);
    const inner = attributes(attributes(body).cause.kvlistValue);
    assert.equal(inner.name.stringValue, "TypeError");
    assert.equal(inner.message.stringValue, "invalid path");
    assert.equal(inner.type, undefined);
  }
});

test("Winston metadata leaves explicit error and level fields in place", async (t) => {
  const { logs, endpoint } = await collector(t);
  const records = [];
  const output = collectorSink(t, endpoint);
  const sdk = mtel.createEmitter({
    source: { component: "worker" },
    sink: new mtel.MultiSink(output.sink, {
      emit(event) {
        records.push(event);
      },
    }),
  });
  const logger = winston.createLogger({
    format: winston.format((info) => {
      info.level = "app";
      return info;
    })(),
    transports: [new winston.transports.Stream({ stream: logStream(sdk) })],
  });
  t.after(() => logger.close());
  const error = new TypeError("bad key");
  logger.error({ message: error, err: "local", error: false });
  const copy = JSON.parse(JSON.stringify(records[0]));
  output.sink.emit(copy);
  delete copy.body.level;
  copy.body.message = "edited";
  copy.source.instrumentation = "pino";
  output.sink.emit(copy);
  await sdk.shutdown();
  await output.flush();
  assert.deepEqual(records[0].body, {
    message: "bad key",
    err: "local",
    error: false,
    level: "app",
  });
  assert.equal(logs.length, 3);
  assert.equal(logs[1].severityText, undefined);
  assert.equal(attributes(logs[1])["body.level"].stringValue, "app");
  assert.deepEqual(logs[1].body, logs[0].body);
  assert.deepEqual(attributes(logs[1]), attributes(logs[0]));
  assert.equal(logs[2].severityText, undefined);
  assert.equal(logs[2].severityNumber, undefined);
  assert.equal(logs[2].body.stringValue, "edited");
  assert.equal(attributes(logs[2])["body.level"], undefined);
  assert.equal(attributes(logs[2])["source.instrumentation"].stringValue, "pino");
  const attrs = attributes(logs[0]);
  assert.equal(attrs["body.err"].stringValue, "local");
  assert.equal(attrs["body.error"].boolValue, false);
  assert.equal(attrs["body.level"].stringValue, "app");
  assert.equal(attrs["exception.type"], undefined);
  assert.equal(logs[0].severityText, undefined);
  assert.equal(logs[0].severityNumber, undefined);
});

test("log enrichment preserves explicit null and falsy fields", async () => {
  const records = [];
  const sdk = mtel.createEmitter({
    source: { host: null, process_id: null },
    sink: {
      emit(event) {
        records.push(event);
      },
    },
  });
  const stream = logStream(sdk);
  for (const message of [null, false, 0, ""]) {
    stream.write({
      message,
      level: message,
      [Symbol.for("level")]: "error",
      [Symbol.for("splat")]: [new Error("fallback")],
    });
  }
  stream.end('{"pid":99,"hostname":"remote","msg":"slow"}\n');
  await sdk.shutdown();
  assert.deepEqual(
    records.slice(0, 4).map((row) => row.body.message),
    [null, false, 0, ""],
  );
  for (const { body } of records.slice(0, 4)) {
    assert.equal(body.level, body.message);
    assert.equal(Object.hasOwn(body, "log.level"), false);
  }
  assert.equal(records[0].body.error.message, "fallback");
  assert.equal(records[4].source.process_id, null);
  assert.equal(records[4].source.host, null);
  assert.equal(records[4].body.pid, 99);
  assert.equal(records[4].body.hostname, "remote");
});

test("Pino preserves process fields that disagree with the configured resource", async (t) => {
  const { groups, logs, endpoint } = await collector(t);
  const records = [];
  const output = collectorSink(t, endpoint);
  const sdk = mtel.createEmitter({
    source: {
      service: "files",
      processId: 17,
      component: "app",
      host: "configured",
      serviceNamespace: "media",
      containerName: "files-1",
    },
    sink: new mtel.MultiSink(output.sink, {
      emit(event) {
        records.push(event);
      },
    }),
  });
  pino({ name: "logger", base: { pid: 99, hostname: "remote" } }, logStream(sdk)).warn("slow");
  await sdk.shutdown();
  await output.flush();
  assert.equal(records[0].source.processId, 17);
  assert.equal(records[0].source.component, "app");
  assert.equal(records[0].source.host, "configured");
  assert.equal(records[0].body.pid, 99);
  assert.equal(records[0].body.hostname, "remote");
  assert.equal(attributes(groups[0].resource)["process.pid"].intValue, 17);
  assert.equal(attributes(groups[0].resource)["host.name"].stringValue, "configured");
  assert.equal(attributes(groups[0].resource)["service.namespace"].stringValue, "media");
  assert.equal(attributes(groups[0].resource)["container.name"].stringValue, "files-1");
  assert.equal(groups[0].scopeLogs[0].scope.name, "app");
  assert.deepEqual(groupFields(attributes(logs[0]), "source"), {});
  assert.deepEqual(groupFields(attributes(logs[0]), "body"), {
    pid: { intValue: 99 },
    hostname: { stringValue: "remote" },
  });
});

test("recorded spans preserve OTLP resource, scope, links, original attributes and dropped counts", async (t) => {
  const { logs, groups, endpoint } = await collector(t);
  const records = [];
  const output = collectorSink(t, endpoint);
  const sdk = mtel.createEmitter({
    source: {
      service: "orders",
      "service.name": "configured",
      "process.pid": "42",
      host: "fallback",
    },
    sink: new mtel.MultiSink(output.sink, {
      emit(e) {
        records.push(e);
      },
    }),
  });
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  const resource = resourceFromAttributes(
    { "service.name": "detected", "process.pid": 51, "host.name": "db" },
    { schemaUrl: "https://example.org/resource" },
  );
  const provider = new TracerProvider({
    resource,
    spanProcessors: [spanProcessor(sdk)],
    spanLimits: {
      attributeCountLimit: 7,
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
          source: "inside",
          "context.span_id": "span-attribute",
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
          body: "inside",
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
  await output.flush();
  assert.equal(groups.length, 2);
  assert.equal(groups[1].scopeLogs[0].scope.name, "monotelemetry");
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
    ["span", "exception", "response"],
  );
  for (const [i, log] of logs.entries()) {
    assert.equal(log.traceId, undefined);
    assert.equal(log.spanId, undefined);
    assert.match(log.observedTimeUnixNano, /^\d{19}$/);
    assert.deepEqual(records[i].context, {
      traceId: "domain",
      span_id: "custom",
    });
  }
  const ex = attributes(logs[1]);
  assert.equal(ex["body.exception.type"].stringValue, error.name);
  assert.equal(ex["body.exception.stacktrace"].stringValue, error.stack);
  assert.equal(ex["error.type"], undefined);
  const event = attributes(logs[2]);
  assert.equal(event["body.http.response.status_code"].intValue, 403);
  assert.equal(event["body.error.type"].stringValue, "unauthorized");
  assert.deepEqual(event["body.ids"].arrayValue.values, [{ intValue: 1 }, { intValue: 2 }]);
  assert.deepEqual(event["body.body"], { stringValue: "inside" });
  assert.equal(records[2].body.body, "inside");
  assert.equal(event["source.dropped_attributes_count"].intValue, 1);
  const spanAttrs = attributes(logs[0]);
  assert.equal(spanAttrs["db.operation.name"].stringValue, "SELECT");
  assert.equal(spanAttrs["error.type"].stringValue, "denied");
  assert.equal(spanAttrs["code.line.number"].intValue, 12);
  assert.equal(spanAttrs.success.boolValue, false);
  assert.deepEqual(groupFields(spanAttrs, "source"), {
    service: { stringValue: "orders" },
    "service.name": { stringValue: "configured" },
    host: { stringValue: "fallback" },
    "process.pid": { stringValue: "42" },
  });
  const remaining = groupFields(spanAttrs, "body");
  assert.deepEqual(remaining.attributes.kvlistValue.values, [
    { key: "source", value: { stringValue: "inside" } },
    { key: "context.span_id", value: { stringValue: "span-attribute" } },
  ]);
  assert.equal(remaining.trace_flags.intValue, span.traceFlags);
  assert.equal(remaining.dropped_attributes_count.intValue, 1);
  assert.deepEqual(groupFields(spanAttrs, "context"), {
    traceId: { stringValue: "domain" },
    span_id: { stringValue: "custom" },
  });
  assert.equal(records[0].source.code_location, "C:\\src\\db.ts:12");
  const body = records[0].body;
  assert.equal(body.attributes.source, "inside");
  assert.equal(body.trace_state, "tenant=red");
  assert.equal(body.parent_span_id, parent.spanId);
  assert.equal(body.links[0].trace_flags, 1);
  assert.equal(body.links[0].trace_state, "tenant=red");
  assert.equal(body.links[0].dropped_attributes_count, 1);
  for (const key of ["dropped_attributes_count", "dropped_events_count", "dropped_links_count"])
    assert.equal(body[key], 1);
});

test("a logger keeps the emitting service when it enters another provider's span", async (t) => {
  const { groups, logs, endpoint } = await collector(t);
  const output = collectorSink(t, endpoint);
  const sdk = mtel.createEmitter({
    source: { service: "comments", service_version: "2" },
    sink: output.sink,
  });
  const logger = pino({ base: null }, logStream(sdk));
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
  await output.flush();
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

test("TraceIdSink preserves the captured span's own trace ID", async () => {
  const records = [];
  const app = mtel.createEmitter({
    source: { service: "comments" },
    sink: new TraceIdSink({
      emit(record) {
        records.push(record);
      },
    }),
  });
  const provider = new TracerProvider({ spanProcessors: [spanProcessor(app)] });
  const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
  const id = wire.receive({ traceparent }).run(() => {
    const span = provider.getTracer("worker").startSpan("write");
    span.end();
    return span.spanContext().traceId;
  });
  await provider.shutdown();
  assert.equal(records.length, 1);
  assert.equal(records[0].name, "span");
  assert.equal(records[0].context.trace_id, id);
  assert.notEqual(records[0].context.trace_id, traceparent.slice(3, 35));
});

test("piped Pino logs survive coalesced lines, partial UTF-8 and changes of scope", async () => {
  const records = [];
  const app = mtel.createEmitter({
    source: {},
    sink: {
      emit(record) {
        records.push(record);
      },
    },
  });
  const stream = logStream();
  const lines = [];
  const logger = pino({ base: null }, { write: (line) => lines.push(line) });
  for (const msg of ["first", "中文", "last"]) logger.info(msg);
  const bytes = Buffer.from(lines.join(""));
  const split = bytes.indexOf("中") + 1;
  const done = once(stream, "finish");
  stream.cork();
  app.run(() => mtel.scope({ id: "A" }).run(() => stream.write(bytes.subarray(0, split))));
  app.run(() => mtel.scope({ id: "B" }).run(() => stream.end(bytes.subarray(split))));
  await done;
  assert.deepEqual(
    records.map((r) => [r.context.id, r.body.message]),
    [
      ["A", "first"],
      ["A", "中文"],
      ["B", "last"],
    ],
  );
});

test("recorded IDs win as a pair and source.trace_flags is ordinary data", async (t) => {
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  t.after(() => context.disable());
  const logs = [];
  const sink = new OpenTelemetrySink({ getLogger: () => ({ emit: (row) => logs.push(row) }) });
  const app = mtel.createEmitter({ source: { trace_flags: 3 }, sink });
  const active = { traceId: "1".repeat(32), spanId: "2".repeat(16), traceFlags: 1 };
  const pair = { trace_id: "a".repeat(32), span_id: "b".repeat(16) };
  context.with(trace.setSpanContext(context.active(), active), () => {
    for (const fields of [pair, { trace_id: active.traceId }, { ...pair, span_id: "0".repeat(16) }, {}]) {
      mtel.scope(fields).run(() => app.event("read", { rows: 4 }));
    }
  });
  await app.shutdown();
  assert.deepEqual(
    logs.map((row) => trace.getSpanContext(row.context)),
    [{ traceId: pair.trace_id, spanId: pair.span_id, traceFlags: 0 }, undefined, undefined, active],
  );
  for (const row of logs) {
    assert.equal(row.attributes["source.trace_flags"], 3);
    assert.equal(row.attributes["body.rows"], 4);
  }
  assert.equal(logs[1].attributes["context.trace_id"], active.traceId);
});

test("export uses captured span IDs and preserves edited fields", async (t) => {
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  t.after(() => context.disable());
  const events = [];
  const app = mtel.createEmitter({ sink: { emit: (event) => events.push(event) } });
  const provider = new TracerProvider({ spanProcessors: [spanProcessor(app)] });
  const tracer = provider.getTracer("store", "1.0");
  const original = tracer.startSpan("save");
  original.addEvent("read", { rows: 4 });
  original.end();
  const logs = [];
  const sink = new SpanContextSink(
    new OpenTelemetrySink({
      getLogger(name, version) {
        return {
          emit(row) {
            logs.push({ name, version, row });
          },
        };
      },
    }),
  );
  tracer.startActiveSpan("other", {}, trace.setSpan(ROOT_CONTEXT, original), (other) => {
    assert.equal(other.spanContext().traceId, original.spanContext().traceId);
    for (const event of JSON.parse(JSON.stringify(events))) {
      event.source.component = "edited";
      event.time = "1970-01-01T01:00:01.123456+01:00";
      sink.emit(event);
      if (event.name === "span") {
        delete event.context.span_id;
        sink.emit(event);
      }
    }
    other.end();
  });
  await provider.shutdown();
  await app.shutdown();
  assert.equal(logs.length, 3);
  for (const [i, { name, version, row }] of logs.entries()) {
    if (row.eventName === "span") {
      assert.equal(name, "edited");
      assert.equal(version, "1.0");
    } else {
      assert.equal(name, "monotelemetry");
      assert.equal(row.attributes["source.component"], "edited");
      assert.equal(row.attributes["source.scope_version"], "1.0");
      assert.equal(row.attributes["body.rows"], 4);
      assert.equal(row.attributes["source.trace_flags"], undefined);
    }
    assert.deepEqual(row.timestamp, [1, 123456000]);
    assert.equal(
      trace.getSpanContext(row.context)?.spanId,
      i === 1 ? undefined : original.spanContext().spanId,
    );
  }
});

test("MapSink applies name selection to the result and forwards lifecycle operations", async () => {
  const calls = [];
  const output = mtel.FilterSink.byName(
    {
      emit(event) {
        calls.push(event.name);
      },
      flush() {
        calls.push("flush");
      },
      shutdown() {
        calls.push("shutdown");
      },
    },
    (name) => name === "public",
  );
  const sink = new mtel.MapSink(output, (event) => ({ ...event, name: event.body.alias }));
  const app = mtel.createEmitter({ sink });
  app.event("internal", { alias: "public" });
  app.event("public", { alias: "internal" });
  await app.flush();
  await app.shutdown();
  assert.deepEqual(calls, ["public", "flush", "shutdown"]);
});

test("non-string messages and unknown levels remain ordinary log attributes", async () => {
  const logs = [];
  const sink = new OpenTelemetrySink({ getLogger: () => ({ emit: (row) => logs.push(row) }) });
  const app = mtel.createEmitter({ sink });
  app.event("result", { message: { count: 3 }, level: "custom" });
  await app.shutdown();
  assert.equal(logs[0].body, "result");
  assert.equal(logs[0].severityText, undefined);
  assert.equal(logs[0].severityNumber, undefined);
  assert.deepEqual(logs[0].attributes["body.message"], { count: 3 });
  assert.equal(logs[0].attributes["body.level"], "custom");
});

test("Winston captures request identity before logger and transport buffers", async () => {
  const { winstonContext } = await import("@monotelemetry/node/log");
  const { once } = await import("node:events");
  const output = [];
  const received = Promise.withResolvers();
  const apps = ["a", "b"].map((service) =>
    mtel.createEmitter({
      source: { service },
      sink: {
        emit(record) {
          output.push(record);
          if (output.length === 65) received.resolve();
        },
      },
    }),
  );
  const stream = logStream();
  const transport = new winston.transports.Stream({ stream });
  const log = transport.log.bind(transport);
  transport.log = (info, done) => setImmediate(() => log(info, done));
  const logger = winston.createLogger({ defaultMeta: winstonContext(), transports: [transport] });
  const child = logger.child({ source: "worker" });
  for (let i = 0; i < 65; i++) {
    apps[i % 2].run(() => mtel.scope({ request: String(i) }).run(() => child.info(String(i))));
  }
  await received.promise;
  const finished = once(logger, "finish");
  logger.end();
  await finished;
  await Promise.all(apps.map((app) => app.shutdown()));
  assert.equal(output.length, 65);
  for (const record of output) {
    assert.equal(record.body.message, record.context.request);
    assert.equal(record.source.service, Number(record.body.message) % 2 ? "b" : "a");
  }
});
