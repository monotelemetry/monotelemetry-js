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
      logger.info({ event: "comment.posted", characters: 128 }, "published C9");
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
    message: "published C9",
    level: "30",
    characters: "128",
  });
  assert.equal(events["comment.posted"].timeUnixNano, "1700000000123000000");
  assert.deepEqual(fields("review.queued", "source"), { service: "audit", component: "winston" });
  assert.deepEqual(fields("review.queued", "body"), {
    message: "pending review",
    level: "warn",
    reasons: { values: [{ stringValue: "link" }] },
  });
  assert.equal(events["review.queued"].timeUnixNano, "1749096182001000000");
  assert.deepEqual(fields("review.started", "source"), {
    service: "comments",
    component: "moderation",
  });
  assert.deepEqual(fields("review.started", "body"), { mentions: "2" });
  assert.equal(events["review.started"].timeUnixNano, "1700000000123456789");
  assert.equal(events["log.record"].traceId, undefined);
  assert.deepEqual(fields("log.record", "context"), {});
  assert.deepEqual(fields("log.record", "body"), { level: "40", message: "missing C11" });
});
