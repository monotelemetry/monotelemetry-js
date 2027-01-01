import * as wire from "@monotelemetry/node/propagation";
import { collectorSink } from "./collector.mjs";
import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { test } from "node:test";
import { setImmediate } from "node:timers/promises";
import { context, trace, ROOT_CONTEXT } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { AlwaysOffSampler, TracerProvider } from "@opentelemetry/sdk-trace";
import * as mtel from "@monotelemetry/node";
import { SpanContextSink, spanProcessor } from "@monotelemetry/node/opentelemetry";

test("OTLP captures the active span at emission unless the event supplies its own IDs", async (t) => {
  const manager = new AsyncLocalStorageContextManager().enable();
  context.setGlobalContextManager(manager);
  const provider = new TracerProvider({ spanProcessors: [] });
  const tracer = provider.getTracer("comments");
  const requests = [];
  const receiver = createServer(async (req, res) => {
    let data = "";
    for await (const chunk of req) data += chunk;
    requests.push(...JSON.parse(data).resourceLogs[0].scopeLogs[0].logRecords);
    res.end("{}");
  });
  receiver.listen(0, "127.0.0.1");
  t.after(async () => {
    receiver.close();
    context.disable();
    await provider.shutdown();
  });
  await once(receiver, "listening");
  const output = collectorSink(t, "http://127.0.0.1:" + receiver.address().port);
  const sdk = mtel.createEmitter({
    source: { service: "comments" },
    sink: output.sink,
  });
  const ids = { tenant: "T7", trace_flags: "01" };
  const pair = { trace_id: "a".repeat(32), span_id: "b".repeat(16) };
  const expected = new Map();
  await mtel.scope(ids).run(async () => {
    sdk.event("no.span");
    expected.set("recorded", { traceId: pair.trace_id, spanId: pair.span_id, flags: 0 });
    mtel.scope(pair).run(() => sdk.event("recorded"));
    await Promise.all(
      ["first", "second"].map((name) =>
        tracer.startActiveSpan(name, async (span) => {
          const { traceId, spanId, traceFlags: flags } = span.spanContext();
          expected.set(name, { traceId, spanId, flags });
          await setImmediate();
          sdk.event(name);
          span.end();
        }),
      ),
    );
    const remote = {
      traceId: "1".repeat(32),
      spanId: "2".repeat(16),
      traceFlags: 0,
      isRemote: true,
    };
    expected.set("remote", { traceId: remote.traceId, spanId: remote.spanId, flags: 0 });
    context.with(trace.setSpanContext(ROOT_CONTEXT, remote), () => sdk.event("remote"));
    context.with(trace.setSpanContext(ROOT_CONTEXT, { ...remote, spanId: "0".repeat(16) }), () =>
      sdk.event("invalid.span"),
    );
    context.with(trace.setSpanContext(ROOT_CONTEXT, { ...remote, traceFlags: 256 }), () =>
      sdk.event("invalid.flags"),
    );
  });
  await tracer.startActiveSpan("export", async (span) => {
    await output.flush();
    span.end();
  });
  assert.deepEqual(requests.map((record) => record.eventName).sort(), [
    "first",
    "invalid.flags",
    "invalid.span",
    "no.span",
    "recorded",
    "remote",
    "second",
  ]);
  for (const record of requests) {
    const actual = Object.fromEntries(
      Object.entries(record).filter(([key]) => ["traceId", "spanId", "flags"].includes(key)),
    );
    if (actual.traceId) actual.flags ??= 0;
    assert.deepEqual(actual, expected.get(record.eventName) ?? {});
    assert.ok(!record.attributes.some(({ key }) => key === "context"));
    assert.deepEqual(
      Object.fromEntries(
        record.attributes
          .filter(({ key }) => key.startsWith("context."))
          .map(({ key, value }) => [key.slice(8), value.stringValue]),
      ),
      ids,
    );
  }
});

test("only wrapped sinks correlate unsampled work, independently of span processors", async (t) => {
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  const events = [];
  const sink = { emit: (event) => events.push(event) };
  const app = mtel.createEmitter({ source: {}, sink: new SpanContextSink(sink) });
  const other = mtel.createEmitter({ source: {}, sink });
  const processor = spanProcessor(app);
  const provider = new TracerProvider({
    sampler: new AlwaysOffSampler(),
    spanProcessors: [processor],
  });
  t.after(async () => {
    context.disable();
    await provider.shutdown();
    await app.shutdown();
    await other.shutdown();
  });
  const tracer = provider.getTracer("storage");
  await app.scope({ file_id: "F42" }).run(() =>
    tracer.startActiveSpan("read", async (parent) => {
      const { traceId, spanId } = parent.spanContext();
      mtel.event("file.opened");
      other.event("independent");
      const child = await tracer.startActiveSpan("lookup", async (span) => {
        await setImmediate();
        app.event("cache.miss");
        mtel.scope({ trace_id: "explicit" }).run(() => app.event("explicit"));
        assert.equal(wire.inject().get("baggage"), "file_id=F42");
        span.end();
        return span.spanContext().spanId;
      });
      assert.notEqual(child, spanId);
      const shared = spanProcessor();
      await processor.shutdown();
      await processor.shutdown();
      other.event("shared");
      await shared.shutdown();
      app.event("detached");
      parent.end();
      const fields = { file_id: "F42" };
      const outer = { ...fields, trace_id: traceId, span_id: spanId };
      assert.deepEqual(
        events.map((event) => event.context),
        [outer, fields, { ...outer, span_id: child }, { ...fields, trace_id: "explicit" }, fields, outer],
      );
    }),
  );
});

test("span completion uses the default at end and ignores spans emitted by the sink", async (t) => {
  const provider = new TracerProvider({ spanProcessors: [spanProcessor()] });
  const tracer = provider.getTracer("jobs");
  const events = [];
  const sink = {
    emit(event) {
      events.push([event.source.service, event.body.span_name]);
      tracer.startSpan("write").end();
    },
  };
  const worker = mtel.createEmitter({ source: { service: "worker" }, sink });
  t.after(async () => {
    await provider.shutdown();
    await worker.shutdown();
    await mtel.shutdown();
  });
  const first = tracer.startSpan("first");
  const unbound = worker.run(() => tracer.startSpan("unbound"));
  const fallback = worker.run(() => tracer.startSpan("fallback"));
  unbound.end();
  mtel.init("default", sink);
  first.end();
  fallback.end();
  assert.deepEqual(events, [
    ["default", "first"],
    ["default", "fallback"],
  ]);
});
