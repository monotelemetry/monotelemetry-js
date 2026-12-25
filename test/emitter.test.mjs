import assert from "node:assert/strict";
import { test } from "node:test";
import { setImmediate } from "node:timers/promises";
import { TracerProvider } from "@opentelemetry/sdk-trace";
import * as mtel from "monotelemetry";

test("a local emitter follows async work and restores the enclosing emitter", async (t) => {
  const records = [];
  const options = (service) => ({
    source: { service },
    sink(record) {
      assert.equal(record.source.service, service);
      assert.match(record.source.location, /^emitter\.test\.mjs:\d+$/);
      records.push([service, record.name, record.context]);
      mtel.event("recursive");
    },
  });
  const worker = mtel.createEmitter(options("worker"));
  const audit = mtel.createEmitter(options("audit"));
  t.after(() => mtel.shutdown());
  await mtel.scope({ file_id: "F42" }).run(async () => {
    await worker.run(async () => {
      assert.equal(mtel.propagation(["file_id", "emitter"]).baggage(), "file_id=F42");
      mtel.event("start");
      mtel.init(options("default"));
      audit.event("explicit");
      await assert.rejects(
        audit.run(async () => {
          await setImmediate();
          mtel.event("nested");
          throw new Error("stop");
        }),
        /stop/,
      );
      mtel.event("done");
    });
    mtel.event("default");
  });
  assert.deepEqual(records, [
    ["worker", "start", { file_id: "F42" }],
    ["audit", "explicit", { file_id: "F42" }],
    ["audit", "nested", { file_id: "F42" }],
    ["worker", "done", { file_id: "F42" }],
    ["default", "default", { file_id: "F42" }],
  ]);
});

test("concurrent emitters isolate events, flush and shutdown", async () => {
  const tasks = ["one", "two"].map(async (service) => {
    const calls = [];
    const app = mtel.createEmitter({
      source: { service },
      sink: {
        emit(record) {
          calls.push(record.context.file_id);
        },
        async flush() {
          calls.push("flush");
        },
        async shutdown() {
          calls.push("shutdown");
        },
      },
    });
    const file = mtel.scope({ file_id: service });
    const result = await app.run(() =>
      file.run(async () => {
        await setImmediate();
        mtel.event("uploaded");
        await mtel.flush();
        await mtel.shutdown();
        return service;
      }),
    );
    assert.deepEqual(calls, [service, "flush", "shutdown"]);
    return result;
  });
  assert.deepEqual(await Promise.all(tasks), ["one", "two"]);
});

test("log streams use the active emitter and spans keep the one captured at start", async (t) => {
  const local = [];
  const other = [];
  const worker = mtel.createEmitter({ source: { service: "worker" }, sink: (r) => local.push(r) });
  const audit = mtel.createEmitter({ source: { service: "audit" }, sink: (r) => other.push(r) });
  const stream = mtel.logStream();
  const provider = new TracerProvider({ spanProcessors: [mtel.spanProcessor()] });
  t.after(() => provider.shutdown());
  const file = mtel.scope({ file_id: "F42" });
  const span = worker.run(() =>
    file.run(() => {
      stream.write('{"msg":"hello"}');
      audit.logStream().write('{"msg":"explicit"}');
      return provider.getTracer("files").startSpan("index");
    }),
  );
  audit.run(() => {
    span.addEvent("indexed");
    span.end();
  });
  assert.deepEqual(
    local.map((r) => r.name),
    ["log", "span.started", "indexed", "span.ended"],
  );
  assert.ok(local.every((r) => r.context.file_id === "F42"));
  assert.deepEqual(other.map((r) => r.name), ["log"]);
});
