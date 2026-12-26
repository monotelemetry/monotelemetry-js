import { strict as assert } from "node:assert";
import { execFileSync } from "node:child_process";
import { cpSync, mkdtempSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { test } from "node:test";
import { TracerProvider } from "@opentelemetry/sdk-trace";
import { installation } from "./installation.mjs";

test("packaged CommonJS and TypeScript ESM consumers need no optional dependencies", (t) => {
  const cwd = mkdtempSync(resolve(tmpdir(), "monotelemetry-(node)-"));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  const tarball = execFileSync(
    "npm",
    ["pack", "--ignore-scripts", "--silent", "--pack-destination", cwd],
    { encoding: "utf8" },
  ).trim();
  execFileSync(
    "npm",
    [
      "install",
      "--ignore-scripts",
      "--prefer-offline",
      "--no-audit",
      "--no-fund",
      "--no-package-lock",
      "./" + tarball,
    ],
    { cwd },
  );
  const load = createRequire(resolve(cwd, "package.json"));
  const { exports } = createRequire(import.meta.url)("../package.json");
  for (const path of Object.keys(exports)) {
    load.resolve("@monotelemetry/node" + path.slice(1));
  }
  const sdkRequire = createRequire(load.resolve("@monotelemetry/node"));
  for (const name of [
    "api",
    "core",
    "resources",
    "sdk-logs",
    "otlp-exporter-base",
    "otlp-transformer",
    "exporter-logs-otlp-proto",
  ]) {
    assert.throws(() => sdkRequire.resolve("@opentelemetry/" + name), { code: "MODULE_NOT_FOUND" });
  }

  cpSync("test/fixtures", cwd, { recursive: true });
  execFileSync(
    process.execPath,
    [
      resolve("node_modules/typescript/bin/tsc"),
      "--target",
      "ES2022",
      "--module",
      "nodenext",
      "--strict",
      "--typeRoots",
      resolve("node_modules/@types"),
      "--types",
      "node",
      "publish.mts",
    ],
    { cwd },
  );
  for (const path of ["publish.cjs", "publish.mjs"]) {
    const event = JSON.parse(execFileSync(process.execPath, [path], { cwd }));
    assert.equal(event.name, "comment.posted");
    assert.equal(new Date(event.time).toISOString(), event.time);
    assert.equal(event.source.service, "comments");
    assert.equal(event.source.component, "publish");
    assert.equal(event.source.code_location.split(":")[0], path);
    assert.deepEqual(event.body, { characters: 128, mentions: 2 });
    assert.deepEqual(event.context, { user_id: "U7", post_id: "P42", comment_id: "C9" });
  }
});

test("independent installations share late initialization, context and emitter lifecycle", async (t) => {
  const lib = installation(t)("@monotelemetry/node");
  const mtel = installation(t)("@monotelemetry/node");
  assert.notEqual(mtel, lib);
  const { event } = lib;
  event("before.init");

  const events = [];
  const lifecycle = [];
  const output = {
    emit(record) {
      events.push([record.name, record.context]);
      event("recursive");
    },
    flush() {
      lifecycle.push("flush");
    },
    shutdown() {
      lifecycle.push("shutdown");
    },
  };
  const sink = new lib.MultiSink(
    new mtel.FilterSink(output, () => true),
    new lib.NameFilterSink(output, () => false),
  );
  mtel.init({ source: {}, sink });
  assert.throws(() => lib.init({ source: {} }), /already initialized/);

  const other = [];
  const local = lib.createEmitter({ source: {}, sink: { emit(record) { other.push(record); } } });
  const traceparent = "00-" + "a".repeat(32) + "-" + "b".repeat(16) + "-01";
  await Promise.all([
    mtel.propagation().receive({ baggage: "post_id=P1;tag", traceparent }).run(async () => {
      await Promise.resolve();
      assert.equal(lib.propagation().inject().get("traceparent"), traceparent);
      assert.equal(lib.propagation().baggage(), "post_id=P1;tag");
      event("comment.posted");
    }),
    lib.scope({ post_id: "P2" }).run(() =>
      local.run(async () => {
        await Promise.resolve();
        mtel.event("comment.queued");
      }),
    ),
  ]);
  lib.event("after.scope");
  assert.deepEqual(events, [["comment.posted", { post_id: "P1" }], ["after.scope", {}]]);
  assert.equal(other.length, 1);
  assert.equal(other[0].name, "comment.queued");
  assert.deepEqual(other[0].context, { post_id: "P2" });
  await local.run(async () => {
    await lib.flush();
    await mtel.shutdown();
    lib.event("still.local");
  });
  mtel.event("default.closed");
  assert.deepEqual(events.map(([name]) => name), ["comment.posted", "after.scope"]);
  assert.deepEqual(other.map(({ name }) => name), ["comment.queued", "still.local"]);
  await local.shutdown();
  assert.deepEqual(lifecycle, ["flush", "shutdown"]);
});

test("a later installation can supply OpenTelemetry to a native emitter", (t) => {
  const mtel = installation(t)("@monotelemetry/node");
  const load = installation(t, {
    api: "@opentelemetry/api",
    core: "@opentelemetry/core",
  });
  const { spanProcessor } = load("@monotelemetry/node/opentelemetry");
  const records = [];
  const sdk = mtel.createEmitter({ source: { service: "worker" }, sink: { emit(r) { records.push(r); } } });
  const provider = new TracerProvider({ spanProcessors: [spanProcessor(sdk)] });
  t.after(() => provider.shutdown());
  const span = provider.getTracer("jobs").startSpan("deliver");
  span.addEvent("comment.sent");
  span.end();
  assert.equal(records.length, 3);
  for (const record of records) {
    assert.equal(record.context.trace_id, span.spanContext().traceId);
    assert.equal(record.context.span_id, span.spanContext().spanId);
  }
});
