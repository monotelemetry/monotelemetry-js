import { strict as assert } from "node:assert";
import { execFileSync, spawnSync } from "node:child_process";
import { cpSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { test } from "node:test";
import { TracerProvider } from "@opentelemetry/sdk-trace";
import { installation } from "./installation.mjs";

test("packaged CommonJS and TypeScript ESM consumers need no optional dependencies", (t) => {
  const cwd = mkdtempSync(resolve(tmpdir(), "monotelemetry-(node)-"));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  const tarball = execFileSync("npm", ["pack", "--ignore-scripts", "--silent", "--pack-destination", cwd], {
    encoding: "utf8",
  }).trim();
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
  const tsc = [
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
  ];
  execFileSync(process.execPath, [...tsc, "publish.mts"], { cwd });
  for (const path of ["publish.cjs", "publish.mjs"]) {
    const { status, stdout, stderr } = spawnSync(process.execPath, [path], { cwd, encoding: "utf8" });
    assert.equal(status, 0, stderr);
    assert.equal(stdout, "");
    const [time, name, ...fields] = stderr.trim().split(" ");
    assert.equal(time, new Date(time).toISOString());
    assert.equal(name, "comment.posted");
    assert.ok(fields.some((field) => field.startsWith('code_location="' + path + ":")));
    for (const field of [
      'service="comments"',
      'component="publish"',
      "characters=128",
      "mentions=2",
      'user_id="U7"',
      'post_id="P42"',
      'comment_id="C9"',
    ]) {
      assert.ok(fields.includes(field), stderr);
    }
  }

  const peers = resolve(cwd, "node_modules/@opentelemetry");
  mkdirSync(peers, { recursive: true });
  symlinkSync(resolve("node_modules/otel-api-1-9"), resolve(peers, "api"), "junction");
  writeFileSync(
    resolve(cwd, "capture.mts"),
    `
import { OpenTelemetrySink, spanProcessor } from "@monotelemetry/node/opentelemetry";
import { createEmitter, type Emitter } from "@monotelemetry/node";
import { logStream } from "@monotelemetry/node/log";
import { wrapFetch } from "@monotelemetry/node/http";
import { inject } from "@monotelemetry/node/propagation";
const app: Emitter = createEmitter({ source: {}, sink: new OpenTelemetrySink({ getLogger: () => ({ emit() {} }) }) });
logStream(app).end();
wrapFetch();
inject();
await spanProcessor(app).shutdown();
type Scope = ReturnType<Emitter["scope"]>;
type ExcludesScope<T> = Scope extends T ? false : true;
const logRequiresEmitter: ExcludesScope<Parameters<typeof logStream>[0]> = true;
const spanRequiresEmitter: ExcludesScope<Parameters<typeof spanProcessor>[0]> = true;
await app.shutdown();
`,
  );
  execFileSync(process.execPath, [...tsc, "capture.mts"], { cwd });
  execFileSync(process.execPath, ["capture.mjs"], { cwd });
  if (process.env.MTEL_PACKAGE_DIR) {
    cpSync(resolve(cwd, tarball), resolve(process.env.MTEL_PACKAGE_DIR, tarball));
  }
});

test("independent installations share late initialization, context and emitter lifecycle", async (t) => {
  const first = installation(t);
  const second = installation(t);
  const lib = first("@monotelemetry/node");
  const mtel = second("@monotelemetry/node");
  const localWire = first("@monotelemetry/node/propagation");
  const wire = second("@monotelemetry/node/propagation");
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
    mtel.FilterSink.byEvent(output, () => true),
    lib.FilterSink.byName(output, () => false),
  );
  assert.throws(() => mtel.init("comments"), /sink/);
  assert.throws(() => mtel.init({ source: {} }), /sink/);
  const app = mtel.init("comments", sink);
  assert.throws(() => lib.init({ source: {}, sink }), /already initialized/);

  const other = [];
  const local = lib.createEmitter({
    source: {},
    sink: {
      emit(record) {
        other.push(record);
      },
    },
  });
  const traceparent = "00-" + "a".repeat(32) + "-" + "b".repeat(16) + "-01";
  await Promise.all([
    wire.receive({ baggage: "post_id=P1;tag", traceparent }).run(async () => {
      await Promise.resolve();
      assert.equal(localWire.inject().get("traceparent"), traceparent);
      assert.equal(localWire.inject().get("baggage"), "post_id=P1;tag");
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
  assert.deepEqual(events, [
    ["comment.posted", { post_id: "P1" }],
    ["after.scope", {}],
  ]);
  assert.equal(other.length, 1);
  assert.equal(other[0].name, "comment.queued");
  assert.deepEqual(other[0].context, { post_id: "P2" });
  await local.run(async () => {
    app.event("explicit.default");
    await lib.flush();
    await mtel.shutdown();
    app.event("closed");
    await app.shutdown();
    lib.event("still.local");
  });
  mtel.event("default.closed");
  assert.deepEqual(
    events.map(([name]) => name),
    ["comment.posted", "after.scope", "explicit.default"],
  );
  assert.deepEqual(
    other.map(({ name }) => name),
    ["comment.queued", "still.local"],
  );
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
  const sdk = mtel.createEmitter({
    source: { service: "worker" },
    sink: {
      emit(r) {
        records.push(r);
      },
    },
  });
  const provider = new TracerProvider({ spanProcessors: [spanProcessor(sdk)] });
  t.after(() => provider.shutdown());
  const span = provider.getTracer("jobs").startSpan("deliver");
  span.addEvent("comment.sent");
  span.end();
  assert.deepEqual(
    records.map((record) => record.name),
    ["span", "comment.sent"],
  );
  for (const record of records) {
    assert.equal(record.context.trace_id, span.spanContext().traceId);
    assert.equal(record.context.span_id, span.spanContext().spanId);
  }
});
