import assert from "node:assert/strict";
import { createWriteStream } from "node:fs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Writable } from "node:stream";
import { finished } from "node:stream/promises";
import { test } from "node:test";
import * as mtel from "@monotelemetry/node";
import { captureDiagnostics } from "./diagnostics.mjs";

test("JSON lines preserve context and order across stream backpressure", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "mtel-json-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, "events.jsonl");
  const stream = createWriteStream(path, { highWaterMark: 1 });
  const sink = new mtel.JSONSink(stream);
  const app = mtel.createEmitter({ source: { service: "uploads", workers: 4 }, sink });
  app.event("worker.started");
  await app.flush();
  const first = JSON.parse(await readFile(path, "utf8"));
  assert.deepEqual(first.body, {});
  assert.deepEqual(first.context, {});
  for (let i = 0; i < 1000; i++) {
    const details = [null, false, "图\n" + i];
    app.scope({ file_id: String(i) }).run(() => mtel.event("file.uploaded", { file_id: "local", details }));
    details.pop();
  }
  await app.shutdown();
  assert.equal(stream.writable, true);
  assert.equal(stream.listenerCount("error"), 0);
  stream.end();
  await finished(stream);
  const lines = (await readFile(path, "utf8")).split("\n");
  assert.equal(lines.pop(), "");
  assert.equal(lines.length, 1001);
  for (const [i, line] of lines.slice(1).entries()) {
    const event = JSON.parse(line);
    assert.deepEqual(Object.keys(event).sort(), ["body", "context", "name", "source", "time"]);
    assert.equal(event.name, "file.uploaded");
    assert.deepEqual(event.context, { file_id: String(i) });
    assert.deepEqual(event.body, { file_id: "local", details: [null, false, "图\n" + i] });
    assert.equal(event.source.service, "uploads");
    assert.equal(event.source.workers, 4);
  }
});

test("JSON write errors are isolated and do not remove application listeners", async (t) => {
  const diagnostics = captureDiagnostics(t);
  const events = [];
  const stream = new Writable({
    write(chunk, encoding, callback) {
      mtel.event("recursive.write");
      setImmediate(() => callback(new Error("private reason")));
    },
  });
  const onError = () => {};
  stream.on("error", onError);
  const json = new mtel.JSONSink(stream);
  const sink = new mtel.MultiSink(json, {
    emit(event) {
      events.push(event);
    },
  });
  const app = mtel.createEmitter({ source: {}, sink });
  await app.run(async () => {
    app.event("file.uploaded", { label: "private field" });
    await app.flush();
    app.event("file.indexed");
    await app.shutdown();
  });
  assert.deepEqual(
    events.map((event) => event.name),
    ["file.uploaded", "file.indexed"],
  );
  assert.deepEqual(stream.listeners("error"), [onError]);
  assert.equal(diagnostics().match(/JSONSink batch write failed/g)?.length, 1);
  assert.doesNotMatch(diagnostics(), /private/);
});

test("a failed write stays isolated through delayed stream destruction", async (t) => {
  const diagnostics = captureDiagnostics(t);
  for (const emitError of [true, false]) {
    let finishDestroy;
    const stream = new Writable({
      write(_chunk, _encoding, callback) {
        callback(Object.assign(new Error("private driver message"), { code: "ENOSPC" }));
      },
      destroy(error, callback) {
        finishDestroy = () => callback(emitError ? error : null);
      },
    });
    const closed = new Promise((resolve) => stream.once("close", resolve));
    const app = mtel.createEmitter({ source: {}, sink: new mtel.JSONSink(stream) });
    app.event("file.uploaded");
    await app.shutdown();
    finishDestroy();
    await closed;
    assert.equal(stream.listenerCount("error"), 0);
    assert.equal(stream.listenerCount("close"), 0);
  }
  assert.match(diagnostics(), /JSONSink batch write failed \(no space left on device\)/);
  assert.doesNotMatch(diagnostics(), /private/);
});

test("direct and wrapped JSON sinks keep valid fields when a sibling cannot be encoded", async () => {
  for (const wrapped of [false, true]) {
    let output = "";
    const json = new mtel.JSONSink(
      new Writable({
        write(chunk, _, done) {
          output += chunk;
          done();
        },
      }),
    );
    const sink = wrapped ? new mtel.MultiSink(json, { emit() {} }) : json;
    const cycle = {};
    cycle.self = cycle;
    const app = mtel.createEmitter({ source: { service: "files", bad: cycle }, sink });
    const token = { toJSON: (key) => (key === "token" ? "masked" : "private") };
    app.event("saved", { ok: true, details: { bad: cycle }, token });
    await app.shutdown();
    const row = JSON.parse(output);
    assert.deepEqual(row.body, { ok: true, details: null, token: "masked" });
    assert.equal(row.source.bad, null);
    assert.equal(row.source.service, "files");
  }
});
