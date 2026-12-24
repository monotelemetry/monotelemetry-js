import { strict as assert } from "node:assert";
import { execFileSync } from "node:child_process";
import { cpSync, mkdtempSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { test } from "node:test";
import { TracerProvider } from "@opentelemetry/sdk-trace";

test("packaged CommonJS and TypeScript ESM consumers emit identical comment records", (t) => {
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
      "--offline",
      "--no-audit",
      "--no-fund",
      "--no-package-lock",
      "./" + tarball,
    ],
    { cwd },
  );
  const mtel = createRequire(resolve(cwd, "package.json"))("monotelemetry");
  const records = [];
  const sdk = mtel.createEmitter({ source: { service: "worker" }, sink: (r) => records.push(r) });
  const provider = new TracerProvider({ spanProcessors: [sdk.spanProcessor()] });
  t.after(() => provider.shutdown());
  const span = provider.getTracer("jobs").startSpan("deliver");
  span.addEvent("comment.sent");
  span.end();
  assert.equal(records.length, 3);
  for (const record of records) {
    assert.equal(record.context.traceId, span.spanContext().traceId);
    assert.equal(record.context.spanId, span.spanContext().spanId);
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
    assert.equal(event.source.location.split(":")[0], path);
    assert.deepEqual(event.body, { characters: 128, mentions: 2 });
    assert.deepEqual(event.context, { user_id: "U7", post_id: "P42", comment_id: "C9" });
  }
});
