import { cpSync, mkdirSync, mkdtempSync, rmSync, symlinkSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { resolve } from "node:path";

export function installation(t, peers = {}) {
  const root = mkdtempSync(resolve(tmpdir(), "monotelemetry-copy-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const modules = resolve(root, "node_modules");
  const sdk = resolve(modules, "@monotelemetry/node");
  cpSync("dist", resolve(sdk, "dist"), { recursive: true });
  cpSync("package.json", resolve(sdk, "package.json"));
  for (const [name, source] of Object.entries(peers)) {
    mkdirSync(resolve(modules, "@opentelemetry"), { recursive: true });
    symlinkSync(resolve("node_modules", source), resolve(modules, "@opentelemetry", name), "junction");
  }
  return createRequire(resolve(root, "index.js"));
}
