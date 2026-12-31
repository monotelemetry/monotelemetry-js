import { writeSync } from "node:fs";
import { performance } from "node:perf_hooks";

const recent = new Map<string, number>();

function reason(error: unknown): string {
  if (!(error instanceof Error)) return "";
  const code = "code" in error ? error.code : undefined;
  if (code === "ETIMEDOUT" || error.name === "TimeoutError") return "timed out";
  if (code === "ENOSPC") return "no space left on device";
  if (code === "ECONNREFUSED") return "connection refused";
  if (code === "ENOTFOUND") return "host not found";
  const status = "httpStatus" in error ? error.httpStatus : undefined;
  if (typeof status === "number" && Number.isInteger(status) && status >= 400 && status < 600) {
    return `HTTP ${status}`;
  }
  return error instanceof TypeError ? "invalid value" : "";
}

export function warn(message: string, error?: unknown, batchSize?: number): void {
  try {
    const detail = reason(error);
    if (detail) message += ` (${detail})`;
    const now = performance.now();
    if (now < (recent.get(message) ?? 0)) return;
    if (recent.size >= 64) recent.delete(recent.keys().next().value!);
    recent.set(message, now + 60_000);
    if (batchSize !== undefined) message += ` [batch size: ${batchSize}]`;
    writeSync(2, `MonoTelemetry: ${message}\n`);
  } catch {}
}
