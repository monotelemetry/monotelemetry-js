import { writeSync } from "node:fs";
import { performance } from "node:perf_hooks";

const recent = new Map<string, number>();

function reason(error: unknown): string {
  if (!(error instanceof Error)) return "";
  const code = "code" in error ? error.code : undefined;
  if (code === "ETIMEDOUT" || error.name === "TimeoutError") return "timed out";
  if (code === "ECONNREFUSED") return "connection refused";
  if (code === "ENOTFOUND") return "host not found";
  if (code === "40001") return "serialization failure after retries, SQLSTATE 40001";
  if (code === "40P01") return "deadlock after retries, SQLSTATE 40P01";
  if (code === "42501") return "permission denied";
  if (code === "42703") return "column does not exist";
  if (
    code === "42P01" ||
    (typeof error.message === "string" &&
      error.message.startsWith("Catalog Error: Table with name ") &&
      error.message.includes("does not exist"))
  ) {
    return "table does not exist";
  }
  const status = "httpStatus" in error ? error.httpStatus : undefined;
  if (typeof status === "number" && Number.isInteger(status) && status >= 400 && status < 600) {
    return `HTTP ${status}`;
  }
  if (error.message === "PostgreSQL did not insert the full batch") return "unexpected row count";
  if (error.message === "BigQuery row too large") return "row too large";
  if (error.name === "PartialFailureError") return "some rows were rejected";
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
