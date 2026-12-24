import { reporting } from "./context.js";
import type { Body, Event, Fields, Value } from "./index.js";

export interface OtlpOptions {
  endpoint: string;
  headers?: Fields;
  batchSize?: number;
  intervalMs?: number;
  timeoutMs?: number;
}

let otel: typeof import("@opentelemetry/api") | undefined;
try {
  otel = require("@opentelemetry/api");
} catch (error) {
  if ((error as NodeJS.ErrnoException).code !== "MODULE_NOT_FOUND") throw error;
}

const resourceNames = new Map([
  ["service", "service.name"],
  ["version", "service.version"],
  ["instance_id", "service.instance.id"],
  ["env", "deployment.environment.name"],
  ["region", "cloud.region"],
]);

function encode(value: Value): object {
  if (value == null) return {};
  if (typeof value === "string") return { stringValue: value };
  if (typeof value === "boolean") return { boolValue: value };
  if (typeof value === "number") {
    return Number.isSafeInteger(value) ? { intValue: String(value) } : { doubleValue: value };
  }
  if (Array.isArray(value)) return { arrayValue: { values: value.map(encode) } };
  return { kvlistValue: { values: attributes(value as Body) } };
}

function attributes(fields: Body) {
  const entries = [];
  for (const [key, value] of Object.entries(fields)) {
    if (value !== undefined) entries.push({ key, value: encode(value) });
  }
  return entries;
}

export interface TraceContext {
  traceId: string;
  spanId: string;
  traceFlags: number;
}

export function traceContext(
  span: TraceContext | undefined = otel?.trace.getActiveSpan()?.spanContext(),
) {
  if (!span || !otel?.isSpanContextValid(span)) return;
  const flags = span.traceFlags;
  if (!Number.isInteger(flags) || flags < 0 || flags > 255) return;
  return span;
}

export type NativeLogger = "pino" | "winston";

const pinoLevels = new Map([
  [10, "trace"],
  [20, "debug"],
  [30, "info"],
  [40, "warn"],
  [50, "error"],
  [60, "fatal"],
]);

const pinoCustomSeverities = [2, 3, 4, 6, 7, 8, 10, 11, 12, 14, 15, 16, 18, 19, 20, 22, 23, 24];

const severities = new Map([
  ["trace", 1],
  ["debug", 5],
  ["info", 9],
  ["warn", 13],
  ["error", 17],
  ["fatal", 21],
]);

const winstonLevels = new Map([
  ["silly", 1],
  ["input", 2],
  ["prompt", 4],
  ["verbose", 6],
  ["http", 7],
  ["data", 10],
  ["notice", 10],
  ["help", 11],
  ["warning", 13],
  ["crit", 21],
  ["alert", 22],
  ["emerg", 23],
]);

function logFields(logger: NativeLogger, body: Body) {
  const message = logger === "pino" ? body.msg : body.message;
  const { level } = body;
  let severityText = typeof level === "string" ? level : undefined;
  if (logger === "pino" && typeof level === "number") severityText = pinoLevels.get(level);
  const label = severityText?.toLowerCase();
  let severityNumber = label ? severities.get(label) : undefined;
  if (logger === "winston" && label) {
    severityNumber ??= winstonLevels.get(label);
  } else if (logger === "pino" && typeof level === "number" && !severityText) {
    const count = pinoCustomSeverities.length;
    const index = Math.floor(((level - 10) / 60) * count);
    severityNumber = pinoCustomSeverities[Math.max(0, Math.min(index, count - 1))];
  }
  return {
    severityText,
    severityNumber,
    body: message === undefined ? undefined : encode(message),
  };
}

function log(record: Event, span: TraceContext | undefined, logger?: NativeLogger) {
  const { source, context, body } = record;
  const subMillis = record.time.slice(23, -1);
  const location = source.location?.match(/^(.+):(\d+)$/);
  const fields: Record<string, Value> = {
    "mtel.body": body,
    "mtel.source": source,
    "mtel.context": context,
  };
  if (source.location) fields["code.file.path"] = location?.[1] ?? source.location;
  if (location) fields["code.line.number"] = Number(location[2]);
  return {
    eventName: record.name,
    ...(logger && logFields(logger, body)),
    ...(span && { traceId: span.traceId, spanId: span.spanId, flags: span.traceFlags }),
    timeUnixNano: String(BigInt(Date.parse(record.time)) * 1_000_000n + BigInt(subMillis)),
    attributes: attributes(fields),
  };
}

export function exporter(source: Fields, options: OtlpOptions) {
  const { endpoint, batchSize = 256, intervalMs = 1000, timeoutMs = 5000 } = options;
  const url = new URL(endpoint);
  if (url.pathname === "/") url.pathname = "/v1/logs";
  if (url.protocol !== "http:" && url.protocol !== "https:")
    throw new TypeError("Expected HTTP(S) OTLP endpoint");
  for (const n of [batchSize, intervalMs, timeoutMs]) {
    if (!Number.isSafeInteger(n) || n < 1)
      throw new RangeError("OTLP limits must be positive integers");
  }
  const resource = {
    attributes: Object.entries(source)
      .filter(([key]) => key !== "component" && key !== "location")
      .map(([key, value]) => {
        const alias = resourceNames.get(key);
        return { key: alias && !Object.hasOwn(source, alias) ? alias : key, value: encode(value) };
      }),
  };
  const headers = new Headers(options.headers);
  headers.set("content-type", "application/json");
  const queue: ReturnType<typeof log>[] = [];
  let pending: Promise<void> | undefined;
  let timer: NodeJS.Timeout | undefined;
  let failure: unknown;

  async function send(logRecords: typeof queue) {
    const scopeLogs = [{ scope: { name: "monotelemetry" }, logRecords }];
    const res = await fetch(url, {
      method: "POST",
      headers,
      body: JSON.stringify({ resourceLogs: [{ resource, scopeLogs }] }),
      redirect: "error",
      signal: AbortSignal.timeout(timeoutMs),
    });
    const text = await res.text();
    if (!res.ok) throw new Error(`OTLP returned HTTP ${res.status}`);
    const rejected = text && JSON.parse(text).partialSuccess?.rejectedLogRecords;
    if (Number(rejected) > 0) throw new Error(`OTLP rejected ${rejected} records`);
  }

  function start() {
    if (pending || !queue.length) return;
    clearTimeout(timer);
    timer = undefined;
    pending = reporting
      .run(true, send, queue.splice(0, batchSize))
      .catch((error) => {
        failure ??= error;
      })
      .finally(() => {
        pending = undefined;
        start();
      });
  }

  return {
    emit(record: Event, span: TraceContext | undefined, logger?: NativeLogger) {
      if (queue.length >= Math.max(2048, batchSize)) {
        failure ??= new Error("OTLP queue full");
        return;
      }
      queue.push(log(record, span, logger));
      if (pending) return;
      if (queue.length >= batchSize) start();
      else timer ??= setTimeout(start, intervalMs).unref();
    },
    async flush() {
      start();
      while (pending) await pending;
      if (failure) {
        const error = failure;
        failure = undefined;
        throw error;
      }
    },
  };
}
