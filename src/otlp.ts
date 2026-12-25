import {
  createContextKey,
  isSpanContextValid,
  ROOT_CONTEXT,
  trace,
  type SpanContext,
} from "@opentelemetry/api";
import { ExportResultCode } from "@opentelemetry/core";
import { getSharedConfigurationDefaults } from "@opentelemetry/otlp-exporter-base";
import {
  createOtlpHttpExportDelegate,
  httpAgentFactoryFromOptions,
} from "@opentelemetry/otlp-exporter-base/node-http";
import { JsonLogsSerializer, LogsExporterMetricsHelper } from "@opentelemetry/otlp-transformer";
import { resourceFromAttributes, type Resource } from "@opentelemetry/resources";
import {
  BatchLogRecordProcessor,
  LoggerProvider,
  type LogRecordProcessor,
} from "@opentelemetry/sdk-logs";
import { trace as activeTrace } from "otel-api-1-9";
import { deliver } from "./context.js";
import type { Body, Event, Fields, Source, Value } from "./index.js";

export interface OtlpOptions {
  endpoint: string;
  headers?: Fields;
  batchSize?: number;
  intervalMs?: number;
  timeoutMs?: number;
}

const resourceNames = new Map([
  ["service", "service.name"],
  ["version", "service.version"],
  ["instanceId", "service.instance.id"],
  ["instance_id", "service.instance.id"],
  ["env", "deployment.environment.name"],
  ["region", "cloud.region"],
  ["zone", "cloud.availability_zone"],
  ["host", "host.name"],
  ["processId", "process.pid"],
  ["process_id", "process.pid"],
  ["cluster", "k8s.cluster.name"],
  ["namespace", "k8s.namespace.name"],
  ["pod", "k8s.pod.name"],
  ["container", "k8s.container.name"],
  ["serviceNamespace", "service.namespace"],
  ["containerName", "container.name"],
]);

export type TraceContext = SpanContext;

export function traceContext(
  span: SpanContext | undefined = activeTrace.getActiveSpan()?.spanContext(),
) {
  if (!span || !isSpanContextValid(span)) return;
  const flags = span.traceFlags;
  if (!Number.isInteger(flags) || flags < 0 || flags > 255) return;
  return span;
}

type NativeLogger = "pino" | "winston";

interface Scope {
  name: string;
  version?: string;
  schemaUrl?: string;
  attributes?: Record<string, unknown>;
}

export interface NativeRecord {
  logger?: NativeLogger;
  hasError?: boolean;
  scope: Scope;
  resource?: Resource;
  attributes: Body;
  droppedAttributesCount?: number;
}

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

function logFields(body: Record<string, Value>, logger: NativeLogger) {
  const { level, message } = body;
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
  if (severityNumber !== undefined || severityText !== undefined) delete body.level;
  if (message != null) delete body.message;
  return {
    severityText,
    severityNumber,
    body: message,
  };
}

function resourceValue(name: string, value: unknown) {
  if (name === "process.pid") {
    if (typeof value === "string" && /^\d+$/.test(value)) value = Number(value);
    return typeof value === "number" && Number.isSafeInteger(value) && value > 0
      ? value
      : undefined;
  }
  if (typeof value !== "string" || !value.trim()) return;
  if (name === "service.name" && /^unknown_service(?::|$)/.test(value)) return;
  return value;
}

function resourceAttributes(source: Source, detected?: Resource) {
  const fields = { ...detected?.attributes };
  for (const [key, name] of resourceNames) {
    const alias = key === "env" && source[key] === "prod" ? "production" : source[key];
    const value =
      resourceValue(name, fields[name]) ??
      resourceValue(name, source[name]) ??
      resourceValue(name, alias);
    if (value !== undefined) fields[name] = value;
    else if (name === "process.pid") delete fields[name];
  }
  return fields;
}

const dropped = createContextKey("monotelemetry.droppedAttributesCount");

export function exporter(source: Source, options: OtlpOptions) {
  const { endpoint, batchSize = 256, intervalMs = 1000, timeoutMs = 5000 } = options;
  const url = new URL(endpoint);
  if (url.pathname === "/") url.pathname = "/v1/logs";
  if (url.protocol !== "http:" && url.protocol !== "https:")
    throw new TypeError("Expected HTTP(S) OTLP endpoint");
  for (const n of [batchSize, intervalMs, timeoutMs]) {
    if (!Number.isSafeInteger(n) || n < 1)
      throw new RangeError("OTLP limits must be positive integers");
  }
  let failure: Error | undefined;
  const headers = new Headers(options.headers);
  headers.set("content-type", "application/json");
  const transport = createOtlpHttpExportDelegate(
    {
      ...getSharedConfigurationDefaults(),
      url: url.href,
      headers: async () => Object.fromEntries(headers),
      timeoutMillis: timeoutMs,
      agentFactory: httpAgentFactoryFromOptions({ keepAlive: true }),
    },
    {
      serializeRequest: JsonLogsSerializer.serializeRequest,
      deserializeResponse(data) {
        const response = JsonLogsSerializer.deserializeResponse(data);
        const rejected = Number(response.partialSuccess?.rejectedLogRecords);
        if (rejected > 0) failure ??= new Error(`OTLP rejected ${rejected} records`);
        return response;
      },
    },
    "otlp_http_json_log_exporter",
    LogsExporterMetricsHelper,
    undefined,
  );
  const batch = new BatchLogRecordProcessor({
    maxQueueSize: Math.max(2048, batchSize),
    maxExportBatchSize: batchSize,
    scheduledDelayMillis: intervalMs,
    exportTimeoutMillis: timeoutMs,
    exporter: {
      export(records, done) {
        deliver(() => {
          for (const record of records) {
            const local = record.attributes.source as Record<string, Value>;
            const attributes = record.resource.attributes;
            for (const [key, name] of resourceNames) {
              const value = attributes[name];
              if (value === undefined) continue;
              if (resourceValue(name, local[name]) === value) delete local[name];
              const alias = key === "env" && local[key] === "prod" ? "production" : local[key];
              if (resourceValue(name, alias) === value) delete local[key];
            }
          }
          transport.export(records, (result) => {
            if (result.code === ExportResultCode.FAILED) {
              failure ??= result.error ?? new Error("OTLP export failed");
            }
            done(result);
          });
        });
      },
      forceFlush: () => transport.forceFlush(),
      shutdown: () => transport.shutdown(),
    },
  });
  const processor: LogRecordProcessor = {
    onEmit(log, ctx) {
      const count = ctx?.getValue(dropped);
      if (typeof count === "number") {
        Object.defineProperty(log, "droppedAttributesCount", {
          value: log.droppedAttributesCount + count,
        });
      }
      batch.onEmit(log);
    },
    forceFlush: () => batch.forceFlush(),
    shutdown: () => batch.shutdown(),
  };
  const resource = resourceFromAttributes(resourceAttributes(source));
  const config = { processors: [processor], logRecordLimits: { attributeCountLimit: Infinity } };
  const base = new LoggerProvider({ resource, ...config });
  const providers = new WeakMap<Resource, LoggerProvider>();
  let runtime: { processId: Value; host: Value; provider: LoggerProvider } | undefined;
  let pending = Promise.resolve();

  function finish(close: boolean) {
    const result = pending.then(async () => {
      if (close) await base.shutdown();
      else await batch.forceFlush();
      if (failure) {
        const error = failure;
        failure = undefined;
        throw error;
      }
    });
    pending = result.catch(() => {});
    return result;
  }

  return {
    emit(record: Event, span: TraceContext | undefined, native?: NativeRecord) {
      const detected = native?.resource;
      let provider = base;
      if (detected) {
        let existing = providers.get(detected);
        if (!existing) {
          const mapped = detected.asyncAttributesPending
            ? resource.merge(detected)
            : resourceFromAttributes(resourceAttributes(source, detected), {
                schemaUrl: detected.schemaUrl,
              });
          existing = new LoggerProvider({ resource: mapped, ...config });
          providers.set(detected, existing);
        }
        provider = existing;
      } else if (
        record.source.processId !== source.processId ||
        record.source.host !== source.host
      ) {
        const { processId, host } = record.source;
        if (!runtime || runtime.processId !== processId || runtime.host !== host) {
          const resource = resourceFromAttributes(resourceAttributes(record.source));
          runtime = { processId, host, provider: new LoggerProvider({ resource, ...config }) };
        }
        provider = runtime.provider;
      }
      const scope = native?.scope;
      const logger = provider.getLogger(scope?.name ?? "monotelemetry", scope?.version, scope);
      let ctx = span ? trace.setSpanContext(ROOT_CONTEXT, span) : ROOT_CONTEXT;
      if (native?.droppedAttributesCount)
        ctx = ctx.setValue(dropped, native.droppedAttributesCount);
      const body = { ...record.body };
      const local = { ...record.source };
      const context = { ...record.context };
      if (span && context.traceId === span.traceId) delete context.traceId;
      if (span && context.spanId === span.spanId) delete context.spanId;
      if (scope?.name && local.component === scope.name) delete local.component;
      const fields: Record<string, Value> = {
        body,
        source: local,
        context,
      };
      const log = native?.logger ? logFields(body, native.logger) : undefined;
      if (native?.hasError) {
        const { name, message, stack, ...rest } = body.error as Record<string, Value>;
        fields["exception.type"] = name;
        fields["exception.message"] = message;
        if (typeof stack === "string") fields["exception.stacktrace"] = stack;
        else if (stack !== undefined) rest.stack = stack;
        if (Object.keys(rest).length) body.error = rest;
        else delete body.error;
      }
      if (native && !native.logger) {
        const event = native.attributes === record.body;
        const attributes = event ? body : { ...native.attributes };
        for (const [key, value] of Object.entries(attributes)) {
          if (!key || Object.hasOwn(fields, key)) continue;
          fields[key] = value;
          delete attributes[key];
        }
        if (!event) {
          if (Object.keys(attributes).length) body.attributes = attributes;
          else delete body.attributes;
          if (span && body.traceFlags === span.traceFlags) delete body.traceFlags;
          if (body.droppedAttributesCount === native.droppedAttributesCount)
            delete body.droppedAttributesCount;
        }
      }
      const location = typeof local.location === "string" && local.location.match(/^(.+):(\d+)$/);
      if (location) {
        const file = location[1]!;
        const line = Number(location[2]);
        if (file.trim() && !/:\d*$/.test(file) && Number.isSafeInteger(line) && line > 0) {
          fields["code.file.path"] ??= file;
          fields["code.line.number"] ??= line;
          if (fields["code.file.path"] === file && fields["code.line.number"] === line)
            delete local.location;
        }
      }
      const ms = Date.parse(record.time);
      const ns = (ms % 1000) * 1_000_000 + Number(record.time.slice(23, -1));
      logger.emit({
        eventName: record.name,
        timestamp: [Math.floor(ms / 1000), ns],
        context: ctx,
        attributes: fields,
        ...log,
        body: log?.body ?? record.name,
      });
    },
    flush: () => finish(false),
    shutdown: () => finish(true),
  };
}
