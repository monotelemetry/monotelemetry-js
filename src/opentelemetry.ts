/**
 * Export events as OpenTelemetry logs or capture spans as events.
 * @packageDocumentation
 */

import { isDeepStrictEqual } from "node:util";
import { type Context, ROOT_CONTEXT, trace } from "@opentelemetry/api";
import type { Resource } from "@opentelemetry/resources";
import { levelNames } from "./adapters.js";
import type { Body, Event, Sink, Source, Value } from "./index.js";
import { delivery } from "./runtime.js";
import { prepare } from "./sinks.js";
import { traceContext, tracingSuppressed, withoutTracing, withSpanIds } from "./trace.js";
import { ContextWrapper } from "./trace-id.js";

export { spanProcessor } from "./spans.js";

/** Fill missing context.trace_id and context.span_id unless either conflicts with the active span. */
export class SpanContextSink extends ContextWrapper {
  /**
   * Wrap a sink to copy the active span’s IDs at delivery.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * import { SpanContextSink } from "@monotelemetry/node/opentelemetry";
   * const sink = new SpanContextSink(new mtel.TerminalSink());
   * ```
   */
  constructor(sink: Sink) {
    super(sink);
  }

  override [prepare](name: string) {
    const target = super[prepare](name);
    if (!target) return;
    return { emit: (record: Event) => delivery.run(withoutTracing, () => target.emit(record)) };
  }

  protected enrich(record: Event) {
    if (spanSummary(record) || typeof record.source.trace_flags === "number") return record;
    const span = traceContext();
    if (!span) return record;
    const context = withSpanIds(record.context, span);
    return context === record.context ? record : { ...record, context };
  }
}

interface LoggerProvider {
  getLogger(
    name: string,
    version?: string,
    options?: { schemaUrl?: string },
  ): {
    emit(record: unknown): void;
  };
}

interface LogRecordProcessor {
  onEmit(record: unknown, context?: Context): void;
  forceFlush(): Promise<void>;
  shutdown(): Promise<void>;
}

const resourceNames = new Map([
  ["service", "service.name"],
  ["service_version", "service.version"],
  ["service_instance_id", "service.instance.id"],
  ["environment", "deployment.environment.name"],
  ["cloud_region", "cloud.region"],
  ["cloud_availability_zone", "cloud.availability_zone"],
  ["host", "host.name"],
  ["processId", "process.pid"],
  ["process_id", "process.pid"],
  ["k8s_cluster", "k8s.cluster.name"],
  ["k8s_namespace", "k8s.namespace.name"],
  ["k8s_pod", "k8s.pod.name"],
  ["k8s_container", "k8s.container.name"],
  ["serviceNamespace", "service.namespace"],
  ["containerName", "container.name"],
]);

const customSeverities = [2, 3, 4, 6, 7, 8, 10, 11, 12, 14, 15, 16, 18, 19, 20, 22, 23, 24];

const severities = new Map([
  ["trace", 1],
  ["debug", 5],
  ["info", 9],
  ["warn", 13],
  ["error", 17],
  ["fatal", 21],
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

function logFields(body: Record<string, Value>) {
  const { level, message } = body;
  const severityText =
    typeof level === "string" ? level : typeof level === "number" ? levelNames.get(level) : undefined;
  let severityNumber = severityText ? severities.get(severityText.toLowerCase()) : undefined;
  if (typeof level === "number" && !severityText) {
    const count = customSeverities.length;
    const index = Math.floor(((level - 10) / 60) * count);
    severityNumber = customSeverities[Math.max(0, Math.min(index, count - 1))];
  }
  if (severityNumber !== undefined) delete body.level;
  if (typeof message === "string") delete body.message;
  return {
    severityText: severityNumber === undefined ? undefined : severityText,
    severityNumber,
    body: typeof message === "string" ? message : undefined,
  };
}

function resourceValue(name: string, value: unknown) {
  if (name === "process.pid") {
    if (typeof value === "string" && /^\d+$/.test(value)) value = Number(value);
    return typeof value === "number" && Number.isSafeInteger(value) && value > 0 ? value : undefined;
  }
  if (typeof value !== "string" || !value.trim()) return;
  if (name === "service.name" && /^unknown_service(?::|$)/.test(value)) return;
  return value;
}

function spanSummary(record: Event) {
  return (
    record.name === "span" &&
    typeof record.body.span_name === "string" &&
    typeof record.body.kind === "string"
  );
}

function object(value: Value): value is Body {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

function resourceAttributes(source: Source, detected?: Body) {
  const fields: Record<string, unknown> = { ...detected };
  for (const [key, name] of resourceNames) {
    const value =
      resourceValue(name, fields[name]) ??
      resourceValue(name, source[name]) ??
      resourceValue(name, source[key]);
    if (value !== undefined) fields[name] = value;
    else if (name === "process.pid") delete fields[name];
  }
  return fields;
}

/** Export MonoTelemetry events as OpenTelemetry logs. */
export class OpenTelemetrySink implements Sink {
  private resource?: Resource;

  /**
   * Use an existing provider and its resource. The caller owns provider shutdown.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * import { LoggerProvider } from "@opentelemetry/sdk-logs";
   * import { OpenTelemetrySink } from "@monotelemetry/node/opentelemetry";
   * const provider = new LoggerProvider({ processors: [] });
   * const sink = new OpenTelemetrySink(provider);
   * const app = mtel.createEmitter({ source: {}, sink });
   * app.event("file.indexed");
   * await app.shutdown();
   * await provider.shutdown();
   * ```
   */
  constructor(private readonly provider: LoggerProvider) {}

  /**
   * Build resources from source fields and delegate delivery to the supplied processor.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * import { InMemoryLogRecordExporter, SimpleLogRecordProcessor } from "@opentelemetry/sdk-logs";
   * import { OpenTelemetrySink } from "@monotelemetry/node/opentelemetry";
   * const exporter = new InMemoryLogRecordExporter();
   * const processor = new SimpleLogRecordProcessor({ exporter });
   * const sink = OpenTelemetrySink.fromProcessor(processor);
   * const app = mtel.createEmitter({ source: { service: "uploads" }, sink });
   * app.event("file.indexed");
   * await app.shutdown();
   * await processor.shutdown();
   * ```
   */
  static fromProcessor(processor: LogRecordProcessor) {
    const { resourceFromAttributes } =
      require("@opentelemetry/resources") as typeof import("@opentelemetry/resources");
    const { LoggerProvider: SdkLoggerProvider } =
      require("@opentelemetry/sdk-logs") as typeof import("@opentelemetry/sdk-logs");
    let last: OpenTelemetrySink | undefined;
    const flush = () => processor.forceFlush();
    return {
      /**
       * Ask the supplied processor to finish pending writes.
       *
       * @example
       * ```ts
       * import { InMemoryLogRecordExporter, SimpleLogRecordProcessor } from "@opentelemetry/sdk-logs";
       * import { OpenTelemetrySink } from "@monotelemetry/node/opentelemetry";
       * const exporter = new InMemoryLogRecordExporter();
       * const processor = new SimpleLogRecordProcessor({ exporter });
       * const sink = OpenTelemetrySink.fromProcessor(processor);
       * await sink.flush();
       * await processor.shutdown();
       * ```
       */
      flush,
      /**
       * Flush pending records. Shut down the caller-owned processor separately.
       *
       * @example
       * ```ts
       * import { InMemoryLogRecordExporter, SimpleLogRecordProcessor } from "@opentelemetry/sdk-logs";
       * import { OpenTelemetrySink } from "@monotelemetry/node/opentelemetry";
       * const exporter = new InMemoryLogRecordExporter();
       * const processor = new SimpleLogRecordProcessor({ exporter });
       * const sink = OpenTelemetrySink.fromProcessor(processor);
       * await sink.shutdown();
       * await processor.shutdown();
       * ```
       */
      shutdown: flush,
      /**
       * Deliver a log with a resource derived from this event’s source.
       *
       * @example
       * ```ts
       * import { InMemoryLogRecordExporter, SimpleLogRecordProcessor } from "@opentelemetry/sdk-logs";
       * import { OpenTelemetrySink } from "@monotelemetry/node/opentelemetry";
       * const exporter = new InMemoryLogRecordExporter();
       * const processor = new SimpleLogRecordProcessor({ exporter });
       * const sink = OpenTelemetrySink.fromProcessor(processor);
       * const record = {
       *   time: new Date().toISOString(), name: "file.uploaded",
       *   body: { size_bytes: 4096 }, source: { service: "uploads" }, context: { file_id: "F42" },
       * };
       * sink.emit(record);
       * await processor.shutdown();
       * ```
       */
      emit(record: Event) {
        const captured = spanSummary(record) || typeof record.source.trace_flags === "number";
        const detected = captured && object(record.source.resource) ? record.source.resource : undefined;
        const schemaUrl =
          captured && typeof record.source.resource_schema_url === "string"
            ? record.source.resource_schema_url
            : undefined;
        const attributes = resourceAttributes(record.source, detected);
        if (
          !last?.resource ||
          last.resource.schemaUrl !== schemaUrl ||
          !isDeepStrictEqual(last.resource.attributes, attributes)
        ) {
          const resource = resourceFromAttributes(attributes, { schemaUrl: schemaUrl });
          const provider = new SdkLoggerProvider({ resource, processors: [processor] });
          last = new OpenTelemetrySink(provider);
          last.resource = resource;
        }
        last.emit(record);
      },
    };
  }

  /**
   * Convert one complete event to a log record for the configured provider.
   *
   * @example
   * ```ts
   * import { LoggerProvider } from "@opentelemetry/sdk-logs";
   * import { OpenTelemetrySink } from "@monotelemetry/node/opentelemetry";
   * const provider = new LoggerProvider({ processors: [] });
   * const sink = new OpenTelemetrySink(provider);
   * const record = {
   *   time: new Date().toISOString(), name: "file.uploaded",
   *   body: { size_bytes: 4096 }, source: { service: "uploads" }, context: { file_id: "F42" },
   * };
   * sink.emit(record);
   * await provider.shutdown();
   * ```
   */
  emit(record: Event) {
    if (tracingSuppressed()) return;
    const summary = spanSummary(record);
    const event = !summary && typeof record.source.trace_flags === "number";
    const captured = summary || event;
    const local = { ...record.source };
    const flags = summary ? record.body.trace_flags : local.trace_flags;
    const { trace_id: traceId, span_id: spanId } = record.context;
    const span = !captured
      ? traceContext()
      : typeof flags === "number" && traceId && spanId
        ? traceContext({ traceId, spanId, traceFlags: flags })
        : undefined;
    if (event && span) delete local.trace_flags;
    const component = local.component;
    const useComponent =
      captured || Object.hasOwn(record.body, "level") || Object.hasOwn(record.body, "message");
    const scopeName = useComponent && typeof component === "string" && component ? component : undefined;
    const scope =
      captured && scopeName
        ? {
            name: scopeName,
            version: typeof local.scope_version === "string" ? local.scope_version : undefined,
            schemaUrl: typeof local.scope_schema_url === "string" ? local.scope_schema_url : undefined,
            attributes: object(local.scope_attributes) ? local.scope_attributes : undefined,
          }
        : undefined;
    if (scope?.version !== undefined) delete local.scope_version;
    if (scope?.schemaUrl !== undefined) delete local.scope_schema_url;
    if (scope?.attributes) delete local.scope_attributes;
    const logger = this.provider.getLogger(scopeName ?? "monotelemetry", scope?.version, scope);
    const ctx = span ? trace.setSpanContext(ROOT_CONTEXT, span) : ROOT_CONTEXT;
    if (this.resource) {
      if (captured && object(local.resource)) delete local.resource;
      if (captured && typeof local.resource_schema_url === "string") delete local.resource_schema_url;
      for (const [key, name] of resourceNames) {
        const value = this.resource.attributes[name];
        if (value === undefined) continue;
        if (resourceValue(name, local[name]) === value) delete local[name];
        if (resourceValue(name, local[key]) === value) delete local[key];
      }
    }
    const body = { ...record.body };
    const context = { ...record.context };
    if (span && context.trace_id === span.traceId) delete context.trace_id;
    if (span && context.span_id === span.spanId) delete context.span_id;
    if (scopeName && local.component === scopeName) delete local.component;
    const fields: Record<string, Value> = Object.create(null);
    const log = logFields(body);
    const key = local.error_field;
    const error = (key === "error" || key === "err") && Object.hasOwn(body, key) ? body[key] : undefined;
    if (key === "error" || key === "err") delete local.error_field;
    if (typeof key === "string" && error && typeof error === "object" && !Array.isArray(error)) {
      const { name, message, stack, ...rest } = error as Record<string, Value>;
      if (typeof name === "string") fields["exception.type"] = name;
      else if (name !== undefined) rest.name = name;
      if (typeof message === "string") fields["exception.message"] = message;
      else if (message !== undefined) rest.message = message;
      if (typeof stack === "string") fields["exception.stacktrace"] = stack;
      else if (stack !== undefined) rest.stack = stack;
      if (Object.keys(rest).length) body[key] = rest;
      else delete body[key];
    }
    const nested = body.attributes;
    if (event || (summary && nested && typeof nested === "object" && !Array.isArray(nested))) {
      if (event && typeof local.dropped_attributes_count === "number") {
        fields.dropped_attributes_count = local.dropped_attributes_count;
        delete local.dropped_attributes_count;
      }
      const attributes = event ? body : { ...(nested as Body) };
      for (const [key, value] of Object.entries(attributes)) {
        if (
          !key ||
          key === "source" ||
          key === "body" ||
          key === "context" ||
          key === "body.attributes" ||
          (!event && key.startsWith("body.") && Object.hasOwn(body, key.slice(5))) ||
          (key.startsWith("source.") && Object.hasOwn(local, key.slice(7))) ||
          (key.startsWith("context.") && Object.hasOwn(record.context, key.slice(8))) ||
          Object.hasOwn(fields, key)
        )
          continue;
        fields[key] = value;
        delete attributes[key];
      }
      if (!event) {
        if (Object.keys(attributes).length) body.attributes = attributes;
        else delete body.attributes;
        if (span && body.trace_flags === span.traceFlags) delete body.trace_flags;
      }
    }
    const location = typeof local.code_location === "string" && local.code_location.match(/^(.+):(\d+)$/);
    if (location) {
      const file = location[1]!;
      const line = Number(location[2]);
      if (file.trim() && !/:\d*$/.test(file) && Number.isSafeInteger(line) && line > 0) {
        if (!Object.hasOwn(fields, "code.file.path")) fields["code.file.path"] = file;
        if (!Object.hasOwn(fields, "code.line.number")) fields["code.line.number"] = line;
        if (fields["code.file.path"] === file && fields["code.line.number"] === line)
          delete local.code_location;
      }
    }
    for (const [key, value] of Object.entries(body)) {
      if (!Object.hasOwn(fields, "body." + key)) fields["body." + key] = value;
    }
    for (const [key, value] of Object.entries(local)) fields["source." + key] = value;
    for (const [key, value] of Object.entries(context)) fields["context." + key] = value;
    const ms = Date.parse(record.time);
    const fraction = /\.(\d+)/.exec(record.time)?.[1] ?? "";
    const ns = Number(fraction.slice(0, 9).padEnd(9, "0"));
    logger.emit({
      eventName: record.name,
      timestamp: [Math.floor(ms / 1000), ns],
      context: ctx,
      attributes: fields,
      ...log,
      body: log.body ?? record.name,
    });
  }
}
