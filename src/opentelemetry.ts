/**
 * Export events as OpenTelemetry logs or capture spans as events.
 * @packageDocumentation
 */

import { isDeepStrictEqual } from "node:util";
import { ROOT_CONTEXT, trace, type Context } from "@opentelemetry/api";
import type { Resource } from "@opentelemetry/resources";
import { pinoLevels, type NativeLogger, type NativeRecord } from "./adapters.js";
import { reporting } from "./runtime.js";
import { ContextWrapper } from "./trace-id.js";
import { currentSpan, suppressDeliveryTracing, withSpanIds } from "./trace.js";
import type { Event, Sink, Source, Value } from "./index.js";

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
    suppressDeliveryTracing();
  }

  protected enrich(record: Event) {
    const span = currentSpan();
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

function logFields(body: Record<string, Value>, logger: NativeLogger, nativeLevel?: string) {
  const level = nativeLevel ?? body.level;
  const key = logger === "pino" ? "msg" : "message";
  const message = body[key];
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
  if (body.level === level && (severityNumber !== undefined || severityText !== undefined)) delete body.level;
  if (message != null) delete body[key];
  return {
    severityText,
    severityNumber,
    body: message,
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

function resourceAttributes(source: Source, detected?: NativeRecord["resource"]) {
  const fields = { ...detected?.attributes };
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
  constructor(private readonly provider: LoggerProvider) {
    suppressDeliveryTracing();
  }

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
    suppressDeliveryTracing();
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
        const detected = reporting.getStore()?.native?.resource;
        const attributes = resourceAttributes(record.source, detected);
        if (
          !last?.resource ||
          last.resource.schemaUrl !== detected?.schemaUrl ||
          !isDeepStrictEqual(last.resource.attributes, attributes)
        ) {
          const resource = resourceFromAttributes(attributes, { schemaUrl: detected?.schemaUrl });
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
    const native = reporting.getStore()?.native;
    const span = currentSpan();
    const scope = native?.scope;
    const logger = this.provider.getLogger(scope?.name ?? "monotelemetry", scope?.version, scope);
    const ctx = span ? trace.setSpanContext(ROOT_CONTEXT, span) : ROOT_CONTEXT;
    const local = { ...record.source };
    if (this.resource) {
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
    if (scope?.name && local.component === scope.name) delete local.component;
    const fields: Record<string, Value> = Object.create(null);
    const log = native?.logger ? logFields(body, native.logger, native.level) : undefined;
    if (native?.exception) {
      const key = typeof native.exception === "string" ? native.exception : undefined;
      const error = key ? body[key] : native.exception;
      const { name, message, stack, ...rest } = error as Record<string, Value>;
      if (native.logger === "pino" && typeof rest.type === "string") {
        fields["exception.type"] = rest.type;
        delete rest.type;
        rest.name = name;
      } else {
        fields["exception.type"] = name;
      }
      fields["exception.message"] = message;
      if (typeof stack === "string") fields["exception.stacktrace"] = stack;
      else if (stack !== undefined) rest.stack = stack;
      if (key) {
        if (Object.keys(rest).length) body[key] = rest;
        else delete body[key];
      }
    }
    if (native && !native.logger) {
      if (native.event && native.droppedAttributesCount)
        fields.dropped_attributes_count = native.droppedAttributesCount;
      const event = native.event;
      const attributes = event ? body : { ...native.attributes };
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
    const ns = (ms % 1000) * 1_000_000 + Number(record.time.slice(23, -1));
    logger.emit({
      eventName: record.name,
      timestamp: [Math.floor(ms / 1000), ns],
      context: ctx,
      attributes: fields,
      ...log,
      body: log?.body ?? record.name,
    });
  }
}
