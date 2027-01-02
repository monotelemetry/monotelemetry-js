/**
 * Export events as OpenTelemetry logs or capture spans as events.
 * @packageDocumentation
 */

import { isDeepStrictEqual } from "node:util";
import { type Context, ROOT_CONTEXT, type SpanContext, trace } from "@opentelemetry/api";
import type { Resource } from "@opentelemetry/resources";
import { levelNames } from "./adapters.js";
import type { Body, Event, Sink, Source, Value } from "./index.js";
import { delivery } from "./runtime.js";
import { prepare, Wrapper } from "./sinks.js";
import { spanSummary, traceContext, tracingSuppressed, withoutTracing, withSpanIds } from "./trace.js";

export { type RecordedSpan, type SpanProcessor, spanProcessor } from "./spans.js";

/** Fill missing context.trace_id and context.span_id unless either conflicts with the active span. */
export class SpanContextSink extends Wrapper {
  /**
   * Copy the active span’s IDs without changing tracing of database writes.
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

  /** @internal */
  override [prepare](name: string) {
    const target = super[prepare](name);
    if (!target) return;
    return { emit: (record: Event) => target.emit(this.#enrich(record)) };
  }

  #enrich(record: Event) {
    if (spanSummary(record)) return record;
    const span = traceContext();
    if (!span) return record;
    const context = withSpanIds(record.context, span);
    return context === record.context ? record : { ...record, context };
  }
}

/** Suppress OpenTelemetry tracing of database writes without adding span IDs.
 * Requires `@opentelemetry/core` and an active context manager. Other outputs are unaffected.
 */
export class SuppressTracingSink extends Wrapper {
  /**
   * Wrap a database sink. Compose with SpanContextSink to also copy the active IDs.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * import { SuppressTracingSink } from "@monotelemetry/node/opentelemetry";
   * import { PostgresSink } from "@monotelemetry/node/postgres";
   * import type { Pool } from "pg";
   * async function record(pool: Pool) {
   *   const output = new SuppressTracingSink(new PostgresSink(pool));
   *   const app = mtel.createEmitter({ source: { service: "uploads" }, sink: output });
   *   app.event("file.uploaded");
   *   await app.shutdown();
   * }
   * ```
   */
  constructor(sink: Sink) {
    super(sink);
  }

  /** @internal */
  override [prepare](name: string) {
    const target = super[prepare](name);
    if (!target) return;
    return { emit: (record: Event) => delivery.run(withoutTracing, () => target.emit(record)) };
  }
}

/** @inline */
interface LoggerProvider {
  getLogger(
    name: string,
    version?: string,
    options?: { schemaUrl?: string },
  ): {
    emit(record: unknown): void;
  };
}

/** @inline */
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
  const severityNumber = severityText ? severities.get(severityText.toLowerCase()) : undefined;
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

/**
 * Export MonoTelemetry events as OpenTelemetry logs. A valid pair of context IDs takes precedence
 * over the active span. Partial or invalid IDs stay as attributes without a trace link.
 */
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
   * Build resources from source fields using `@opentelemetry/resources` and `@opentelemetry/sdk-logs`.
   * Both flush and shutdown call processor.forceFlush(). The caller shuts down the processor.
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
  static fromProcessor(
    processor: LogRecordProcessor,
  ): Sink & { flush(): Promise<void>; shutdown(): Promise<void> } {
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
        const summary = spanSummary(record);
        const detected = summary && object(record.source.resource) ? record.source.resource : undefined;
        const schemaUrl =
          summary && typeof record.source.resource_schema_url === "string"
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
    const local = { ...record.source };
    const body = { ...record.body };
    const { trace_id: traceId, span_id: spanId } = record.context;
    const active = summary ? undefined : traceContext();
    let span: SpanContext | undefined;
    if (traceId === undefined && spanId === undefined) {
      span = active;
    } else if (
      typeof traceId === "string" &&
      typeof spanId === "string" &&
      /^[0-9a-f]{32}$/.test(traceId) &&
      /^[0-9a-f]{16}$/.test(spanId)
    ) {
      const matching = active?.traceId === traceId && active.spanId === spanId;
      const flags = summary ? body.trace_flags : undefined;
      const valid = typeof flags === "number" && Number.isInteger(flags) && flags >= 0 && flags <= 255;
      span = matching ? active : traceContext({ traceId, spanId, traceFlags: valid ? flags : 0 });
      if (span && valid) delete body.trace_flags;
    }
    const component = local.component;
    const useComponent =
      summary || Object.hasOwn(record.body, "level") || Object.hasOwn(record.body, "message");
    const scopeName = useComponent && typeof component === "string" && component ? component : undefined;
    const scope =
      summary && scopeName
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
      if (summary && object(local.resource)) delete local.resource;
      if (summary && typeof local.resource_schema_url === "string") delete local.resource_schema_url;
      for (const [key, name] of resourceNames) {
        const value = this.resource.attributes[name];
        if (value === undefined) continue;
        if (resourceValue(name, local[name]) === value) delete local[name];
        if (resourceValue(name, local[key]) === value) delete local[key];
      }
    }
    const context = { ...record.context };
    if (span && context.trace_id === span.traceId) delete context.trace_id;
    if (span && context.span_id === span.spanId) delete context.span_id;
    if (scopeName && local.component === scopeName) delete local.component;
    const fields: Record<string, Value> = Object.create(null);
    const log = logFields(body);
    for (const key of ["error", "err"]) {
      const error = body[key];
      if (!error || typeof error !== "object" || Array.isArray(error)) continue;
      const { name, message, stack, ...rest } = error as Record<string, Value>;
      if (typeof name !== "string" || typeof message !== "string" || typeof stack !== "string") continue;
      fields["exception.type"] = name;
      fields["exception.message"] = message;
      fields["exception.stacktrace"] = stack;
      if (Object.keys(rest).length) body[key] = rest;
      else delete body[key];
      break;
    }
    const nested = body.attributes;
    if (summary && object(nested)) {
      const attributes = { ...nested };
      for (const [key, value] of Object.entries(attributes)) {
        if (
          !key ||
          key === "source" ||
          key === "body" ||
          key === "context" ||
          key === "body.attributes" ||
          (key.startsWith("body.") && Object.hasOwn(body, key.slice(5))) ||
          (key.startsWith("source.") && Object.hasOwn(local, key.slice(7))) ||
          (key.startsWith("context.") && Object.hasOwn(record.context, key.slice(8))) ||
          Object.hasOwn(fields, key)
        )
          continue;
        fields[key] = value;
        delete attributes[key];
      }
      if (Object.keys(attributes).length) body.attributes = attributes;
      else delete body.attributes;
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
