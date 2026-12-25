import { OTLPLogExporter } from "@opentelemetry/exporter-logs-otlp-http";
import { BatchLogRecordProcessor } from "@opentelemetry/sdk-logs";
import { OpenTelemetrySink } from "@monotelemetry/node/opentelemetry";

export function collectorSink(t, endpoint, { headers, batchSize = 512 } = {}) {
  const exporter = new OTLPLogExporter({ url: endpoint + "/v1/logs", headers });
  const processor = new BatchLogRecordProcessor({
    exporter,
    maxExportBatchSize: batchSize,
    scheduledDelayMillis: 60000,
  });
  t.after(() => processor.shutdown());
  return { sink: OpenTelemetrySink.fromProcessor(processor), flush: () => processor.forceFlush() };
}
