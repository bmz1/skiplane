// With SKIPLANE_BENCH_OTEL=1, a real OpenTelemetry SDK (spans batched to a
// no-op exporter, metrics collected in memory) measures instrumentation cost.
import { pathToFileURL } from "node:url";
import { context, propagation } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import { MeterProvider, MetricReader } from "@opentelemetry/sdk-metrics";
import {
  BasicTracerProvider,
  BatchSpanProcessor,
  type SpanExporter,
} from "@opentelemetry/sdk-trace-base";

class Reader extends MetricReader {
  protected async onForceFlush(): Promise<void> {}
  protected async onShutdown(): Promise<void> {}
}

const discard: SpanExporter = {
  export: (_spans, done) => done({ code: 0 }),
  shutdown: async () => {},
};

export async function benchTelemetry(
  src: string,
): Promise<Record<string, unknown>> {
  if (process.env.SKIPLANE_BENCH_OTEL !== "1") {
    return {};
  }
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  const { openTelemetry } = await import(pathToFileURL(`${src}/otel.ts`).href);
  return {
    telemetry: openTelemetry({
      tracerProvider: new BasicTracerProvider({
        spanProcessors: [
          new BatchSpanProcessor(discard, { maxQueueSize: 100_000 }),
        ],
      }),
      meterProvider: new MeterProvider({ readers: [new Reader()] }),
    }),
  };
}
