/**
 * OpenTelemetry for Skiplane: `new Skiplane({ telemetry: openTelemetry() })`.
 *
 * `@opentelemetry/api` is an optional peer dependency. Only this entry point
 * imports it. Bring your own SDK (e.g. `@opentelemetry/sdk-node`): without a
 * registered provider every span and instrument is a no-op.
 */

import { createRequire } from "node:module";
import {
  type Attributes,
  type Context,
  type Counter,
  context,
  type Histogram,
  type Link,
  type Meter,
  type MeterProvider,
  metrics,
  propagation,
  ROOT_CONTEXT,
  type Span,
  SpanKind,
  SpanStatusCode,
  type TextMapPropagator,
  type Tracer,
  type TracerProvider,
  trace,
  type UpDownCounter,
} from "@opentelemetry/api";

import type {
  EnqueueInfo,
  ProducerScope,
  SkiplaneTelemetry,
  StepInfo,
  TelemetryResult,
  TelemetryScope,
  TraceCarrier,
} from "./telemetry.js";
import type { Job } from "./types.js";
import type { WorkflowRun } from "./workflow-types.js";

export type {
  EnqueueInfo,
  ProducerScope,
  SkiplaneTelemetry,
  StepInfo,
  TelemetryAttributes,
  TelemetryOutcome,
  TelemetryResult,
  TelemetryScope,
  TraceCarrier,
} from "./telemetry.js";

export interface OpenTelemetryOptions {
  /** Default: the global provider (`trace.getTracerProvider()`). */
  tracerProvider?: TracerProvider;
  /**
   * Default: the global provider, looked up when Skiplane first records a
   * measurement, so start your SDK before the first enqueue or worker.
   */
  meterProvider?: MeterProvider;
  /** Default: the global propagator (W3C trace context and baggage with the Node SDK). */
  propagator?: TextMapPropagator;
  /** Record spans and store trace context with each job. Default `true`. */
  traces?: boolean;
  /** Record metrics. Default `true`. */
  metrics?: boolean;
  /**
   * Start each job attempt and workflow turn in a new trace that links to
   * the span that enqueued it, instead of as that span's child. Use it when
   * long retry chains or workflows that run for days make one trace
   * unwieldy. Default `false`.
   */
  links?: boolean;
}

const NAME = "skiplane";
const VERSION: string = (() => {
  try {
    return (
      createRequire(import.meta.url)("../package.json") as {
        version: string;
      }
    ).version;
  } catch {
    return "unknown";
  }
})();

/** Seconds; queue work spans milliseconds to minutes. */
const DURATION_BUCKETS = [
  0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120,
  300, 600,
];

interface Instruments {
  enqueued: Counter;
  jobDuration: Histogram;
  jobWait: Histogram;
  jobsActive: UpDownCounter;
  workflowsStarted: Counter;
  turnDuration: Histogram;
  turnsActive: UpDownCounter;
  stepDuration: Histogram;
}

function createInstruments(meter: Meter): Instruments {
  const seconds = (name: string, description: string) =>
    meter.createHistogram(name, {
      description,
      unit: "s",
      advice: { explicitBucketBoundaries: DURATION_BUCKETS },
    });
  return {
    enqueued: meter.createCounter("skiplane.job.enqueued", {
      description: "Jobs inserted (deduplicated enqueues are not counted).",
      unit: "{job}",
    }),
    jobDuration: seconds(
      "skiplane.job.duration",
      "One job attempt, from claim to its outcome being persisted.",
    ),
    jobWait: seconds(
      "skiplane.job.wait",
      "Time a job was runnable before a worker claimed it (database clock).",
    ),
    jobsActive: meter.createUpDownCounter("skiplane.job.active", {
      description: "Job attempts running in this process.",
      unit: "{job}",
    }),
    workflowsStarted: meter.createCounter("skiplane.workflow.started", {
      description:
        "Workflows inserted by start() or invokeWorkflow (deduplicated starts are not counted).",
      unit: "{workflow}",
    }),
    turnDuration: seconds(
      "skiplane.workflow.turn.duration",
      "One workflow turn (replay), from claim to being settled.",
    ),
    turnsActive: meter.createUpDownCounter("skiplane.workflow.turn.active", {
      description: "Workflow turns running in this process.",
      unit: "{turn}",
    }),
    stepDuration: seconds(
      "skiplane.workflow.step.duration",
      "One attempt of a ctx.step or ctx.transaction that executed (replayed steps are not measured).",
    ),
  };
}

const NOOP_SCOPE: ProducerScope = {
  carrier: null,
  run: (fn) => fn(),
  end: () => {},
};

/**
 * Traces and metrics for Skiplane.
 *
 * Spans: `enqueue <kind>` / `start <workflow>` (producer) around inserts,
 * `process <kind>` (consumer) around each job attempt, `run <workflow>`
 * (consumer) around each workflow turn, and `step <key>` around each
 * executed step attempt. Handlers run with their span active, so your own
 * spans (and auto-instrumented fetch, pg, …) nest under them. Trace context
 * is stored with each job and workflow, so the consumer span continues the
 * trace that enqueued it.
 *
 * Metrics: `skiplane.job.enqueued`, `skiplane.job.duration`,
 * `skiplane.job.wait`, `skiplane.job.active`, `skiplane.workflow.started`,
 * `skiplane.workflow.turn.duration`, `skiplane.workflow.turn.active`,
 * `skiplane.workflow.step.duration`.
 *
 * Payloads, inputs and step outputs are never recorded.
 */
export function openTelemetry(
  options: OpenTelemetryOptions = {},
): SkiplaneTelemetry {
  const traces = options.traces ?? true;
  const recordMetrics = options.metrics ?? true;
  const links = options.links ?? false;
  const tracer: Tracer | undefined = traces
    ? (options.tracerProvider ?? trace.getTracerProvider()).getTracer(
        NAME,
        VERSION,
      )
    : undefined;
  let instruments: Instruments | undefined;
  const meters = (): Instruments | undefined => {
    if (!recordMetrics) {
      return undefined;
    }
    instruments ??= createInstruments(
      (options.meterProvider ?? metrics.getMeterProvider()).getMeter(
        NAME,
        VERSION,
      ),
    );
    return instruments;
  };

  const inject = (ctx: Context): TraceCarrier | null => {
    const carrier: TraceCarrier = {};
    if (options.propagator) {
      options.propagator.inject(ctx, carrier, {
        set: (c, k, v) => {
          c[k] = v;
        },
      });
    } else {
      propagation.inject(ctx, carrier);
    }
    return Object.keys(carrier).length > 0 ? carrier : null;
  };

  const extract = (carrier: TraceCarrier | null): Context => {
    if (!carrier) {
      return ROOT_CONTEXT;
    }
    return options.propagator
      ? options.propagator.extract(ROOT_CONTEXT, carrier, {
          get: (c, k) => c[k],
          keys: (c) => Object.keys(c),
        })
      : propagation.extract(ROOT_CONTEXT, carrier);
  };

  /** The consumer's parent context (and link) for a stored carrier. */
  const consumerParent = (
    carrier: TraceCarrier | null,
  ): { parent: Context; links?: Link[] } => {
    const producer = extract(carrier);
    if (!links) {
      return { parent: producer };
    }
    const spanContext = trace.getSpanContext(producer);
    return {
      // Keep baggage, drop the producer span.
      parent: trace.deleteSpan(producer),
      links: spanContext ? [{ context: spanContext }] : undefined,
    };
  };

  const scope = (
    span: Span | undefined,
    ctx: Context,
    onEnd: (result: TelemetryResult, seconds: number) => void,
  ): TelemetryScope => {
    const startedAt = performance.now();
    let ended = false;
    return {
      run: (fn) => (span ? context.with(ctx, fn) : fn()),
      end: (result) => {
        if (ended) {
          return;
        }
        ended = true;
        onEnd(result, (performance.now() - startedAt) / 1000);
        if (span) {
          endSpan(span, result);
        }
      },
    };
  };

  return {
    enqueue(info: EnqueueInfo): ProducerScope {
      const isJob = info.type === "job";
      const m = meters();
      if (!tracer && !m) {
        return NOOP_SCOPE;
      }
      const attributes: Attributes = {
        "messaging.system": NAME,
        "messaging.operation.type": "send",
        "messaging.operation.name": info.operation,
        "messaging.destination.name": info.name,
        [isJob ? "skiplane.job.kind" : "skiplane.workflow.name"]: info.name,
      };
      if (info.count !== 1) {
        attributes["messaging.batch.message_count"] = info.count;
      }
      const parent = context.active();
      const span = tracer?.startSpan(
        `${isJob ? "enqueue" : "start"} ${info.name}`,
        { kind: SpanKind.PRODUCER, attributes },
        parent,
      );
      const ctx = span ? trace.setSpan(parent, span) : parent;
      const inner = scope(span, ctx, (result) => {
        if (!m || result.outcome !== "completed") {
          return;
        }
        if (isJob) {
          m.enqueued.add(result.count ?? info.count, {
            "skiplane.job.kind": info.name,
          });
        } else {
          m.workflowsStarted.add(info.count, {
            "skiplane.workflow.name": info.name,
          });
        }
      });
      return { ...inner, carrier: span ? inject(ctx) : null };
    },

    processJob(job: Job, carrier: TraceCarrier | null): TelemetryScope {
      const m = meters();
      const kind = { "skiplane.job.kind": job.kind };
      let span: Span | undefined;
      let ctx = ROOT_CONTEXT;
      if (tracer) {
        const { parent, links: spanLinks } = consumerParent(carrier);
        span = tracer.startSpan(
          `process ${job.kind}`,
          {
            kind: SpanKind.CONSUMER,
            links: spanLinks,
            attributes: {
              "messaging.system": NAME,
              "messaging.operation.type": "process",
              "messaging.operation.name": "process",
              "messaging.destination.name": job.kind,
              "messaging.message.id": job.id,
              "skiplane.job.kind": job.kind,
              "skiplane.job.id": job.id,
              "skiplane.job.attempt": job.attempts,
              "skiplane.job.max_attempts": job.maxAttempts,
              "skiplane.job.priority": job.priority,
            },
          },
          parent,
        );
        ctx = trace.setSpan(parent, span);
      }
      if (m) {
        m.jobsActive.add(1, kind);
        if (job.startedAt) {
          m.jobWait.record(
            Math.max(
              0,
              (job.startedAt.getTime() - job.availableAt.getTime()) / 1000,
            ),
            kind,
          );
        }
      }
      return scope(span, ctx, (result, seconds) => {
        if (!m) {
          return;
        }
        m.jobsActive.add(-1, kind);
        m.jobDuration.record(seconds, {
          ...kind,
          "skiplane.outcome": result.outcome,
          ...errorType(result),
        });
      });
    },

    runWorkflowTurn(
      run: WorkflowRun,
      carrier: TraceCarrier | null,
    ): TelemetryScope {
      const m = meters();
      const name = { "skiplane.workflow.name": run.name };
      let span: Span | undefined;
      let ctx = ROOT_CONTEXT;
      if (tracer) {
        const { parent, links: spanLinks } = consumerParent(carrier);
        span = tracer.startSpan(
          `run ${run.name}`,
          {
            kind: SpanKind.CONSUMER,
            links: spanLinks,
            attributes: {
              "messaging.system": NAME,
              "messaging.operation.type": "process",
              "messaging.operation.name": "run",
              "messaging.destination.name": run.name,
              "messaging.message.id": run.id,
              "skiplane.workflow.name": run.name,
              "skiplane.workflow.id": run.id,
              "skiplane.workflow.turn": run.turns,
              "skiplane.workflow.attempt": run.attempts,
              ...(run.parentId
                ? { "skiplane.workflow.parent_id": run.parentId }
                : {}),
            },
          },
          parent,
        );
        ctx = trace.setSpan(parent, span);
      }
      m?.turnsActive.add(1, name);
      return scope(span, ctx, (result, seconds) => {
        if (!m) {
          return;
        }
        m.turnsActive.add(-1, name);
        m.turnDuration.record(seconds, {
          ...name,
          "skiplane.outcome": result.outcome,
          ...errorType(result),
        });
      });
    },

    runStep(info: StepInfo): TelemetryScope {
      const m = meters();
      let span: Span | undefined;
      let ctx = context.active();
      if (tracer) {
        span = tracer.startSpan(
          `${info.kind} ${info.key}`,
          {
            kind: SpanKind.INTERNAL,
            attributes: {
              "skiplane.workflow.name": info.workflow.name,
              "skiplane.workflow.id": info.workflow.id,
              "skiplane.workflow.step.key": info.key,
              "skiplane.workflow.step.kind": info.kind,
              "skiplane.workflow.step.attempt": info.attempt,
            },
          },
          ctx,
        );
        ctx = trace.setSpan(ctx, span);
      }
      return scope(span, ctx, (result, seconds) => {
        // Step keys are often per-item (`sync:${id}`): keep them off metrics.
        m?.stepDuration.record(seconds, {
          "skiplane.workflow.name": info.workflow.name,
          "skiplane.workflow.step.kind": info.kind,
          "skiplane.outcome": result.outcome,
          ...errorType(result),
        });
      });
    },
  };
}

function errorType(result: TelemetryResult): Attributes {
  if (result.error === undefined) {
    return result.outcome === "lease_lost"
      ? { "error.type": "lease_lost" }
      : {};
  }
  const error = result.error;
  return {
    "error.type":
      error instanceof Error ? error.name || error.constructor.name : "_OTHER",
  };
}

function endSpan(span: Span, result: TelemetryResult): void {
  span.setAttribute("skiplane.outcome", result.outcome);
  if (result.attributes) {
    span.setAttributes(result.attributes as Attributes);
  }
  const error = result.error;
  if (error !== undefined) {
    span.setAttributes(errorType(result));
    if (error instanceof Error) {
      span.recordException(error);
    } else {
      span.recordException(String(error));
    }
    span.setStatus({
      code: SpanStatusCode.ERROR,
      message: error instanceof Error ? error.message : String(error),
    });
  } else if (result.outcome === "lease_lost") {
    span.setAttributes(errorType(result));
    span.setStatus({
      code: SpanStatusCode.ERROR,
      message:
        "Lease lost: another worker owns it now; the result was discarded.",
    });
  }
  span.end();
}
