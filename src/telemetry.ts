import type { Job } from "./types.js";
import type { WorkflowRun, WorkflowStepKind } from "./workflow-types.js";

/**
 * Propagation headers stored with a job or workflow (W3C `traceparent`,
 * `tracestate`, `baggage`, … whatever the configured propagator writes).
 */
export type TraceCarrier = Record<string, string>;

export type TelemetryAttributes = Record<
  string,
  string | number | boolean | readonly string[]
>;

/** How an operation ended. */
export type TelemetryOutcome =
  /** Job or workflow finished, step checkpointed, row inserted. */
  | "completed"
  /** `enqueue`/`start` matched an active `dedupeKey`: nothing was inserted. */
  | "deduplicated"
  /** Failed; another attempt is scheduled. */
  | "retry"
  /** Failed for good. */
  | "failed"
  /** Workflow turn parked on a sleep, signal, child or long step backoff. */
  | "suspended"
  | "cancelled"
  /** Worker shutdown handed it back without counting an attempt. */
  | "interrupted"
  /** Another worker owns it now; the result was discarded. */
  | "lease_lost";

export interface TelemetryResult {
  outcome: TelemetryOutcome;
  /**
   * Rows actually inserted, when an enqueue inserted fewer than
   * `EnqueueInfo.count` (some items of a batch were deduplicated).
   */
  count?: number;
  error?: unknown;
  attributes?: TelemetryAttributes;
}

/** One traced operation. `end` is called exactly once. */
export interface TelemetryScope {
  /** Runs `fn` with this operation as the active context. */
  run<T>(fn: () => T): T;
  end(result: TelemetryResult): void;
}

export interface ProducerScope extends TelemetryScope {
  /** Stored with every row this operation inserts; null stores nothing. */
  readonly carrier: TraceCarrier | null;
}

export interface EnqueueInfo {
  type: "job" | "workflow";
  /** Job kind or workflow name. */
  name: string;
  operation:
    | "enqueue"
    | "enqueueMany"
    | "enqueueBatch"
    | "triggerSchedule"
    | "start"
    | "invokeWorkflow"
    | "invokeJob";
  /** Rows inserted by this call. */
  count: number;
}

export interface StepInfo {
  workflow: WorkflowRun;
  key: string;
  kind: Extract<WorkflowStepKind, "step" | "transaction">;
  attempt: number;
}

/**
 * Hooks Skiplane calls around enqueues, handlers and workflow steps.
 * `openTelemetry()` from `skiplane/otel` implements it; nothing else in
 * Skiplane depends on OpenTelemetry. Without `telemetry`, none of this runs
 * and no trace context is stored.
 */
export interface SkiplaneTelemetry {
  enqueue(info: EnqueueInfo): ProducerScope;
  /** Around one attempt of a job: decoding, the handler and its settlement. */
  processJob(job: Job, carrier: TraceCarrier | null): TelemetryScope;
  /** Around one turn (replay) of a workflow, until it is settled. */
  runWorkflowTurn(
    run: WorkflowRun,
    carrier: TraceCarrier | null,
  ): TelemetryScope;
  /** Around one attempt of a `ctx.step` or `ctx.transaction` that executes. */
  runStep(info: StepInfo): TelemetryScope;
}
