import { performance } from "node:perf_hooks";
import type { PoolClient } from "pg";

import { isJobResult } from "../define-job.js";
import {
  DuplicateStepKeyError,
  JobFailedError,
  JobTimeoutError,
  LeaseLostError,
  StepOutputError,
  WorkflowCancelledError,
  WorkflowStepError,
} from "../errors.js";
import type {
  SkiplaneTelemetry,
  TelemetryResult,
  TraceCarrier,
} from "../telemetry.js";
import type { Backoff, FailResult, RetryResult } from "../types.js";
import type {
  AnyWorkflowDefinition,
  SignalWaitResult,
  StepContext,
  StepControl,
  StepOptions,
  WorkflowContext,
  WorkflowRun,
  WorkflowStepKind,
} from "../workflow-types.js";
import type { Lease } from "./pg-store.js";
import {
  type ClaimedWorkflowRow,
  type Fenced,
  PgWorkflowStore,
  type StepRow,
} from "./pg-workflow-store.js";
import { clampInt, MAX_INT4, MAX_TIMER_MS, serializeError } from "./sql.js";
import { type StandardSchemaV1, validatePayload } from "./standard-schema.js";
import { traced } from "./traced.js";

export interface WorkflowEvents {
  /** First turn of a workflow started. */
  workflowStarted: { workflow: WorkflowRun };
  /** A turn parked the workflow until `wakeAt` (null: until a signal or child). */
  workflowSuspended: {
    workflow: WorkflowRun;
    wakeAt: Date | null;
    waitingOn: string[];
  };
  workflowStepCompleted: {
    workflow: WorkflowRun;
    stepKey: string;
    kind: WorkflowStepKind;
    durationMs: number;
  };
  workflowStepFailed: {
    workflow: WorkflowRun;
    stepKey: string;
    kind: WorkflowStepKind;
    error: unknown;
    willRetry: boolean;
  };
  workflowCompleted: { workflow: WorkflowRun; durationMs: number };
  workflowFailed: {
    workflow: WorkflowRun;
    error: unknown;
    willRetry: boolean;
    /** False when the stored input could not be decoded by the schema. */
    inputDecoded: boolean;
  };
  workflowCancelled: { workflow: WorkflowRun };
  workflowStalled: { workflow: WorkflowRun; willRetry: boolean };
  error: { error: unknown };
}

/** The slice of an emitter the runner needs (a `SafeEmitter` of any superset of `WorkflowEvents`). */
export interface WorkflowEmitter {
  emit<K extends keyof WorkflowEvents>(
    event: K,
    payload: WorkflowEvents[K],
  ): void;
}

export interface WorkflowRunnerConfig {
  store: PgWorkflowStore;
  definitions: ReadonlyMap<string, AnyWorkflowDefinition>;
  defaultBackoff: Backoff;
  defaultMaxAttempts: number;
  events: WorkflowEmitter;
  telemetry?: SkiplaneTelemetry;
}

export interface WorkflowEntry {
  lease: Lease;
  abort: AbortController;
}

const DEFAULT_STEP_ATTEMPTS = 3;
const DEFAULT_INLINE_RETRY_MS = 1_000;
export const MAX_STEP_OUTPUT_BYTES = 256 * 1024;

type OpResult<T> = { type: "value"; value: T } | { type: "wait" };

type Outcome =
  | { type: "returned"; value: unknown }
  | { type: "threw"; error: unknown }
  | { type: "suspend" };

/** Carries `fail()` / `retry()` out of a `ctx.transaction` so it rolls back. */
class ControlSignal {
  public constructor(public readonly control: StepControl) {}
}

const never = <T>(): Promise<T> => new Promise<T>(() => {});

export function encodeStepOutput(value: unknown): string {
  let encoded: string | undefined;
  try {
    encoded = JSON.stringify(value ?? null);
  } catch (error) {
    throw new StepOutputError(
      `Step output is not JSON-serializable: ${error instanceof Error ? error.message : String(error)}`,
      { cause: error },
    );
  }
  if (encoded === undefined) {
    throw new StepOutputError("Step output is not JSON-serializable.");
  }
  if (Buffer.byteLength(encoded) > MAX_STEP_OUTPUT_BYTES) {
    throw new StepOutputError(
      `Step output is ${Buffer.byteLength(encoded)} bytes; the limit is ${MAX_STEP_OUTPUT_BYTES}. Store large data elsewhere and return a reference.`,
    );
  }
  return encoded;
}

async function decode<T>(
  value: unknown,
  schema: StandardSchemaV1<unknown, T> | undefined,
): Promise<T> {
  return schema ? validatePayload(schema, value) : (value as T);
}

/** Runs one turn of a claimed workflow and settles it. */
export class WorkflowRunner {
  public constructor(private readonly config: WorkflowRunnerConfig) {}

  public process(
    row: ClaimedWorkflowRow,
    entry: WorkflowEntry,
    workerSignal: AbortSignal,
  ): Promise<unknown> {
    const telemetry = this.config.telemetry;
    if (!telemetry) {
      return this.turn(row, entry, workerSignal);
    }
    const scope = telemetry.runWorkflowTurn(
      PgWorkflowStore.toRun(row),
      row.trace_context ?? null,
    );
    return scope
      .run(() => this.turn(row, entry, workerSignal))
      .then(
        (result) => scope.end(result),
        (error: unknown) => {
          scope.end({ outcome: "failed", error });
          throw error;
        },
      );
  }

  private async turn(
    row: ClaimedWorkflowRow,
    entry: WorkflowEntry,
    workerSignal: AbortSignal,
  ): Promise<TelemetryResult> {
    const { events, store } = this.config;
    const { lease, abort } = entry;
    const definition = this.config.definitions.get(row.name);
    const raw = PgWorkflowStore.toRun(row);
    if (!definition) {
      // Unreachable: claims are filtered by registered names.
      await store.requeue(lease);
      return { outcome: "interrupted" };
    }

    let run: WorkflowRun;
    try {
      run = definition.schema
        ? { ...raw, input: await validatePayload(definition.schema, raw.input) }
        : raw;
    } catch (error) {
      // An input that does not match the schema will never succeed.
      if (await store.failPermanent(lease, serializeError(error))) {
        events.emit("workflowFailed", {
          workflow: { ...raw, status: "failed" },
          error,
          willRetry: false,
          inputDecoded: false,
        });
        return { outcome: "failed", error };
      }
      return this.leaseLost(lease);
    }
    if (row.turns === 1) {
      events.emit("workflowStarted", { workflow: run });
    }

    const steps = await store.loadSteps(row.id);
    const turn = new Turn({
      definition,
      run,
      lease,
      abort,
      steps,
      dbNow: row.db_now,
      store,
      events,
      runner: this.config,
    });

    const turnTimeoutMs =
      definition.turnTimeoutMs !== undefined
        ? clampInt(
            "turnTimeoutMs",
            definition.turnTimeoutMs,
            0,
            0,
            MAX_TIMER_MS,
          )
        : undefined;
    const timer =
      turnTimeoutMs !== undefined
        ? setTimeout(
            () =>
              abort.abort(
                new JobTimeoutError(
                  `Workflow ${row.id} turn timed out after ${turnTimeoutMs}ms`,
                ),
              ),
            turnTimeoutMs,
          )
        : undefined;

    let outcome: Outcome;
    try {
      const handled = Promise.resolve()
        .then(() => definition.handler(run, turn.ctx))
        .then(
          (value): Outcome => ({ type: "returned", value }),
          (error: unknown): Outcome => ({ type: "threw", error }),
        );
      outcome = await Promise.race([
        handled,
        turn.quiescence.then((): Outcome => ({ type: "suspend" })),
      ]);
    } finally {
      turn.end();
      clearTimeout(timer);
    }
    const abortReason: unknown = abort.signal.aborted
      ? abort.signal.reason
      : undefined;

    if (outcome.type === "suspend") {
      const result = await store.suspend(lease, [...turn.waits]);
      switch (result.state) {
        case "lease_lost":
          return this.leaseLost(lease);
        case "cancelled":
          events.emit("workflowCancelled", {
            workflow: { ...run, status: "cancelled", finishedAt: new Date() },
          });
          return { outcome: "cancelled" };
        case "waiting":
          events.emit("workflowSuspended", {
            workflow: { ...run, status: "waiting", availableAt: result.wakeAt },
            wakeAt: result.wakeAt,
            waitingOn: [...turn.waits],
          });
          return suspended(turn.waits);
        case "queued":
          return suspended(turn.waits);
      }
    }

    if (abortReason instanceof LeaseLostError) {
      return this.leaseLost(lease);
    }
    if (abortReason instanceof WorkflowCancelledError) {
      if (await store.markCancelled(lease)) {
        events.emit("workflowCancelled", {
          workflow: { ...run, status: "cancelled", finishedAt: new Date() },
        });
        return { outcome: "cancelled" };
      }
      return this.leaseLost(lease);
    }
    // Interrupted by stop(): hand it back without counting a failed turn.
    if (
      workerSignal.aborted &&
      abort.signal.aborted &&
      !(abortReason instanceof JobTimeoutError)
    ) {
      if (!(await store.requeue(lease))) {
        return this.leaseLost(lease);
      }
      return { outcome: "interrupted" };
    }

    if (outcome.type === "returned") {
      const value = outcome.value;
      if (isJobResult(value)) {
        const error =
          value.type === "fail"
            ? new JobFailedError((value as FailResult).reason)
            : new JobFailedError(
                `retry(${(value as RetryResult).reason ?? ""}) is not supported in a workflow handler; retry inside ctx.step instead.`,
              );
        return this.failForGood(lease, run, error);
      }
      let encoded: string;
      try {
        if (definition.output) {
          await validatePayload(definition.output, value);
        }
        encoded = encodeStepOutput(value);
      } catch (error) {
        return this.failForGood(lease, run, error);
      }
      if (!(await store.complete(lease, encoded))) {
        return this.leaseLost(lease);
      }
      const finishedAt = new Date();
      events.emit("workflowCompleted", {
        workflow: {
          ...run,
          status: "completed",
          output: JSON.parse(encoded),
          finishedAt,
        },
        durationMs: finishedAt.getTime() - run.createdAt.getTime(),
      });
      return { outcome: "completed" };
    }

    const error =
      abortReason instanceof JobTimeoutError ? abortReason : outcome.error;
    const backoff = definition.backoff ?? this.config.defaultBackoff;
    const lastError = serializeError(error);
    const result = await store.failTurn(
      lease,
      lastError,
      Math.max(0, backoff(turn.progressed ? 1 : run.attempts + 1)),
      turn.progressed,
    );
    if (!result) {
      return this.leaseLost(lease);
    }
    events.emit("workflowFailed", {
      workflow: {
        ...run,
        status: result.state,
        lastError,
        finishedAt: result.state === "failed" ? new Date() : null,
      },
      error,
      willRetry: result.state === "queued",
      inputDecoded: true,
    });
    return { outcome: result.state === "queued" ? "retry" : "failed", error };
  }

  private async failForGood(
    lease: Lease,
    run: WorkflowRun,
    error: unknown,
  ): Promise<TelemetryResult> {
    const lastError = serializeError(error);
    if (!(await this.config.store.failPermanent(lease, lastError))) {
      return this.leaseLost(lease);
    }
    this.config.events.emit("workflowFailed", {
      workflow: { ...run, status: "failed", lastError, finishedAt: new Date() },
      error,
      willRetry: false,
      inputDecoded: true,
    });
    return { outcome: "failed", error };
  }

  private leaseLost(lease: Lease): TelemetryResult {
    this.config.events.emit("error", {
      error: new LeaseLostError(
        `Lease lost for workflow ${lease.id}; this turn's result was discarded because another worker owns it.`,
      ),
    });
    return { outcome: "lease_lost" };
  }
}

function suspended(waits: ReadonlySet<string>): TelemetryResult {
  return {
    outcome: "suspended",
    attributes: { "skiplane.workflow.waiting_on": [...waits] },
  };
}

interface TurnOptions {
  definition: AnyWorkflowDefinition;
  run: WorkflowRun;
  lease: Lease;
  abort: AbortController;
  steps: readonly StepRow[];
  dbNow: Date;
  store: PgWorkflowStore;
  events: WorkflowEmitter;
  runner: WorkflowRunnerConfig;
}

/**
 * One replay of a workflow handler. Every `ctx` call is keyed: finished work
 * comes from the loaded checkpoints, new work runs and is checkpointed, and a
 * wait returns a promise that never settles. When no `ctx` operation is in
 * flight and at least one wait is pending, the turn is quiescent: the runner
 * parks the workflow and drops the handler. Waits never throw, so user
 * `try/catch` and `finally` cannot intercept a suspension.
 */
class Turn {
  public readonly ctx: WorkflowContext;
  public readonly waits = new Set<string>();
  public readonly quiescence: Promise<void>;
  /** A step completed, a wait was satisfied, or a child started. */
  public progressed = false;
  private readonly steps: Map<string, StepRow>;
  private readonly seen = new Set<string>();
  private active = 0;
  private ended = false;
  private checkScheduled = false;
  private resolveQuiet!: () => void;
  private readonly claimedAt = performance.now();

  public constructor(private readonly o: TurnOptions) {
    this.steps = new Map(o.steps.map((s) => [s.step_key, s]));
    this.quiescence = new Promise<void>((resolve) => {
      this.resolveQuiet = resolve;
    });
    this.ctx = {
      workflowId: o.run.id,
      signal: o.abort.signal,
      step: (key, fn, options) =>
        this.op(key, () =>
          this.runStep(key, "step", options ?? {}, async (context) => {
            const value = await fn(context);
            if (isJobResult(value)) {
              return { control: value as StepControl };
            }
            const encoded = encodeStepOutput(value);
            const recorded = await this.o.store.recordStep(o.lease, {
              key,
              kind: "step",
              status: "completed",
              attempts: context.attempt,
              output: encoded,
              error: null,
              wakeAt: null,
              wakeAfterMs: null,
              signalName: null,
              childId: null,
            });
            return { row: this.owned(recorded) };
          }),
        ),
      transaction: (key, fn, options) =>
        this.op(key, () =>
          this.runStep(key, "transaction", options ?? {}, async (context) => {
            const recorded = await this.o.store.runTransactionStep(
              o.lease,
              key,
              context.attempt,
              async (client: PoolClient) => {
                const value = await fn(client, context);
                if (isJobResult(value)) {
                  throw new ControlSignal(value as StepControl);
                }
                return value;
              },
              encodeStepOutput,
            );
            return { row: this.owned(recorded) };
          }),
        ),
      sleep: (key, duration) => this.op(key, () => this.sleep(key, duration)),
      waitForSignal: ((
        key: string,
        signalName: string,
        options?: {
          schema?: StandardSchemaV1<unknown, unknown>;
          timeoutMs?: number;
        },
      ) =>
        this.op(key, () =>
          this.waitForSignal(key, signalName, options ?? {}),
        )) as WorkflowContext["waitForSignal"],
      invokeWorkflow: (key, workflow, input, options) =>
        this.op(key, () => this.invokeWorkflow(key, workflow, input, options)),
      all: (branches) => Promise.all(branches) as Promise<never>,
    };
  }

  public end(): void {
    this.ended = true;
  }

  private now(): number {
    return this.o.dbNow.getTime() + (performance.now() - this.claimedAt);
  }

  private owned<T>(result: Fenced<T>): T {
    if (!result.owned) {
      const error = new LeaseLostError(
        `Lease lost for workflow ${this.o.lease.id}`,
      );
      if (!this.o.abort.signal.aborted) {
        this.o.abort.abort(error);
      }
      throw error;
    }
    return result.value;
  }

  private check(): void {
    if (this.checkScheduled) {
      return;
    }
    this.checkScheduled = true;
    setImmediate(() => {
      this.checkScheduled = false;
      if (!this.ended && this.active === 0 && this.waits.size > 0) {
        this.resolveQuiet();
      }
    });
  }

  private async op<T>(
    key: string,
    body: () => Promise<OpResult<T>>,
  ): Promise<T> {
    if (this.ended) {
      return never<T>();
    }
    if (typeof key !== "string" || key.length === 0) {
      throw new TypeError("A workflow step key must be a non-empty string.");
    }
    if (this.seen.has(key)) {
      throw new DuplicateStepKeyError(
        `Step key "${key}" was used twice in workflow ${this.o.run.name}. Keys must be unique per workflow; put loop data in the key, e.g. \`sync:\${item.id}\`.`,
      );
    }
    this.seen.add(key);
    this.active += 1;
    let result: OpResult<T> | undefined;
    try {
      result = await body();
    } finally {
      if (result?.type === "wait") {
        this.waits.add(key);
      }
      this.active -= 1;
      this.check();
    }
    if (result.type === "wait") {
      return never<T>();
    }
    return result.value;
  }

  private stepFailed(
    key: string,
    kind: WorkflowStepKind,
    error: unknown,
    willRetry: boolean,
  ): void {
    this.o.events.emit("workflowStepFailed", {
      workflow: this.o.run,
      stepKey: key,
      kind,
      error,
      willRetry,
    });
  }

  private async runStep<T>(
    key: string,
    kind: "step" | "transaction",
    options: StepOptions & { schema?: StandardSchemaV1<unknown, T> },
    exec: (
      context: StepContext,
    ) => Promise<{ row: StepRow } | { control: StepControl }>,
  ): Promise<OpResult<T>> {
    const cached = this.steps.get(key);
    if (cached?.status === "completed") {
      return {
        type: "value",
        value: await decode(cached.output, options.schema),
      };
    }
    if (cached?.status === "failed") {
      throw new WorkflowStepError(key, cached.error ?? "failed", {
        attempts: cached.attempts,
      });
    }
    if (cached?.wake_at && cached.wake_at.getTime() > this.now()) {
      return { type: "wait" };
    }

    const { definition, runner } = this.o;
    const merged = { ...definition.defaultStepOptions, ...options };
    const maxAttempts = clampInt(
      "maxAttempts",
      merged.maxAttempts,
      DEFAULT_STEP_ATTEMPTS,
      1,
      MAX_INT4,
    );
    const backoff =
      merged.backoff ?? definition.backoff ?? runner.defaultBackoff;
    const inlineRetryMs = clampInt(
      "inlineRetryMs",
      definition.inlineRetryMs,
      DEFAULT_INLINE_RETRY_MS,
      0,
      MAX_TIMER_MS,
    );
    const timeoutMs =
      merged.timeoutMs !== undefined
        ? clampInt("timeoutMs", merged.timeoutMs, 0, 0, MAX_TIMER_MS)
        : undefined;
    const turnSignal = this.o.abort.signal;
    let attempts = cached?.attempts ?? 0;

    for (;;) {
      turnSignal.throwIfAborted();
      const attempt = attempts + 1;
      const stepAbort = new AbortController();
      const onTurnAbort = () => stepAbort.abort(turnSignal.reason);
      turnSignal.addEventListener("abort", onTurnAbort, { once: true });
      const timer =
        timeoutMs !== undefined
          ? setTimeout(
              () =>
                stepAbort.abort(
                  new JobTimeoutError(
                    `Step "${key}" timed out after ${timeoutMs}ms`,
                  ),
                ),
              timeoutMs,
            )
          : undefined;
      const startedAt = performance.now();
      const scope = runner.telemetry?.runStep({
        workflow: this.o.run,
        key,
        kind,
        attempt,
      });
      let result:
        | { ok: true; row: StepRow }
        | { ok: false; error: unknown }
        | { ok: "control"; control: StepControl };
      try {
        const context: StepContext = {
          signal: stepAbort.signal,
          attempt,
          idempotencyKey: `${this.o.run.id}:${key}`,
        };
        const r = await (scope
          ? scope.run(() => exec(context))
          : exec(context));
        result =
          "row" in r
            ? { ok: true, row: r.row }
            : { ok: "control", control: r.control };
      } catch (error) {
        if (error instanceof ControlSignal) {
          result = { ok: "control", control: error.control };
        } else if (error instanceof LeaseLostError) {
          scope?.end({ outcome: "lease_lost" });
          throw error;
        } else {
          const reason = stepAbort.signal.reason;
          result = {
            ok: false,
            error:
              stepAbort.signal.aborted && reason instanceof JobTimeoutError
                ? reason
                : error,
          };
        }
      } finally {
        clearTimeout(timer);
        turnSignal.removeEventListener("abort", onTurnAbort);
      }
      // The turn is over (shutdown, lease lost, cancelled): record nothing.
      if (turnSignal.aborted) {
        scope?.end({
          outcome:
            turnSignal.reason instanceof LeaseLostError
              ? "lease_lost"
              : turnSignal.reason instanceof WorkflowCancelledError
                ? "cancelled"
                : "interrupted",
        });
        turnSignal.throwIfAborted();
      }

      if (result.ok === true) {
        scope?.end({ outcome: "completed" });
        this.progressed = true;
        this.steps.set(key, result.row);
        this.o.events.emit("workflowStepCompleted", {
          workflow: this.o.run,
          stepKey: key,
          kind,
          durationMs: performance.now() - startedAt,
        });
        return {
          type: "value",
          value: await decode(result.row.output, options.schema),
        };
      }

      let delayMs: number;
      let error: unknown;
      if (result.ok === "control") {
        const control = result.control;
        if (control.type === "fail") {
          error = new JobFailedError(control.reason);
          scope?.end({ outcome: "failed", error });
          await this.recordFailed(key, kind, attempt, error);
          this.stepFailed(key, kind, error, false);
          throw new WorkflowStepError(key, control.reason, {
            attempts: attempt,
            cause: error,
          });
        }
        delayMs = control.delayMs;
        error = new Error(control.reason ?? "retry() requested");
        attempts = control.countAttempt ? attempt : attempts;
        if (control.countAttempt && attempt >= maxAttempts) {
          scope?.end({ outcome: "failed", error });
          await this.recordFailed(key, kind, attempt, error);
          this.stepFailed(key, kind, error, false);
          throw new WorkflowStepError(key, serializeError(error), {
            attempts: attempt,
            cause: error,
          });
        }
      } else {
        error = result.error;
        if (error instanceof StepOutputError || attempt >= maxAttempts) {
          scope?.end({ outcome: "failed", error });
          await this.recordFailed(key, kind, attempt, error);
          this.stepFailed(key, kind, error, false);
          throw new WorkflowStepError(
            key,
            error instanceof Error ? error.message : String(error),
            { attempts: attempt, cause: error },
          );
        }
        attempts = attempt;
        delayMs = Math.max(0, backoff(attempt));
      }

      scope?.end({
        outcome: "retry",
        error: result.ok === "control" ? undefined : error,
        attributes: { "skiplane.retry.delay_ms": delayMs },
      });
      this.stepFailed(key, kind, error, true);
      if (delayMs < inlineRetryMs) {
        await sleepFor(delayMs, turnSignal);
        continue;
      }
      // A long backoff parks the workflow instead of holding the slot.
      const row = this.owned(
        await this.o.store.recordStep(this.o.lease, {
          key,
          kind,
          status: "waiting",
          attempts,
          output: null,
          error: serializeError(error),
          wakeAt: null,
          wakeAfterMs: delayMs,
          signalName: null,
          childId: null,
        }),
      );
      this.steps.set(key, row);
      this.progressed = true;
      return { type: "wait" };
    }
  }

  private async recordFailed(
    key: string,
    kind: WorkflowStepKind,
    attempts: number,
    error: unknown,
  ): Promise<void> {
    const row = this.owned(
      await this.o.store.recordStep(this.o.lease, {
        key,
        kind,
        status: "failed",
        attempts,
        output: null,
        error: serializeError(error),
        wakeAt: null,
        wakeAfterMs: null,
        signalName: null,
        childId: null,
      }),
    );
    this.steps.set(key, row);
    this.progressed = true;
  }

  private async sleep(
    key: string,
    duration: { delayMs: number } | { until: Date },
  ): Promise<OpResult<undefined>> {
    let row: (StepRow & { db_now?: Date }) | undefined = this.steps.get(key);
    if (row?.status === "completed") {
      return { type: "value", value: undefined };
    }
    if (!row) {
      const until = "until" in duration ? duration.until : null;
      if (
        until !== null &&
        !(until instanceof Date && Number.isFinite(until.getTime()))
      ) {
        throw new TypeError(`ctx.sleep("${key}"): until must be a valid Date.`);
      }
      const delayMs =
        "delayMs" in duration
          ? clampInt("delayMs", duration.delayMs, 0, 0)
          : null;
      row = this.owned(
        await this.o.store.recordStep(this.o.lease, {
          key,
          kind: "sleep",
          status: "waiting",
          attempts: 0,
          output: null,
          error: null,
          wakeAt: until,
          wakeAfterMs: delayMs,
          signalName: null,
          childId: null,
        }),
      );
      this.steps.set(key, row);
      this.progressed = true;
      if (row.status === "completed") {
        return { type: "value", value: undefined };
      }
    }
    const now = row.db_now?.getTime() ?? this.now();
    if (row.wake_at && row.wake_at.getTime() > now) {
      return { type: "wait" };
    }
    const done = this.owned(
      await this.o.store.recordStep(this.o.lease, {
        key,
        kind: "sleep",
        status: "completed",
        attempts: 0,
        output: null,
        error: null,
        wakeAt: row.wake_at,
        wakeAfterMs: null,
        signalName: null,
        childId: null,
      }),
    );
    this.steps.set(key, done);
    this.progressed = true;
    return { type: "value", value: undefined };
  }

  private async waitForSignal(
    key: string,
    signalName: string,
    options: {
      schema?: StandardSchemaV1<unknown, unknown>;
      timeoutMs?: number;
    },
  ): Promise<OpResult<unknown>> {
    if (typeof signalName !== "string" || signalName.length === 0) {
      throw new TypeError("A signal name must be a non-empty string.");
    }
    const timeoutMs =
      options.timeoutMs !== undefined
        ? clampInt("timeoutMs", options.timeoutMs, 0, 0)
        : undefined;
    let row = this.steps.get(key);
    if (row?.status !== "completed") {
      row = this.owned(
        await this.o.store.consumeOrWaitSignal(
          this.o.lease,
          key,
          signalName,
          timeoutMs ?? null,
        ),
      );
      this.steps.set(key, row);
      this.progressed ||= row.status !== "waiting";
    }
    if (row.status === "waiting") {
      return { type: "wait" };
    }
    const stored = row.output as { received: boolean; payload?: unknown };
    if (!stored.received) {
      return timeoutMs === undefined
        ? { type: "wait" }
        : {
            type: "value",
            value: {
              received: false,
              timedOut: true,
            } satisfies SignalWaitResult<unknown>,
          };
    }
    const payload = await decode(stored.payload, options.schema);
    return {
      type: "value",
      value:
        timeoutMs === undefined
          ? payload
          : ({ received: true, payload } satisfies SignalWaitResult<unknown>),
    };
  }

  private async invokeWorkflow(
    key: string,
    workflow: AnyWorkflowDefinition,
    input: unknown,
    options: { priority?: number; maxAttempts?: number } = {},
  ): Promise<OpResult<unknown>> {
    const registered = this.o.runner.definitions.get(workflow.name);
    if (!registered || registered !== workflow) {
      throw new Error(
        `Workflow "${workflow.name}" is not registered with this Skiplane.`,
      );
    }
    let row = this.steps.get(key);
    if (!row) {
      if (workflow.schema) {
        await validatePayload(workflow.schema, input);
      }
      const telemetry = this.o.runner.telemetry;
      const invoke = (traceContext: TraceCarrier | null) =>
        this.o.store.invokeChild(this.o.lease, key, {
          traceContext,
          id: null,
          name: workflow.name,
          input,
          priority: clampInt(
            "priority",
            options.priority,
            workflow.priority ?? 0,
            -MAX_INT4,
            MAX_INT4,
          ),
          maxAttempts: clampInt(
            "maxAttempts",
            options.maxAttempts,
            workflow.maxAttempts ?? this.o.runner.defaultMaxAttempts,
            1,
            MAX_INT4,
          ),
          dedupeKey: null,
          runAt: null,
          delayMs: 0,
          parentId: this.o.run.id,
          parentStepKey: key,
        });
      row = this.owned(
        telemetry
          ? await traced(
              telemetry.enqueue({
                type: "workflow",
                name: workflow.name,
                operation: "invokeWorkflow",
                count: 1,
              }),
              (scope) => invoke(scope.carrier),
              (fenced) =>
                fenced.owned
                  ? {
                      outcome: "completed",
                      attributes: {
                        "skiplane.workflow.id": fenced.value.child_id ?? "",
                        "skiplane.workflow.step.key": key,
                      },
                    }
                  : { outcome: "lease_lost" },
            )
          : await invoke(null),
      );
      this.steps.set(key, row);
      this.progressed = true;
    }
    if (row.status === "waiting") {
      return { type: "wait" };
    }
    if (row.status === "failed") {
      throw new WorkflowStepError(key, row.error ?? "child workflow failed", {
        attempts: row.attempts,
      });
    }
    return { type: "value", value: await decode(row.output, workflow.output) };
  }
}

function sleepFor(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0) {
    return Promise.resolve();
  }
  return new Promise<void>((resolve, reject) => {
    const done = () => {
      clearTimeout(timer);
      signal.removeEventListener("abort", onAbort);
    };
    const onAbort = () => {
      done();
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      done();
      resolve();
    }, ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}
