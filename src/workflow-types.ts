import type { PoolClient } from "pg";

import type { AnyJobDefinition, InputOf, OutputOf } from "./define-job.js";
import type { StandardSchemaV1 } from "./internal/standard-schema.js";
import type { Backoff, FailResult, RetryResult } from "./types.js";

export type WorkflowStatus =
  | "queued"
  | "running"
  | "waiting"
  | "completed"
  | "failed"
  | "cancelled";

export interface WorkflowRun<
  TInput = unknown,
  TName extends string = string,
  TOutput = unknown,
> {
  id: string;
  name: TName;
  input: TInput;
  /** The handler's return value once `completed`, else null. */
  output: TOutput | null;
  status: WorkflowStatus;
  priority: number;
  dedupeKey: string | null;
  /** The workflow that started this one with `ctx.invokeWorkflow`. */
  parentId: string | null;
  /** Consecutive failed turns; reset whenever a turn makes progress. */
  attempts: number;
  maxAttempts: number;
  /** Times a worker has run the handler (replays included). */
  turns: number;
  cancelRequested: boolean;
  /** When it runs next; null while waiting without a deadline. */
  availableAt: Date | null;
  createdAt: Date;
  updatedAt: Date;
  startedAt: Date | null;
  finishedAt: Date | null;
  lastError: string | null;
}

export type WorkflowStepKind =
  | "step"
  | "transaction"
  | "sleep"
  | "signal"
  | "workflow"
  | "job"
  | "race";

export interface WorkflowStep {
  key: string;
  kind: WorkflowStepKind;
  /** `cancelled`: a wait in a `ctx.race` branch that lost. */
  status: "waiting" | "completed" | "failed" | "cancelled";
  attempts: number;
  /** The stored (JSON) result of a completed step. */
  output: unknown;
  error: string | null;
  /** Sleep deadline, signal timeout, or next retry of a failing step. */
  wakeAt: Date | null;
  signalName: string | null;
  /** Child workflow or job id of an `invokeWorkflow` / `invokeJob` step. */
  childId: string | null;
  createdAt: Date;
  completedAt: Date | null;
}

export interface WorkflowRunWithSteps<
  TInput = unknown,
  TName extends string = string,
  TOutput = unknown,
> extends WorkflowRun<TInput, TName, TOutput> {
  /** In the order they were first recorded. */
  steps: WorkflowStep[];
}

export interface StepOptions {
  /** Attempts before the step fails for good. Default 3. */
  maxAttempts?: number;
  /** Delay before the next attempt. Default: the workflow's, else Skiplane's. */
  backoff?: Backoff;
  /** Aborts the step's `signal` with a `JobTimeoutError` after this many ms. */
  timeoutMs?: number;
}

export interface StepContext {
  /** Aborted on step timeout, lease loss, cancellation or worker shutdown. */
  signal: AbortSignal;
  /** 1 on the first attempt. */
  attempt: number;
  /**
   * `${workflowId}:${stepKey}`: the same on every attempt and replay. Pass it
   * to APIs that dedupe requests (Stripe's `Idempotency-Key`, …): steps are
   * at-least-once.
   */
  idempotencyKey: string;
}

type MaybePromise<T> = T | Promise<T>;

/** What a step function may return besides its value. */
export type StepControl = FailResult | RetryResult;

export type SignalWaitResult<T> =
  | { received: true; payload: T }
  | { received: false; timedOut: true };

export interface WorkflowContext {
  readonly workflowId: string;
  /**
   * Aborted on worker shutdown, `turnTimeoutMs`, lease loss or cancellation
   * (`WorkflowCancelledError`).
   */
  readonly signal: AbortSignal;

  /**
   * Runs `fn` once and checkpoints its JSON result under `key`; later turns
   * return the stored value without running `fn`. The value returned is the
   * stored JSON on the first run too, so a `Date` comes back as a string
   * every time (pass `schema` to decode it). Retries with backoff; once
   * attempts run out it throws `WorkflowStepError`. Return `fail(reason)` to
   * fail without retrying.
   */
  step<T>(
    key: string,
    fn: (context: StepContext) => MaybePromise<T | StepControl>,
    options?: StepOptions & { schema?: StandardSchemaV1<unknown, T> },
  ): Promise<T>;

  /**
   * Like `step`, but `fn` runs inside a transaction that also writes the
   * checkpoint: your SQL and the step commit together, so writes to this
   * database happen exactly once.
   */
  transaction<T>(
    key: string,
    fn: (client: PoolClient, context: StepContext) => Promise<T | StepControl>,
    options?: StepOptions & { schema?: StandardSchemaV1<unknown, T> },
  ): Promise<T>;

  /** Durable timer: the workflow is parked and its worker slot freed. */
  sleep(
    key: string,
    duration: { delayMs: number } | { until: Date },
  ): Promise<void>;

  /**
   * Waits for `workflows.signal(id, signalName, payload)`. A signal sent
   * earlier is buffered and consumed in order. With `timeoutMs` it resolves
   * `{ received: false, timedOut: true }` when time runs out.
   */
  waitForSignal<T = unknown>(
    key: string,
    signalName: string,
    options?: { schema?: StandardSchemaV1<unknown, T> },
  ): Promise<T>;
  waitForSignal<T = unknown>(
    key: string,
    signalName: string,
    options: { schema?: StandardSchemaV1<unknown, T>; timeoutMs: number },
  ): Promise<SignalWaitResult<T>>;

  /**
   * Starts `workflow` as a child (exactly once per key) and waits for its
   * output. Throws `WorkflowStepError` if the child fails or is cancelled.
   */
  invokeWorkflow<D extends AnyWorkflowDefinition>(
    key: string,
    workflow: D,
    input: WorkflowInputOf<D>,
    options?: { priority?: number; maxAttempts?: number },
  ): Promise<WorkflowOutputOf<D>>;

  /**
   * Enqueues `job` (a kind registered in `jobs`) as a child, exactly once
   * per key, and waits for it without holding a worker slot: the job runs on
   * whichever worker runs its kind, with its own retries, timeout and
   * priority. Resolves with what the handler returned (decoded by the kind's
   * `output` schema, else as JSON); throws `WorkflowStepError` if the job
   * fails for good or is cancelled. Needs schema version 7.
   */
  invokeJob<D extends AnyJobDefinition>(
    key: string,
    job: D,
    payload: InputOf<D>,
    options?: InvokeJobOptions,
  ): Promise<OutputOf<D>>;

  /** `Promise.all`, for symmetry: every branch's steps run in this turn. */
  all<const T extends readonly unknown[]>(
    branches: T,
  ): Promise<{ -readonly [K in keyof T]: Awaited<T[K]> }>;

  /**
   * Runs named branches concurrently and resolves with the first to finish:
   * `{ winner, value }`. The winner is checkpointed under `key`, so every
   * later turn returns the same result without running the branches again.
   * Waits left in losing branches (sleeps, signal waits, child jobs and
   * workflows) are cancelled; steps they already completed stay completed.
   * Each branch gets its own `ctx`: use it, not the outer one, inside the
   * branch. Unlike `Promise.race`, this is replay-safe. If the first branch
   * to finish throws `WorkflowStepError`, that is checkpointed too.
   */
  race<
    const T extends Record<string, (ctx: WorkflowContext) => Promise<unknown>>,
  >(key: string, branches: T): Promise<RaceResult<T>>;
}

export interface InvokeJobOptions {
  /** Default: the job's `priority`, else 0. */
  priority?: number;
  /** Default: the job's `maxAttempts`, else `defaultMaxAttempts`. */
  maxAttempts?: number;
  /** Delay before the job becomes runnable, relative to the database clock. */
  delayMs?: number;
}

/** What `ctx.race` resolves with: discriminated by `winner`. */
export type RaceResult<
  T extends Record<string, (ctx: WorkflowContext) => Promise<unknown>>,
> = {
  [K in keyof T & string]: {
    winner: K;
    value: Awaited<ReturnType<T[K]>>;
  };
}[keyof T & string];

export type WorkflowHandler<TInput, TOutput, TName extends string = string> = (
  run: WorkflowRun<TInput, TName>,
  ctx: WorkflowContext,
) => MaybePromise<TOutput | FailResult>;

export interface WorkflowOptions {
  /**
   * Consecutive failed turns (an error escaping the handler, a crash, a turn
   * timeout) before the workflow fails. Reset whenever a turn makes progress.
   * Step retries are counted per step. Default: `SkiplaneOptions.defaultMaxAttempts`.
   */
  maxAttempts?: number;
  /** Delay before re-running a failed turn. Default: Skiplane's `backoff`. */
  backoff?: Backoff;
  /** Defaults for every `ctx.step` / `ctx.transaction` of this workflow. */
  defaultStepOptions?: StepOptions;
  /**
   * Step retries due within this many ms run in the same turn; longer ones
   * park the workflow and free the worker slot. Default 1000.
   */
  inlineRetryMs?: number;
  /** Aborts `ctx.signal` with a `JobTimeoutError` after a turn runs this long. */
  turnTimeoutMs?: number;
  /** Default priority; higher runs first. Default 0. */
  priority?: number;
}

export interface WorkflowDefinition<
  TName extends string = string,
  TInput = unknown,
  TPayload = TInput,
  TOutput = unknown,
> extends Readonly<WorkflowOptions> {
  readonly type: "workflow";
  readonly name: TName;
  readonly schema?: StandardSchemaV1<TInput, TPayload>;
  readonly output?: StandardSchemaV1<unknown, TOutput>;
  // biome-ignore lint/suspicious/noExplicitAny: the handler's own return type is erased here
  readonly handler: WorkflowHandler<TPayload, any, TName>;
  /** Type-only carrier for inference; never set at runtime. */
  readonly "~types"?: { input: TInput; payload: TPayload; output: TOutput };
}

// biome-ignore lint/suspicious/noExplicitAny: variance escape hatch for collections of definitions
export type AnyWorkflowDefinition = WorkflowDefinition<any, any, any, any>;

export type WorkflowInputOf<D extends AnyWorkflowDefinition> = NonNullable<
  D["~types"]
>["input"];
export type WorkflowPayloadOf<D extends AnyWorkflowDefinition> = NonNullable<
  D["~types"]
>["payload"];
export type WorkflowOutputOf<D extends AnyWorkflowDefinition> = NonNullable<
  D["~types"]
>["output"];

/** Distributes over a union of definitions, discriminated by `name`. */
export type WorkflowRunOf<D extends AnyWorkflowDefinition> =
  D extends AnyWorkflowDefinition
    ? WorkflowRunWithSteps<WorkflowPayloadOf<D>, D["name"], WorkflowOutputOf<D>>
    : never;
