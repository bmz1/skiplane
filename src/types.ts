import type { ClientBase } from "pg";

export type JobStatus =
  | "queued"
  | "processing"
  | "completed"
  | "failed"
  | "cancelled";

export interface Job<
  TPayload = unknown,
  TKind extends string = string,
  TOutput = unknown,
> {
  id: string;
  kind: TKind;
  payload: TPayload;
  status: JobStatus;
  priority: number;
  attempts: number;
  maxAttempts: number;
  dedupeKey: string | null;
  availableAt: Date;
  createdAt: Date;
  updatedAt: Date;
  startedAt: Date | null;
  finishedAt: Date | null;
  lastError: string | null;
  /**
   * What the handler returned, stored for kinds that declare an `output`
   * schema and for `ctx.invokeJob` children. Absent otherwise.
   */
  output?: TOutput;
  /** The workflow that started this job with `ctx.invokeJob`, if any. */
  parentWorkflowId?: string;
}

export interface JobContext {
  /**
   * Aborted when the worker is stopping, the job's `timeoutMs` elapsed, or
   * this worker lost the job's lease (another worker may now own it). The
   * abort `reason` says which. Pass it to fetch/pg/etc. and bail out early.
   */
  signal: AbortSignal;
}

declare const resultBrand: unique symbol;

/** Reschedule the job. Does not count as a failed attempt unless asked. */
export interface RetryResult {
  readonly [resultBrand]: "retry";
  readonly type: "retry";
  readonly delayMs: number;
  readonly reason: string | null;
  readonly countAttempt: boolean;
}

/** Fail the job permanently, skipping any remaining attempts. */
export interface FailResult {
  readonly [resultBrand]: "fail";
  readonly type: "fail";
  readonly reason: string;
}

export type JobResult = RetryResult | FailResult;

/**
 * `TOutput` is what a kind with an `output` schema (or one a workflow runs
 * with `ctx.invokeJob`) returns; `void` for plain jobs.
 */
export type JobHandler<
  TPayload,
  TKind extends string = string,
  TOutput = void,
> = (
  job: Job<TPayload, TKind>,
  context: JobContext,
) => MaybePromise<JobResult | Completed | TOutput>;

// `void` (not `undefined`) so that `async () => {}` is a valid handler.
// biome-ignore lint/suspicious/noConfusingVoidType: see above
type Completed = undefined | void;
type MaybePromise<T> = T | Promise<T>;

export type Backoff = (attempt: number) => number;

export interface QueueMetrics {
  kind: string | null;
  statusCounts: Record<JobStatus, number>;
  /** `processing` jobs whose lease expired and that have not been reaped yet. */
  stalled: number;
  oldestQueuedAt: Date | null;
}

/** Anything with pg's `query`: a `Pool`, `PoolClient` or `Client`. */
export type Queryable = Pick<ClientBase, "query">;
