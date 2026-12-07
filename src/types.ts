import type { ClientBase } from "pg";

export type JobStatus = "queued" | "processing" | "completed" | "failed";

export interface Job<TPayload> {
  id: string;
  queue: string;
  payload: TPayload;
  status: JobStatus;
  attempts: number;
  maxAttempts: number;
  availableAt: Date;
  createdAt: Date;
  updatedAt: Date;
  startedAt: Date | null;
  finishedAt: Date | null;
  lastError: string | null;
}

export interface JobContext {
  /**
   * Aborted when the worker is stopping or when this worker lost the job's
   * lease (another worker may now own it). Long-running handlers should pass
   * it to fetch/pg/etc. and bail out early.
   */
  signal: AbortSignal;
}

export type JobHandler<TPayload> = (
  job: Job<TPayload>,
  context: JobContext,
) => Promise<void>;

export interface QueueMetrics {
  queueName: string;
  statusCounts: Record<JobStatus, number>;
  oldestQueuedAt: Date | null;
}

export interface QueueEvents<TPayload> {
  jobReserved: { job: Job<TPayload> };
  jobStarted: { job: Job<TPayload> };
  jobCompleted: { job: Job<TPayload>; durationMs: number };
  jobFailed: { job: Job<TPayload>; error: unknown; willRetry: boolean };
  idle: { durationMs: number };
  error: { error: unknown };
}

export type QueueEventName<TPayload> = keyof QueueEvents<TPayload>;

export type QueueEventListener<TPayload, K extends QueueEventName<TPayload>> = (
  payload: QueueEvents<TPayload>[K],
) => void;

/** Anything with pg's `query` — a `Pool`, `PoolClient` or `Client`. */
export type Queryable = Pick<ClientBase, "query">;
