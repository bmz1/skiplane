import type { EventEmitter } from "node:events";
import { performance } from "node:perf_hooks";

import type { Job, JobHandler } from "../types.js";
import type { JobLease, JobRow, PgQueueStore } from "./pg-store.js";

interface WorkerPoolOptions<TPayload> {
  pollIntervalMs: number;
  concurrency: number;
  queueName: string;
  /** How long a claimed job stays invisible to other workers without a heartbeat. */
  leaseMs: number;
  ensureReady: () => Promise<void>;
  retryBackoff: (attempt: number) => number;
  serializeError: (error: unknown) => string;
  /** Turns the stored JSON into the handler's payload (schema validation). */
  decodePayload?: (raw: unknown) => Promise<TPayload>;
  events: EventEmitter;
}

export interface WorkerController {
  stop: () => Promise<void>;
}

export class StalledJobError extends Error {
  public override readonly name = "StalledJobError";
}

export class WorkerPool<TPayload> {
  private workerState?: {
    abortController: AbortController;
    promises: Promise<void>[];
  };

  public constructor(
    private readonly store: PgQueueStore<TPayload>,
    private readonly options: WorkerPoolOptions<TPayload>,
  ) {}

  public start(handler: JobHandler<TPayload>): WorkerController {
    if (this.workerState) {
      throw new Error(
        "Workers already running. Call stop() before starting again.",
      );
    }

    const abortController = new AbortController();
    const promises: Promise<void>[] = [];

    this.workerState = {
      abortController,
      promises,
    };

    for (let i = 0; i < this.options.concurrency; i += 1) {
      promises.push(this.runWorker(handler, abortController.signal));
    }

    return { stop: () => this.stop() };
  }

  public async stop(): Promise<void> {
    if (!this.workerState) {
      return;
    }

    this.workerState.abortController.abort();
    await Promise.allSettled(this.workerState.promises);
    this.workerState = undefined;
  }

  /**
   * Listener exceptions must never leak into job bookkeeping (a throwing
   * `jobCompleted` listener used to trigger a retry of a completed job), and
   * EventEmitter throws on `error` with no listener, which used to kill the
   * worker loop on the first transient DB error.
   */
  private emit(event: string, payload: unknown): void {
    const { events } = this.options;
    if (event === "error" && events.listenerCount("error") === 0) {
      return;
    }
    try {
      events.emit(event, payload);
    } catch (error) {
      if (event !== "error" && events.listenerCount("error") > 0) {
        this.emit("error", { error });
      }
    }
  }

  private async runWorker(
    handler: JobHandler<TPayload>,
    signal: AbortSignal,
  ): Promise<void> {
    try {
      await this.options.ensureReady();
    } catch (error) {
      this.emit("error", { error });
      return;
    }

    while (!signal.aborted) {
      let jobRow: JobRow<TPayload> | null;
      try {
        jobRow = await this.store.claimJob(
          this.options.queueName,
          this.options.leaseMs,
        );
      } catch (error) {
        this.emit("error", { error });
        await this.delay(this.options.pollIntervalMs, signal);
        continue;
      }

      if (!jobRow) {
        this.emit("idle", { durationMs: this.options.pollIntervalMs });
        await this.delay(this.options.pollIntervalMs, signal);
        continue;
      }

      try {
        await this.processJob(jobRow, handler, signal);
      } catch (error) {
        // Bookkeeping failed (e.g. DB down). The lease will expire and the job
        // will be re-claimed, so delivery stays at-least-once.
        this.emit("error", { error });
        await this.delay(this.options.pollIntervalMs, signal);
      }
    }
  }

  private async processJob(
    jobRow: JobRow<TPayload>,
    handler: JobHandler<TPayload>,
    workerSignal: AbortSignal,
  ): Promise<void> {
    const lease: JobLease = { id: jobRow.id, attempt: jobRow.attempts };
    const rawJob = this.store.mapRowToJob(jobRow);

    // Re-claimed after a crash but already out of attempts: don't run again.
    if (jobRow.attempts > jobRow.max_attempts) {
      const error = new StalledJobError(
        `Job ${jobRow.id} stalled (lease expired) after exhausting ${jobRow.max_attempts} attempts.`,
      );
      const lastError = this.options.serializeError(error);
      if (await this.store.failJob(lease, lastError)) {
        this.emit("jobFailed", {
          job: { ...rawJob, status: "failed", lastError },
          error,
          willRetry: false,
        });
      }
      return;
    }

    let job: Job<TPayload>;
    try {
      job = this.options.decodePayload
        ? {
            ...rawJob,
            payload: await this.options.decodePayload(rawJob.payload),
          }
        : rawJob;
    } catch (error) {
      // A payload that doesn't match the schema will never succeed: fail fast.
      const lastError = this.options.serializeError(error);
      if (await this.store.failJob(lease, lastError)) {
        this.emit("jobFailed", {
          job: { ...rawJob, status: "failed", lastError },
          error,
          willRetry: false,
        });
      }
      return;
    }

    this.emit("jobReserved", { job });
    this.emit("jobStarted", { job });

    const jobAbort = new AbortController();
    const onWorkerAbort = () => jobAbort.abort(workerSignal.reason);
    workerSignal.addEventListener("abort", onWorkerAbort, { once: true });
    const heartbeat = this.startHeartbeat(lease, jobAbort);
    const startedAt = performance.now();

    let handlerError: { error: unknown } | undefined;
    try {
      await handler(job, { signal: jobAbort.signal });
    } catch (error) {
      handlerError = { error };
    } finally {
      clearInterval(heartbeat);
      workerSignal.removeEventListener("abort", onWorkerAbort);
    }

    if (!handlerError) {
      if (await this.store.completeJob(lease)) {
        this.emit("jobCompleted", {
          job: {
            ...job,
            status: "completed",
            finishedAt: new Date(),
            lastError: null,
          },
          durationMs: performance.now() - startedAt,
        });
      } else {
        this.emitLeaseLost(lease);
      }
      return;
    }

    const { error } = handlerError;
    const serializedError = this.options.serializeError(error);
    const willRetry = jobRow.attempts < jobRow.max_attempts;
    const persisted = willRetry
      ? await this.store.scheduleRetry(
          lease,
          Math.max(0, this.options.retryBackoff(jobRow.attempts)),
          serializedError,
        )
      : await this.store.failJob(lease, serializedError);

    if (!persisted) {
      this.emitLeaseLost(lease);
      return;
    }

    this.emit("jobFailed", {
      job: {
        ...job,
        status: willRetry ? "queued" : "failed",
        lastError: serializedError,
      },
      error,
      willRetry,
    });
  }

  private startHeartbeat(
    lease: JobLease,
    jobAbort: AbortController,
  ): NodeJS.Timeout {
    const interval = setInterval(
      () => {
        this.store.extendLease(lease, this.options.leaseMs).then(
          (held) => {
            if (!held) {
              jobAbort.abort(
                new StalledJobError(`Lease lost for job ${lease.id}`),
              );
            }
          },
          (error: unknown) => this.emit("error", { error }),
        );
      },
      Math.max(10, Math.floor(this.options.leaseMs / 3)),
    );
    interval.unref();
    return interval;
  }

  private emitLeaseLost(lease: JobLease): void {
    this.emit("error", {
      error: new StalledJobError(
        `Lease lost for job ${lease.id} (attempt ${lease.attempt}); result discarded, another worker owns it.`,
      ),
    });
  }

  private async delay(ms: number, signal: AbortSignal): Promise<void> {
    if (ms <= 0 || signal.aborted) {
      return;
    }

    await new Promise<void>((resolve) => {
      const timeout = setTimeout(() => {
        cleanup();
        resolve();
      }, ms);

      const cleanup = () => {
        clearTimeout(timeout);
        signal.removeEventListener("abort", abortHandler);
      };

      const abortHandler = () => {
        cleanup();
        resolve();
      };

      signal.addEventListener("abort", abortHandler, { once: true });
    });
  }
}
