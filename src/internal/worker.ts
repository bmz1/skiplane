import { performance } from "node:perf_hooks";

import { isJobResult } from "../define-job.js";
import type { AnyJobDefinition } from "../define-job.js";
import {
  JobFailedError,
  JobTimeoutError,
  LeaseLostError,
  StalledJobError,
} from "../errors.js";
import type { Backoff, Job } from "../types.js";
import type { SafeEmitter } from "./emitter.js";
import type { Notifier } from "./notifier.js";
import { type JobRow, type Lease, PgQueueStore } from "./pg-store.js";
import type { ScheduledRun, Scheduler } from "./scheduler.js";
import { clampInt, MAX_TIMER_MS, serializeError } from "./sql.js";
import { validatePayload } from "./standard-schema.js";
import { Wakeup } from "./wakeup.js";

export interface WorkerEvents {
  jobStarted: { job: Job };
  jobCompleted: { job: Job; durationMs: number };
  jobFailed: {
    job: Job;
    error: unknown;
    willRetry: boolean;
    /** False when the stored payload could not be decoded by the job's schema. */
    payloadDecoded: boolean;
  };
  jobRetried: { job: Job; delayMs: number; reason: string | null };
  jobStalled: { job: Job; willRetry: boolean };
  /** A schedule's tick was enqueued (`jobId` is null if `overlap: "skip"` skipped it). */
  scheduleTicked: ScheduledRun;
  error: { error: unknown };
}

export interface WorkerConfig {
  store: PgQueueStore;
  definitions: ReadonlyMap<string, AnyJobDefinition>;
  kinds: readonly string[];
  concurrency: number;
  pollIntervalMs: number;
  leaseMs: number;
  defaultBackoff: Backoff;
  ensureReady: () => Promise<void>;
  events: SafeEmitter<WorkerEvents>;
  notifier?: Notifier;
  /** Ticks this instance's schedules from the poll loop. */
  scheduler?: Scheduler;
  externalSignal?: AbortSignal;
  onStop?: () => void;
}

interface RunningJob {
  lease: Lease;
  abort: AbortController;
  /**
   * Local (monotonic) time by which the lease is known to have expired,
   * measured from when the claim or last successful renewal was *sent*.
   */
  leaseExpiresAt: number;
  promise: Promise<void>;
}

type Outcome =
  | { type: "returned"; value: unknown }
  | { type: "threw"; error: unknown };

const REAP_BATCH_SIZE = 100;

/**
 * One poll loop feeding `concurrency` slots. Claims are batched (`LIMIT free
 * slots`), leases for all running jobs are renewed in one statement, and the
 * loop sleeps until a LISTEN notification, a freed slot, or the poll interval.
 */
export class Worker implements AsyncDisposable {
  private readonly abort = new AbortController();
  private readonly running = new Map<string, RunningJob>();
  private readonly wakeup = new Wakeup();
  private readonly kindSet: ReadonlySet<string>;
  private readonly loopPromise: Promise<void>;
  private heartbeat?: NodeJS.Timeout;
  private unsubscribe?: () => void;
  private removeExternalAbort?: () => void;
  private stopTimeoutMs?: number;
  private renewing = false;
  private lastReapAt = 0;

  public constructor(private readonly config: WorkerConfig) {
    this.kindSet = new Set(config.kinds);
    if (config.externalSignal) {
      if (config.externalSignal.aborted) {
        this.abort.abort(config.externalSignal.reason);
      } else {
        const signal = config.externalSignal;
        const onAbort = () => this.abort.abort(signal.reason);
        signal.addEventListener("abort", onAbort, { once: true });
        this.removeExternalAbort = () =>
          signal.removeEventListener("abort", onAbort);
      }
    }
    this.loopPromise = this.loop();
  }

  public get activeJobs(): number {
    return this.running.size;
  }

  /**
   * Stops claiming, aborts every running handler's `signal`, and waits for
   * them to settle. Handlers interrupted by shutdown are re-queued without
   * consuming an attempt. Pass `timeoutMs` to cap waiting for hung handlers.
   */
  public async stop(options?: { timeoutMs?: number }): Promise<void> {
    if (options?.timeoutMs !== undefined) {
      this.stopTimeoutMs = clampInt(
        "timeoutMs",
        options.timeoutMs,
        0,
        0,
        MAX_TIMER_MS,
      );
    }
    this.abort.abort();
    await this.loopPromise;
  }

  public [Symbol.asyncDispose](): Promise<void> {
    return this.stop();
  }

  private get signal(): AbortSignal {
    return this.abort.signal;
  }

  private async loop(): Promise<void> {
    const { config } = this;

    try {
      while (!this.signal.aborted) {
        try {
          await config.ensureReady();
          break;
        } catch (error) {
          config.events.emit("error", { error });
          await this.wakeup.wait(config.pollIntervalMs, this.signal);
        }
      }

      if (this.signal.aborted) {
        return;
      }

      this.unsubscribe = config.notifier?.subscribe(this.kindSet, () =>
        this.wakeup.notify(),
      );
      this.heartbeat = setInterval(
        () => void this.renewLeases(),
        Math.min(MAX_TIMER_MS, Math.max(10, Math.floor(config.leaseMs / 3))),
      );
      this.heartbeat.unref();

      while (!this.signal.aborted) {
        try {
          await this.reapIfDue();
          await config.scheduler?.tickIfDue();
          if (this.signal.aborted) {
            break;
          }
          const free = config.concurrency - this.running.size;
          if (free <= 0) {
            await this.idle();
            continue;
          }
          const claimedAt = performance.now();
          const rows = await config.store.claim(
            config.kinds,
            free,
            config.leaseMs,
          );
          if (this.signal.aborted) {
            // stop() fired while claim() was in flight: hand jobs back unstarted.
            await Promise.allSettled(
              rows.map((row) =>
                config.store.releaseUnstarted(
                  { id: row.id, token: row.locked_by as string },
                  row.last_error,
                ),
              ),
            );
            break;
          }
          for (const row of rows) {
            this.launch(row, claimedAt + config.leaseMs);
          }
          if (rows.length < free) {
            await this.idle();
          }
        } catch (error) {
          config.events.emit("error", { error });
          await this.wakeup.wait(config.pollIntervalMs, this.signal);
        }
      }
    } finally {
      this.unsubscribe?.();
      this.removeExternalAbort?.();
      for (const job of this.running.values()) {
        job.abort.abort(this.signal.reason);
      }
      const settling = Promise.allSettled(
        [...this.running.values()].map((job) => job.promise),
      );
      if (this.stopTimeoutMs !== undefined && this.running.size > 0) {
        let timer: NodeJS.Timeout | undefined;
        await Promise.race([
          settling,
          new Promise<void>((resolve) => {
            timer = setTimeout(resolve, this.stopTimeoutMs);
            timer.unref();
          }),
        ]);
        clearTimeout(timer);
      } else {
        await settling;
      }
      clearInterval(this.heartbeat);
      config.onStop?.();
    }
  }

  /** Sleeps until notified, the poll interval, or the next schedule tick. */
  private idle(): Promise<void> {
    return this.wakeup.wait(
      Math.min(
        this.config.pollIntervalMs,
        this.config.scheduler?.msUntilDue ?? Number.POSITIVE_INFINITY,
      ),
      this.signal,
    );
  }

  private async reapIfDue(): Promise<void> {
    const now = Date.now();
    if (now - this.lastReapAt < this.config.leaseMs / 2) {
      return;
    }
    this.lastReapAt = now;
    while (!this.signal.aborted) {
      const rows = await this.config.store.reapStalled(
        this.config.kinds,
        REAP_BATCH_SIZE,
      );
      for (const row of rows) {
        const willRetry = row.status === "queued";
        const raw = PgQueueStore.toJob(row);
        this.config.events.emit("jobStalled", { job: raw, willRetry });
        if (!willRetry) {
          let job = raw;
          let payloadDecoded = true;
          const schema = this.config.definitions.get(row.kind)?.schema;
          if (schema) {
            try {
              job = {
                ...raw,
                payload: await validatePayload(schema, raw.payload),
              };
            } catch {
              // Keep raw payload if the stored data cannot be decoded.
              payloadDecoded = false;
            }
          }
          this.config.events.emit("jobFailed", {
            job,
            error: new StalledJobError(row.last_error ?? "Job stalled"),
            willRetry: false,
            payloadDecoded,
          });
        }
      }
      if (rows.length < REAP_BATCH_SIZE) {
        break;
      }
    }
  }

  private async renewLeases(): Promise<void> {
    this.abortExpiredLeases();
    // A slow renewal must not pile up behind the next tick.
    if (this.renewing) {
      return;
    }
    const snapshot = [...this.running.values()];
    if (snapshot.length === 0) {
      return;
    }
    this.renewing = true;
    const sentAt = performance.now();
    try {
      const held = await this.config.store.extendLeases(
        snapshot.map((job) => job.lease),
        this.config.leaseMs,
      );
      for (const job of snapshot) {
        if (held.has(job.lease.token)) {
          job.leaseExpiresAt = sentAt + this.config.leaseMs;
        } else {
          job.abort.abort(
            new LeaseLostError(`Lease lost for job ${job.lease.id}`),
          );
        }
      }
    } catch (error) {
      this.config.events.emit("error", { error });
    } finally {
      this.renewing = false;
    }
  }

  private abortExpiredLeases(): void {
    // If renewals keep failing (DB unreachable, partition), another worker may
    // already have re-claimed the job: tell the handler to stop rather than
    // run it twice concurrently without knowing.
    const now = performance.now();
    for (const job of this.running.values()) {
      if (now >= job.leaseExpiresAt && !job.abort.signal.aborted) {
        job.abort.abort(
          new LeaseLostError(
            `Lease for job ${job.lease.id} expired: heartbeats could not be renewed`,
          ),
        );
      }
    }
  }

  private launch(row: JobRow, leaseExpiresAt: number): void {
    const entry = {
      lease: { id: row.id, token: row.locked_by as string },
      abort: new AbortController(),
      leaseExpiresAt,
    } as RunningJob;
    this.running.set(entry.lease.token, entry);
    entry.promise = this.process(row, entry)
      .catch((error: unknown) => {
        // Persisting the outcome failed (e.g. DB down). The lease will expire
        // and the reaper re-queues the job: delivery stays at-least-once.
        this.config.events.emit("error", { error });
      })
      .finally(() => {
        this.running.delete(entry.lease.token);
        this.wakeup.notify();
      });
  }

  private async process(row: JobRow, entry: RunningJob): Promise<void> {
    const { events, store } = this.config;
    const definition = this.config.definitions.get(row.kind);
    const raw = PgQueueStore.toJob(row);
    const { lease, abort } = entry;

    if (!definition) {
      // Unreachable: claims are filtered by registered kinds.
      await store.reschedule(lease, {
        delayMs: this.config.pollIntervalMs,
        lastError: null,
        countAttempt: false,
      });
      return;
    }

    let job: Job;
    try {
      job = definition.schema
        ? {
            ...raw,
            payload: await validatePayload(definition.schema, raw.payload),
          }
        : raw;
    } catch (error) {
      // A payload that does not match the schema will never succeed.
      await this.persistFailure(lease, raw, error, false);
      return;
    }

    if (abort.signal.aborted) {
      if (abort.signal.reason instanceof LeaseLostError)
        return this.leaseLost(lease);
      if (!(await store.releaseUnstarted(lease, row.last_error)))
        this.leaseLost(lease);
      return;
    }
    events.emit("jobStarted", { job });

    const timeoutMs =
      definition.timeoutMs !== undefined
        ? clampInt("timeoutMs", definition.timeoutMs, 0, 0, MAX_TIMER_MS)
        : undefined;
    const timeout =
      timeoutMs !== undefined
        ? setTimeout(
            () =>
              abort.abort(
                new JobTimeoutError(
                  `Job ${row.id} timed out after ${timeoutMs}ms`,
                ),
              ),
            timeoutMs,
          )
        : undefined;

    const startedAt = performance.now();
    let outcome: Outcome;
    try {
      outcome = {
        type: "returned",
        value: await definition.handler(job, { signal: abort.signal }),
      };
    } catch (error) {
      outcome = { type: "threw", error };
    } finally {
      clearTimeout(timeout);
    }
    const durationMs = performance.now() - startedAt;
    const abortReason: unknown = abort.signal.aborted
      ? abort.signal.reason
      : undefined;

    if (outcome.type === "returned" && !isJobResult(outcome.value)) {
      if (
        !(await store.complete(lease, definition.removeOnComplete ?? false))
      ) {
        return this.leaseLost(lease);
      }
      events.emit("jobCompleted", {
        job: {
          ...job,
          status: "completed",
          finishedAt: new Date(),
          lastError: null,
        },
        durationMs,
      });
      return;
    }

    if (outcome.type === "returned" && isJobResult(outcome.value)) {
      const result = outcome.value;
      if (result.type === "fail") {
        return this.persistFailure(
          lease,
          job,
          new JobFailedError(result.reason),
        );
      }
      if (result.countAttempt && row.attempts >= row.max_attempts) {
        return this.persistFailure(
          lease,
          job,
          new JobFailedError(result.reason ?? "Retried after the last attempt"),
        );
      }
      return this.persistRetry(lease, job, {
        delayMs: result.delayMs,
        reason: result.reason,
        countAttempt: result.countAttempt,
      });
    }

    const thrown = (outcome as { error: unknown }).error;

    // Interrupted by stop(): hand the job back without consuming an attempt.
    if (
      this.signal.aborted &&
      abort.signal.aborted &&
      !(abortReason instanceof JobTimeoutError) &&
      !(abortReason instanceof LeaseLostError)
    ) {
      return this.persistRetry(lease, job, {
        delayMs: 0,
        reason: "Interrupted by worker shutdown",
        countAttempt: false,
      });
    }

    const error =
      abortReason instanceof JobTimeoutError ||
      abortReason instanceof LeaseLostError
        ? abortReason
        : thrown;
    const willRetry = row.attempts < row.max_attempts;
    if (!willRetry) {
      return this.persistFailure(lease, job, error);
    }
    const backoff = definition.backoff ?? this.config.defaultBackoff;
    const lastError = serializeError(error);
    const persisted = await store.reschedule(lease, {
      delayMs: Math.max(0, backoff(row.attempts)),
      lastError,
      countAttempt: true,
    });
    if (!persisted) {
      return this.leaseLost(lease);
    }
    events.emit("jobFailed", {
      job: { ...job, status: "queued", lastError },
      error,
      willRetry: true,
      payloadDecoded: true,
    });
  }

  private async persistRetry(
    lease: Lease,
    job: Job,
    options: { delayMs: number; reason: string | null; countAttempt: boolean },
  ): Promise<void> {
    const persisted = await this.config.store.reschedule(lease, {
      delayMs: options.delayMs,
      lastError: options.reason,
      countAttempt: options.countAttempt,
    });
    if (!persisted) {
      return this.leaseLost(lease);
    }
    this.config.events.emit("jobRetried", {
      job: {
        ...job,
        status: "queued",
        attempts: options.countAttempt ? job.attempts : job.attempts - 1,
        lastError: options.reason,
      },
      delayMs: options.delayMs,
      reason: options.reason,
    });
  }

  private async persistFailure(
    lease: Lease,
    job: Job,
    error: unknown,
    payloadDecoded = true,
  ): Promise<void> {
    const lastError = serializeError(error);
    if (!(await this.config.store.fail(lease, lastError))) {
      return this.leaseLost(lease);
    }
    this.config.events.emit("jobFailed", {
      job: { ...job, status: "failed", finishedAt: new Date(), lastError },
      error,
      willRetry: false,
      payloadDecoded,
    });
  }

  private leaseLost(lease: Lease): void {
    this.config.events.emit("error", {
      error: new LeaseLostError(
        `Lease lost for job ${lease.id}; its result was discarded because another worker owns it.`,
      ),
    });
  }
}
