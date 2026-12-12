import { performance } from "node:perf_hooks";
import type { AnyJobDefinition } from "../define-job.js";
import { isJobResult } from "../define-job.js";
import {
  JobFailedError,
  JobTimeoutError,
  LeaseLostError,
  StalledJobError,
  WorkflowCancelledError,
} from "../errors.js";
import type { SkiplaneTelemetry, TelemetryResult } from "../telemetry.js";
import type { Backoff, Job } from "../types.js";
import type { SafeEmitter } from "./emitter.js";
import type { Notifier } from "./notifier.js";
import { type JobRow, type Lease, PgQueueStore } from "./pg-store.js";
import {
  type ClaimedWorkflowRow,
  PgWorkflowStore,
} from "./pg-workflow-store.js";
import type { ScheduledRun, Scheduler } from "./scheduler.js";
import { clampInt, MAX_TIMER_MS, serializeError } from "./sql.js";
import { validatePayload } from "./standard-schema.js";
import { Wakeup } from "./wakeup.js";
import {
  encodeStepOutput,
  type WorkflowEvents,
  type WorkflowRunner,
} from "./workflow-runner.js";

export interface WorkerEvents extends WorkflowEvents {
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
  telemetry?: SkiplaneTelemetry;
  externalSignal?: AbortSignal;
  onStop?: () => void;
  /** Workflow names this worker runs, sharing its slots with jobs. */
  workflows?: {
    store: PgWorkflowStore;
    runner: WorkflowRunner;
    names: readonly string[];
    /**
     * Resolves parents whose child jobs finished without waking them
     * (reaped, cancelled, or settled by an older worker). Schema 7+ only.
     */
    sweepChildJobs?: () => Promise<void>;
  };
}

interface RunningJob {
  type: "job" | "workflow";
  lease: Lease;
  abort: AbortController;
  /**
   * Local (monotonic) time by which the lease is known to have expired,
   * measured from when the claim or last successful renewal was *sent*.
   */
  leaseExpiresAt: number;
  promise: Promise<unknown>;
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

      const unsubscribes = [
        config.kinds.length > 0
          ? config.notifier?.subscribe(config.store.channel, this.kindSet, () =>
              this.wakeup.notify(),
            )
          : undefined,
        config.workflows && config.workflows.names.length > 0
          ? config.notifier?.subscribe(
              config.workflows.store.channel,
              new Set(config.workflows.names),
              () => this.wakeup.notify(),
            )
          : undefined,
      ];
      this.unsubscribe = () => {
        for (const unsubscribe of unsubscribes) unsubscribe?.();
      };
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
          let claimed = 0;
          if (config.kinds.length > 0) {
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
            claimed += rows.length;
          }
          const workflows = config.workflows;
          if (workflows && workflows.names.length > 0 && claimed < free) {
            const claimedAt = performance.now();
            const rows = await workflows.store.claim(
              workflows.names,
              free - claimed,
              config.leaseMs,
            );
            if (this.signal.aborted) {
              await Promise.allSettled(
                rows.map((row) =>
                  workflows.store.requeue({
                    id: row.id,
                    token: row.locked_by as string,
                  }),
                ),
              );
              break;
            }
            for (const row of rows) {
              this.launchWorkflow(row, claimedAt + config.leaseMs);
            }
            claimed += rows.length;
          }
          if (claimed < free) {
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
    await this.reapWorkflows();
    while (!this.signal.aborted && this.config.kinds.length > 0) {
      const rows = await this.config.store.reapStalled(
        this.config.kinds,
        REAP_BATCH_SIZE,
      );
      const parents = rows
        .filter((row) => row.status === "failed" && row.parent_workflow_id)
        .map((row) => row.parent_workflow_id as string);
      if (parents.length > 0) {
        await this.config.store.resolveParents(parents);
      }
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

  private async reapWorkflows(): Promise<void> {
    const workflows = this.config.workflows;
    if (!workflows || workflows.names.length === 0) {
      return;
    }
    await workflows.sweepChildJobs?.();
    while (!this.signal.aborted) {
      const rows = await workflows.store.reapStalled(
        workflows.names,
        REAP_BATCH_SIZE,
      );
      for (const row of rows) {
        const workflow = PgWorkflowStore.toRun(row);
        const willRetry = row.status === "queued";
        this.config.events.emit("workflowStalled", { workflow, willRetry });
        if (!willRetry) {
          this.config.events.emit("workflowFailed", {
            workflow,
            error: new StalledJobError(row.last_error ?? "Workflow stalled"),
            willRetry: false,
            inputDecoded: false,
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
      const jobs = snapshot.filter((job) => job.type === "job");
      const flows = snapshot.filter((job) => job.type === "workflow");
      const held =
        jobs.length > 0
          ? await this.config.store.extendLeases(
              jobs.map((job) => job.lease),
              this.config.leaseMs,
            )
          : new Set<string>();
      if (flows.length > 0 && this.config.workflows) {
        const renewed = await this.config.workflows.store.extendLeases(
          flows.map((job) => job.lease),
          this.config.leaseMs,
        );
        for (const token of renewed.held) {
          held.add(token);
        }
        for (const job of flows) {
          if (
            renewed.cancelled.has(job.lease.token) &&
            !job.abort.signal.aborted
          ) {
            job.abort.abort(
              new WorkflowCancelledError(
                `Workflow ${job.lease.id} was cancelled`,
              ),
            );
          }
        }
      }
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

  private launchWorkflow(
    row: ClaimedWorkflowRow,
    leaseExpiresAt: number,
  ): void {
    const runner = this.config.workflows?.runner;
    if (!runner) {
      return;
    }
    const entry = {
      type: "workflow",
      lease: { id: row.id, token: row.locked_by as string },
      abort: new AbortController(),
      leaseExpiresAt,
    } as RunningJob;
    this.running.set(entry.lease.token, entry);
    entry.promise = runner
      .process(row, entry, this.signal)
      .catch((error: unknown) => {
        // Persisting the turn failed (e.g. DB down). The lease expires and the
        // reaper re-queues the workflow; finished steps stay checkpointed.
        this.config.events.emit("error", { error });
      })
      .finally(() => {
        this.running.delete(entry.lease.token);
        this.wakeup.notify();
      });
  }

  private launch(row: JobRow, leaseExpiresAt: number): void {
    const entry = {
      type: "job",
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

  private process(row: JobRow, entry: RunningJob): Promise<unknown> {
    const telemetry = this.config.telemetry;
    if (!telemetry) {
      return this.execute(row, entry);
    }
    const scope = telemetry.processJob(
      PgQueueStore.toJob(row),
      row.trace_context ?? null,
    );
    return scope
      .run(() => this.execute(row, entry))
      .then(
        (result) => scope.end(result),
        (error: unknown) => {
          scope.end({ outcome: "failed", error });
          throw error;
        },
      );
  }

  /** Runs one attempt and persists its outcome; returns how it ended. */
  private async execute(
    row: JobRow,
    entry: RunningJob,
  ): Promise<TelemetryResult> {
    const { events, store } = this.config;
    const definition = this.config.definitions.get(row.kind);
    const raw = PgQueueStore.toJob(row);
    const { lease, abort } = entry;
    // Started by a workflow's `ctx.invokeJob`: its outcome wakes the parent.
    const child = Boolean(row.parent_workflow_id);

    if (!definition) {
      // Unreachable: claims are filtered by registered kinds.
      await store.reschedule(lease, {
        delayMs: this.config.pollIntervalMs,
        lastError: null,
        countAttempt: false,
      });
      return { outcome: "interrupted" };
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
      return this.persistFailure(lease, raw, error, false, child);
    }

    if (abort.signal.aborted) {
      if (abort.signal.reason instanceof LeaseLostError)
        return this.leaseLost(lease);
      if (!(await store.releaseUnstarted(lease, row.last_error)))
        return this.leaseLost(lease);
      return { outcome: "interrupted" };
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

    // Only kinds with an `output` schema and workflow children keep what the
    // handler returns; for everything else the return value is ignored, as before.
    let output: string | null = null;
    if (
      outcome.type === "returned" &&
      !isJobResult(outcome.value) &&
      (definition.output || child)
    ) {
      try {
        if (definition.output) {
          await validatePayload(definition.output, outcome.value);
        }
        output = encodeStepOutput(outcome.value);
      } catch (error) {
        outcome = { type: "threw", error };
      }
    }

    if (outcome.type === "returned" && !isJobResult(outcome.value)) {
      if (
        !(await store.complete(
          lease,
          definition.removeOnComplete ?? false,
          output,
          child,
        ))
      ) {
        return this.leaseLost(lease);
      }
      events.emit("jobCompleted", {
        job: {
          ...job,
          status: "completed",
          finishedAt: new Date(),
          lastError: null,
          ...(output !== null ? { output: JSON.parse(output) } : {}),
        },
        durationMs,
      });
      return { outcome: "completed" };
    }

    if (outcome.type === "returned" && isJobResult(outcome.value)) {
      const result = outcome.value;
      if (result.type === "fail") {
        return this.persistFailure(
          lease,
          job,
          new JobFailedError(result.reason),
          true,
          child,
        );
      }
      if (result.countAttempt && row.attempts >= row.max_attempts) {
        return this.persistFailure(
          lease,
          job,
          new JobFailedError(result.reason ?? "Retried after the last attempt"),
          true,
          child,
        );
      }
      return this.persistRetry(lease, job, {
        delayMs: result.delayMs,
        reason: result.reason,
        countAttempt: result.countAttempt,
        outcome: "retry",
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
        outcome: "interrupted",
      });
    }

    const error =
      abortReason instanceof JobTimeoutError ||
      abortReason instanceof LeaseLostError
        ? abortReason
        : thrown;
    const willRetry = row.attempts < row.max_attempts;
    if (!willRetry) {
      return this.persistFailure(lease, job, error, true, child);
    }
    const backoff = definition.backoff ?? this.config.defaultBackoff;
    const lastError = serializeError(error);
    const delayMs = Math.max(0, backoff(row.attempts));
    const persisted = await store.reschedule(lease, {
      delayMs,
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
    return {
      outcome: "retry",
      error,
      attributes: { "skiplane.retry.delay_ms": delayMs },
    };
  }

  private async persistRetry(
    lease: Lease,
    job: Job,
    options: {
      delayMs: number;
      reason: string | null;
      countAttempt: boolean;
      outcome: "retry" | "interrupted";
    },
  ): Promise<TelemetryResult> {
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
    return {
      outcome: options.outcome,
      attributes: { "skiplane.retry.delay_ms": options.delayMs },
    };
  }

  private async persistFailure(
    lease: Lease,
    job: Job,
    error: unknown,
    payloadDecoded = true,
    child = false,
  ): Promise<TelemetryResult> {
    const lastError = serializeError(error);
    if (!(await this.config.store.fail(lease, lastError, child))) {
      return this.leaseLost(lease);
    }
    this.config.events.emit("jobFailed", {
      job: { ...job, status: "failed", finishedAt: new Date(), lastError },
      error,
      willRetry: false,
      payloadDecoded,
    });
    return { outcome: "failed", error };
  }

  private leaseLost(lease: Lease): TelemetryResult {
    this.config.events.emit("error", {
      error: new LeaseLostError(
        `Lease lost for job ${lease.id}; its result was discarded because another worker owns it.`,
      ),
    });
    return { outcome: "lease_lost" };
  }
}
