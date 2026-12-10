import { randomUUID } from "node:crypto";
import type { Pool } from "pg";

import { DuplicateJobError } from "../errors.js";
import type { TraceCarrier } from "../telemetry.js";
import type { Job, JobStatus, Queryable, QueueMetrics } from "../types.js";
import { derivedIdentifier, quoteIdentifier } from "./sql.js";

export interface JobRow {
  id: string;
  kind: string;
  payload: unknown;
  status: JobStatus;
  priority: number;
  attempts: number;
  max_attempts: number;
  dedupe_key: string | null;
  available_at: Date;
  created_at: Date;
  updated_at: Date;
  started_at: Date | null;
  finished_at: Date | null;
  last_error: string | null;
  locked_until: Date | null;
  locked_by: string | null;
  /** Present from schema version 6. */
  trace_context?: TraceCarrier | null;
}

/**
 * `token` is a fresh UUID written at claim time. Every write from a worker is
 * conditioned on it, so a worker whose lease expired (and whose job was
 * re-claimed) can never overwrite the new owner's state.
 */
export interface Lease {
  id: string;
  token: string;
}

export interface NewJob {
  kind: string;
  payload: unknown;
  priority: number;
  maxAttempts: number;
  dedupeKey: string | null;
  runAt: Date | null;
  delayMs: number;
  /** Written only by a store created with `traceContext: true`. */
  traceContext?: TraceCarrier | null;
}

interface Settle {
  lease: Lease;
  outcome: "completed" | "remove" | "failed" | "retry";
  delayMs: number;
  lastError: string | null;
  countAttempt: boolean;
  resolve: (settled: boolean) => void;
  reject: (error: unknown) => void;
}

const SETTLE_BATCH_SIZE = 1_000;
const ACTIVE = "status IN ('queued', 'processing')";
const STALLED_ERROR =
  "StalledJobError: lease expired before the job finished (worker crashed, stalled or lost its connection)";

export class PgQueueStore {
  public readonly table: string;
  public readonly channel: string;
  private readonly settleQueue: Settle[] = [];
  private flushScheduled = false;
  private writeLock: Promise<void> = Promise.resolve();

  public constructor(
    private readonly pool: Pool,
    tableName: string,
    /** Store `NewJob.traceContext` (needs schema version 6). */
    private readonly traceContext = false,
  ) {
    this.table = quoteIdentifier(tableName);
    this.channel = derivedIdentifier(tableName, "skiplane");
  }

  /**
   * Inserts jobs and, for those runnable now, `pg_notify`s listening workers.
   * On a transaction client the notification is delivered on COMMIT, and not
   * at all on ROLLBACK. Returns the ids that were inserted; rows skipped by
   * the dedupe index are absent.
   */
  public async insert(
    jobs: readonly NewJob[],
    client: Queryable = this.pool,
  ): Promise<{ ids: string[]; inserted: Set<string> }> {
    const ids = jobs.map(() => randomUUID());
    const traced = this.traceContext;
    const params: unknown[] = [
      ids,
      jobs.map((j) => j.kind),
      jobs.map((j) => JSON.stringify(j.payload ?? null)),
      jobs.map((j) => j.priority),
      jobs.map((j) => j.maxAttempts),
      jobs.map((j) => j.dedupeKey),
      jobs.map((j) => j.runAt),
      jobs.map((j) => j.delayMs),
      this.channel,
    ];
    if (traced) {
      params.push(
        jobs.map((j) =>
          j.traceContext ? JSON.stringify(j.traceContext) : null,
        ),
      );
    }
    const result = await client.query<{ id: string }>(
      `WITH input AS (
         SELECT * FROM unnest(
           $1::uuid[], $2::text[], $3::text[], $4::int[], $5::int[],
           $6::text[], $7::timestamptz[], $8::bigint[]${traced ? ", $10::text[]" : ""}
         ) AS i(id, kind, payload, priority, max_attempts, dedupe_key, run_at, delay_ms${traced ? ", trace_context" : ""})
       ), ins AS (
         INSERT INTO ${this.table}
           (id, kind, payload, status, priority, attempts, max_attempts,
            dedupe_key, available_at, created_at, updated_at${traced ? ", trace_context" : ""})
         SELECT id, kind, payload::jsonb, 'queued', priority, 0, max_attempts, dedupe_key,
                COALESCE(run_at, NOW() + delay_ms * INTERVAL '1 millisecond'), NOW(), NOW()${traced ? ", trace_context::jsonb" : ""}
         FROM input
         ON CONFLICT DO NOTHING
         RETURNING id, kind, available_at
       ), notified AS MATERIALIZED (
         SELECT COUNT(pg_notify($9, kind)) AS n
         FROM (SELECT DISTINCT kind FROM ins WHERE available_at <= NOW()) k
       )
       SELECT ins.id
       FROM ins
       CROSS JOIN notified`,
      params,
    );
    return { ids, inserted: new Set(result.rows.map((r) => r.id)) };
  }

  public async findActiveByDedupeKey(
    kind: string,
    dedupeKey: string,
    client: Queryable = this.pool,
  ): Promise<string | null> {
    const result = await client.query<{ id: string }>(
      `SELECT id FROM ${this.table} WHERE kind = $1 AND dedupe_key = $2 AND ${ACTIVE}`,
      [kind, dedupeKey],
    );
    return result.rows[0]?.id ?? null;
  }

  /** Active job ids by `${kind}\0${dedupeKey}`, for the given pairs. */
  public async findActiveByDedupeKeys(
    pairs: readonly { kind: string; dedupeKey: string }[],
    client: Queryable = this.pool,
  ): Promise<Map<string, string>> {
    const result = await client.query<{
      id: string;
      kind: string;
      dedupe_key: string;
    }>(
      `SELECT j.id, j.kind, j.dedupe_key
       FROM unnest($1::text[], $2::text[]) AS p(kind, dedupe_key)
       JOIN ${this.table} j ON j.kind = p.kind AND j.dedupe_key = p.dedupe_key
       WHERE j.${ACTIVE}`,
      [pairs.map((p) => p.kind), pairs.map((p) => p.dedupeKey)],
    );
    return new Map(
      result.rows.map((row) => [`${row.kind}\0${row.dedupe_key}`, row.id]),
    );
  }

  public async getJob(id: string): Promise<JobRow | null> {
    const result = await this.pool.query<JobRow>(
      `SELECT * FROM ${this.table} WHERE id = $1`,
      [id],
    );
    return result.rows[0] ?? null;
  }

  /** Claims up to `limit` runnable jobs of the given kinds in priority order. */
  public async claim(
    kinds: readonly string[],
    limit: number,
    leaseMs: number,
  ): Promise<JobRow[]> {
    const result = await this.pool.query<JobRow>(
      // One index-ordered scan per kind, merged. A single `kind = ANY(...)`
      // scan cannot use the claim index for ordering, so Postgres sorts the
      // whole runnable backlog on every claim (~35 ms at 50k queued rows vs
      // ~0.2 ms here). Up to kinds × limit rows are locked during the
      // statement; only `limit` are claimed and the rest unlock at its end.
      `WITH next AS (
         SELECT c.id FROM unnest($1::text[]) AS k(kind)
         CROSS JOIN LATERAL (
           SELECT id, priority, available_at, created_at FROM ${this.table}
           WHERE status = 'queued' AND kind = k.kind AND available_at <= NOW()
           ORDER BY priority DESC, available_at, created_at
           FOR UPDATE SKIP LOCKED
           LIMIT $2
         ) c
         ORDER BY c.priority DESC, c.available_at, c.created_at
         LIMIT $2
       )
       UPDATE ${this.table} j
       SET status = 'processing',
           attempts = j.attempts + 1,
           locked_by = gen_random_uuid(),
           locked_until = NOW() + ($3 * INTERVAL '1 millisecond'),
           started_at = NOW(),
           updated_at = NOW()
       FROM next
       WHERE j.id = next.id
       RETURNING j.*`,
      [kinds, limit, leaseMs],
    );
    // UPDATE ... RETURNING does not preserve the CTE's order.
    return result.rows.sort(
      (a, b) =>
        b.priority - a.priority ||
        a.available_at.getTime() - b.available_at.getTime() ||
        a.created_at.getTime() - b.created_at.getTime(),
    );
  }

  /**
   * Requeues (or fails, if out of attempts) jobs whose lease expired.
   * Runs from every worker; SKIP LOCKED keeps concurrent reapers cheap.
   */
  public async reapStalled(
    kinds: readonly string[],
    limit = 100,
  ): Promise<JobRow[]> {
    const result = await this.pool.query<JobRow>(
      `WITH reaped AS (
         UPDATE ${this.table} j
         SET status = CASE WHEN j.attempts >= j.max_attempts THEN 'failed' ELSE 'queued' END,
             finished_at = CASE WHEN j.attempts >= j.max_attempts THEN NOW() END,
             available_at = CASE WHEN j.attempts >= j.max_attempts THEN j.available_at ELSE NOW() END,
             locked_by = NULL,
             locked_until = NULL,
             updated_at = NOW(),
             last_error = $2
         WHERE j.id IN (
           SELECT id FROM ${this.table}
           WHERE status = 'processing' AND kind = ANY($3::text[]) AND locked_until < NOW()
           FOR UPDATE SKIP LOCKED
           LIMIT $1
         )
         RETURNING j.*
       ), notified AS MATERIALIZED (
         SELECT COUNT(pg_notify($4, kind)) AS n
         FROM (SELECT DISTINCT kind FROM reaped WHERE status = 'queued') k
       )
       SELECT reaped.*
       FROM reaped
       CROSS JOIN notified`,
      [limit, STALLED_ERROR, kinds, this.channel],
    );
    return result.rows;
  }

  /** Extends every lease still held; returns the ids that are still ours. */
  public extendLeases(
    leases: readonly Lease[],
    leaseMs: number,
  ): Promise<Set<string>> {
    // Serialized with settle flushes: both lock several job rows, and two
    // multi-row UPDATEs over overlapping rows in different orders can deadlock.
    return this.exclusive(async () => {
      const result = await this.pool.query<{ id: string }>(
        `UPDATE ${this.table} j
         SET locked_until = NOW() + ($3 * INTERVAL '1 millisecond'), updated_at = NOW()
         FROM unnest($1::uuid[], $2::uuid[]) AS l(id, token)
         WHERE j.id = l.id AND j.locked_by = l.token AND j.status = 'processing'
         RETURNING j.id`,
        [leases.map((l) => l.id), leases.map((l) => l.token), leaseMs],
      );
      return new Set(result.rows.map((r) => r.id));
    });
  }

  public complete(lease: Lease, remove: boolean): Promise<boolean> {
    return this.settle({
      lease,
      outcome: remove ? "remove" : "completed",
      delayMs: 0,
      lastError: null,
      countAttempt: true,
    });
  }

  public reschedule(
    lease: Lease,
    options: {
      delayMs: number;
      lastError: string | null;
      countAttempt: boolean;
    },
  ): Promise<boolean> {
    return this.settle({
      lease,
      outcome: "retry",
      delayMs: Math.max(0, Math.round(options.delayMs)),
      lastError: options.lastError,
      countAttempt: options.countAttempt,
    });
  }

  public fail(lease: Lease, lastError: string): Promise<boolean> {
    return this.settle({
      lease,
      outcome: "failed",
      delayMs: 0,
      lastError,
      countAttempt: true,
    });
  }

  /**
   * Group commit for job outcomes. Every outcome recorded while the previous
   * flush is in flight (or in the same tick) is written by one statement, so
   * a busy worker pays one round trip and one commit per batch instead of
   * per job. An idle worker's flush starts on the next tick: no added delay.
   * Resolves with whether the lease was still ours (false: another worker
   * re-claimed the job and this outcome was discarded).
   */
  private settle(item: Omit<Settle, "resolve" | "reject">): Promise<boolean> {
    return new Promise<boolean>((resolve, reject) => {
      this.settleQueue.push({ ...item, resolve, reject });
      if (!this.flushScheduled) {
        this.flushScheduled = true;
        setImmediate(() => void this.flushSettles());
      }
    });
  }

  private async flushSettles(): Promise<void> {
    while (this.settleQueue.length > 0) {
      const batch = this.settleQueue.splice(0, SETTLE_BATCH_SIZE);
      try {
        const settled = await this.exclusive(() => this.writeSettles(batch));
        for (const item of batch) {
          item.resolve(settled.has(item.lease.id));
        }
      } catch (error) {
        for (const item of batch) {
          item.reject(error);
        }
      }
    }
    this.flushScheduled = false;
  }

  private async writeSettles(batch: readonly Settle[]): Promise<Set<string>> {
    const result = await this.pool.query<{ id: string }>(
      `WITH input AS (
         SELECT * FROM unnest(
           $1::uuid[], $2::uuid[], $3::text[], $4::bigint[], $5::text[], $6::boolean[]
         ) AS i(id, token, outcome, delay_ms, last_error, count_attempt)
       ), removed AS (
         DELETE FROM ${this.table} j
         USING input i
         WHERE i.outcome = 'remove'
           AND j.id = i.id AND j.locked_by = i.token AND j.status = 'processing'
         RETURNING j.id
       ), updated AS (
         UPDATE ${this.table} j
         SET status = CASE WHEN i.outcome = 'retry' THEN 'queued' ELSE i.outcome END,
             attempts = j.attempts - CASE WHEN i.outcome = 'retry' AND NOT i.count_attempt THEN 1 ELSE 0 END,
             available_at = CASE WHEN i.outcome = 'retry'
                                 THEN NOW() + i.delay_ms * INTERVAL '1 millisecond'
                                 ELSE j.available_at END,
             finished_at = CASE WHEN i.outcome = 'retry' THEN j.finished_at ELSE NOW() END,
             last_error = i.last_error,
             updated_at = NOW(), locked_by = NULL, locked_until = NULL
         FROM input i
         WHERE i.outcome <> 'remove'
           AND j.id = i.id AND j.locked_by = i.token AND j.status = 'processing'
         RETURNING j.id, j.kind, j.status, j.available_at
       ), notified AS MATERIALIZED (
         SELECT COUNT(pg_notify($7, kind)) AS n
         FROM (SELECT DISTINCT kind FROM updated
               WHERE status = 'queued' AND available_at <= NOW()) k
       )
       SELECT id FROM removed
       UNION ALL
       SELECT updated.id FROM updated CROSS JOIN notified`,
      [
        batch.map((s) => s.lease.id),
        batch.map((s) => s.lease.token),
        batch.map((s) => s.outcome),
        batch.map((s) => s.delayMs),
        batch.map((s) => s.lastError),
        batch.map((s) => s.countAttempt),
        this.channel,
      ],
    );
    return new Set(result.rows.map((r) => r.id));
  }

  private exclusive<T>(fn: () => Promise<T>): Promise<T> {
    const run = this.writeLock.then(fn);
    this.writeLock = run.then(
      () => {},
      () => {},
    );
    return run;
  }

  public async cancel(id: string): Promise<boolean> {
    const result = await this.pool.query(
      `UPDATE ${this.table}
       SET status = 'cancelled', finished_at = NOW(), updated_at = NOW()
       WHERE id = $1 AND status = 'queued'`,
      [id],
    );
    return result.rowCount === 1;
  }

  /** Re-queues a failed or cancelled job with a fresh set of attempts. */
  public async requeue(
    id: string,
    runAt: Date | null,
    delayMs: number,
  ): Promise<boolean> {
    try {
      const result = await this.pool.query(
        `WITH upd AS (
           UPDATE ${this.table}
           SET status = 'queued', attempts = 0, started_at = NULL,
               finished_at = NULL, last_error = NULL, updated_at = NOW(),
               available_at = COALESCE($2::timestamptz, NOW() + ($3 * INTERVAL '1 millisecond'))
           WHERE id = $1 AND status IN ('failed', 'cancelled')
           RETURNING kind, available_at
         )
         SELECT CASE WHEN available_at <= NOW() THEN pg_notify($4, kind) END AS notified FROM upd`,
        [id, runAt, delayMs, this.channel],
      );
      return result.rowCount === 1;
    } catch (error) {
      if ((error as { code?: string })?.code === "23505") {
        throw new DuplicateJobError(
          `Job ${id} could not be retried because an active job with the same dedupeKey already exists.`,
        );
      }
      throw error;
    }
  }

  /** Deletes finished jobs in batches; returns how many were removed. */
  public async prune(options: {
    olderThanMs: number;
    statuses: readonly JobStatus[];
    kind: string | null;
    batchSize: number;
  }): Promise<number> {
    let total = 0;
    for (;;) {
      const result = await this.pool.query(
        `DELETE FROM ${this.table}
         WHERE id IN (
           SELECT id FROM ${this.table}
           WHERE status = ANY($1::text[])
             AND finished_at < NOW() - ($2 * INTERVAL '1 millisecond')
             AND ($3::text IS NULL OR kind = $3)
           LIMIT $4
         )`,
        [
          options.statuses,
          options.olderThanMs,
          options.kind,
          options.batchSize,
        ],
      );
      const deleted = result.rowCount ?? 0;
      total += deleted;
      if (deleted < options.batchSize) {
        return total;
      }
    }
  }

  public async metrics(kind: string | null): Promise<QueueMetrics> {
    const result = await this.pool.query<{
      queued: number;
      processing: number;
      completed: number;
      failed: number;
      cancelled: number;
      stalled: number;
      oldest_queued_at: Date | null;
    }>(
      `SELECT
         COUNT(*) FILTER (WHERE status = 'queued')::int AS queued,
         COUNT(*) FILTER (WHERE status = 'processing')::int AS processing,
         COUNT(*) FILTER (WHERE status = 'completed')::int AS completed,
         COUNT(*) FILTER (WHERE status = 'failed')::int AS failed,
         COUNT(*) FILTER (WHERE status = 'cancelled')::int AS cancelled,
         COUNT(*) FILTER (WHERE status = 'processing' AND locked_until < NOW())::int AS stalled,
         MIN(available_at) FILTER (WHERE status = 'queued') AS oldest_queued_at
       FROM ${this.table}
       WHERE ($1::text IS NULL OR kind = $1)`,
      [kind],
    );
    const row = result.rows[0];
    return {
      kind,
      statusCounts: {
        queued: row?.queued ?? 0,
        processing: row?.processing ?? 0,
        completed: row?.completed ?? 0,
        failed: row?.failed ?? 0,
        cancelled: row?.cancelled ?? 0,
      },
      stalled: row?.stalled ?? 0,
      oldestQueuedAt: row?.oldest_queued_at ?? null,
    };
  }

  public static toJob(row: JobRow): Job {
    return {
      id: row.id,
      kind: row.kind,
      payload: row.payload,
      status: row.status,
      priority: row.priority,
      attempts: row.attempts,
      maxAttempts: row.max_attempts,
      dedupeKey: row.dedupe_key,
      availableAt: row.available_at,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      startedAt: row.started_at,
      finishedAt: row.finished_at,
      lastError: row.last_error,
    };
  }
}
