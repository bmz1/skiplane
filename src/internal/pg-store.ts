import type { Pool } from "pg";

import type { Job, JobStatus, Queryable, QueueMetrics } from "../types.js";
import { quoteIdentifier } from "./sql.js";

interface PgStoreOptions {
  tableName: string;
  defaultMaxAttempts: number;
}

interface JobRow<TPayload> {
  id: string;
  queue_name: string;
  payload: TPayload;
  status: JobStatus;
  attempts: number;
  max_attempts: number;
  available_at: Date;
  created_at: Date;
  updated_at: Date;
  started_at: Date | null;
  finished_at: Date | null;
  last_error: string | null;
  locked_until?: Date | null;
}

/**
 * A claimed job is identified by (id, attempts). `attempts` acts as a fencing
 * token: if the lease expires and another worker re-claims the row, attempts
 * is incremented and every write from the stale worker becomes a no-op.
 */
export interface JobLease {
  id: string;
  attempt: number;
}

export class PgQueueStore<TPayload> {
  private readonly table: string;
  private readonly quotedTable: string;
  private readonly jobsIndex: string;
  private readonly quotedJobsIndex: string;

  public constructor(
    private readonly pool: Pool,
    options: PgStoreOptions,
  ) {
    this.table = options.tableName;
    this.quotedTable = quoteIdentifier(options.tableName);
    this.jobsIndex = `${options.tableName}_queue_status_available_idx`;
    this.quotedJobsIndex = quoteIdentifier(this.jobsIndex);
  }

  public get tableName(): string {
    return this.table;
  }

  public get quotedTableName(): string {
    return this.quotedTable;
  }

  public get jobsIndexName(): string {
    return this.jobsIndex;
  }

  public get quotedJobsIndexName(): string {
    return this.quotedJobsIndex;
  }

  public async enqueue(
    payload: unknown,
    options: {
      id: string;
      queueName: string;
      availableAt: Date;
      maxAttempts: number;
      client?: Queryable;
    },
  ): Promise<string> {
    const text = `
      INSERT INTO ${this.quotedTable}
        (id, queue_name, payload, status, attempts, max_attempts, available_at, created_at, updated_at)
      VALUES ($1, $2, $3::jsonb, 'queued', 0, $4, $5, NOW(), NOW())
      ON CONFLICT (id) DO NOTHING
    `;

    const values = [
      options.id,
      options.queueName,
      JSON.stringify(payload),
      options.maxAttempts,
      options.availableAt,
    ];

    const result = await (options.client ?? this.pool).query(text, values);
    if (result.rowCount === 0) {
      throw new Error(`Job with id ${options.id} already exists.`);
    }

    return options.id;
  }

  public async getJob(id: string): Promise<Job<TPayload> | null> {
    const result = await this.pool.query<JobRow<TPayload>>(
      `SELECT * FROM ${this.quotedTable} WHERE id = $1`,
      [id],
    );
    const row = result.rows[0];
    return row ? this.mapRowToJob(row) : null;
  }

  /**
   * Claims the next runnable job: either a queued job whose `available_at` has
   * passed, or a `processing` job whose lease expired (its worker crashed or
   * was partitioned away).
   */
  public async claimJob(
    queueName: string,
    leaseMs: number,
  ): Promise<JobRow<TPayload> | null> {
    const result = await this.pool.query<JobRow<TPayload>>(
      `WITH job AS (
        SELECT id
        FROM ${this.quotedTable}
        WHERE queue_name = $1
          AND (
            (status = 'queued' AND available_at <= NOW())
            OR (status = 'processing' AND locked_until < NOW())
          )
        ORDER BY available_at ASC, created_at ASC
        FOR UPDATE SKIP LOCKED
        LIMIT 1
      )
      UPDATE ${this.quotedTable} j
      SET status = 'processing',
          attempts = j.attempts + 1,
          started_at = NOW(),
          updated_at = NOW(),
          locked_until = NOW() + ($2 * INTERVAL '1 millisecond')
      FROM job
      WHERE j.id = job.id
      RETURNING j.*`,
      [queueName, leaseMs],
    );
    return result.rows[0] ?? null;
  }

  /** Returns false when the lease was lost (job re-claimed elsewhere). */
  public async extendLease(lease: JobLease, leaseMs: number): Promise<boolean> {
    const result = await this.pool.query(
      `UPDATE ${this.quotedTable}
       SET locked_until = NOW() + ($3 * INTERVAL '1 millisecond'), updated_at = NOW()
       WHERE id = $1 AND attempts = $2 AND status = 'processing'`,
      [lease.id, lease.attempt, leaseMs],
    );
    return result.rowCount === 1;
  }

  public async completeJob(lease: JobLease): Promise<boolean> {
    const result = await this.pool.query(
      `UPDATE ${this.quotedTable}
       SET status = 'completed', finished_at = NOW(), updated_at = NOW(),
           last_error = NULL, locked_until = NULL
       WHERE id = $1 AND attempts = $2 AND status = 'processing'`,
      [lease.id, lease.attempt],
    );
    return result.rowCount === 1;
  }

  public async scheduleRetry(
    lease: JobLease,
    delayMs: number,
    lastError: string,
  ): Promise<boolean> {
    const result = await this.pool.query(
      `UPDATE ${this.quotedTable}
       SET status = 'queued', available_at = NOW() + ($3 * INTERVAL '1 millisecond'),
           updated_at = NOW(), last_error = $4, locked_until = NULL
       WHERE id = $1 AND attempts = $2 AND status = 'processing'`,
      [lease.id, lease.attempt, delayMs, lastError],
    );
    return result.rowCount === 1;
  }

  public async failJob(lease: JobLease, lastError: string): Promise<boolean> {
    const result = await this.pool.query(
      `UPDATE ${this.quotedTable}
       SET status = 'failed', finished_at = NOW(), updated_at = NOW(),
           last_error = $3, locked_until = NULL
       WHERE id = $1 AND attempts = $2 AND status = 'processing'`,
      [lease.id, lease.attempt, lastError],
    );
    return result.rowCount === 1;
  }

  public async getMetrics(queueName: string): Promise<QueueMetrics> {
    const statusCounts: Record<JobStatus, number> = {
      queued: 0,
      processing: 0,
      completed: 0,
      failed: 0,
    };

    const counts = await this.pool.query<{ status: JobStatus; count: string }>(
      `SELECT status, COUNT(*)::text as count
       FROM ${this.quotedTable}
       WHERE queue_name = $1
       GROUP BY status`,
      [queueName],
    );

    for (const row of counts.rows) {
      statusCounts[row.status] = Number.parseInt(row.count, 10);
    }

    const oldest = await this.pool.query<{ oldest: Date }>(
      `SELECT MIN(available_at) as oldest
       FROM ${this.quotedTable}
       WHERE queue_name = $1 AND status = 'queued'`,
      [queueName],
    );

    return {
      queueName,
      statusCounts,
      oldestQueuedAt: oldest.rows[0]?.oldest ?? null,
    };
  }

  public mapRowToJob(row: JobRow<TPayload>): Job<TPayload> {
    return {
      id: row.id,
      queue: row.queue_name,
      payload: row.payload,
      status: row.status,
      attempts: row.attempts,
      maxAttempts: row.max_attempts,
      availableAt: row.available_at,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      startedAt: row.started_at,
      finishedAt: row.finished_at,
      lastError: row.last_error,
    };
  }
}

export type { JobRow };
