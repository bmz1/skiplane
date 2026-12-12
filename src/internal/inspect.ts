/**
 * Read-only queries behind the CLI's `jobs`, `workflows` and `metrics`
 * commands: listing with filters, and the parts of a workflow that the
 * public API doesn't return (signals, children, lease). Writes go through
 * the public `Skiplane` methods so the CLI can't drift from them.
 */
import type { Pool } from "pg";

import type { JobStatus } from "../types.js";
import type {
  WorkflowRun,
  WorkflowStatus,
  WorkflowStep,
} from "../workflow-types.js";
import type { JobRow } from "./pg-store.js";
import {
  PgWorkflowStore,
  type StepRow,
  type WorkflowRow,
  workflowTableNames,
} from "./pg-workflow-store.js";
import { quoteIdentifier } from "./sql.js";

export const JOB_STATUSES: readonly JobStatus[] = [
  "queued",
  "processing",
  "completed",
  "failed",
  "cancelled",
];

export const WORKFLOW_STATUSES: readonly WorkflowStatus[] = [
  "queued",
  "running",
  "waiting",
  "completed",
  "failed",
  "cancelled",
];

export interface ListFilter {
  /** Job kinds or workflow names; empty means all. */
  names: readonly string[];
  /** Empty means all. */
  statuses: readonly string[];
  limit: number;
}

export interface JobDetail {
  id: string;
  kind: string;
  payload: unknown;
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
  lockedBy: string | null;
  lockedUntil: Date | null;
  /** Stored output (schema version 7, kinds with `output` and workflow children). */
  output: unknown;
  /** The workflow that started it with `ctx.invokeJob`. */
  parentWorkflowId: string | null;
}

export interface WorkflowSummary {
  id: string;
  name: string;
  status: WorkflowStatus;
  attempts: number;
  maxAttempts: number;
  turns: number;
  parentId: string | null;
  availableAt: Date | null;
  createdAt: Date;
  updatedAt: Date;
  finishedAt: Date | null;
  lastError: string | null;
  /** Keys of steps the run is parked on, with what each waits for. */
  waitingOn: { key: string; kind: string; signalName: string | null }[];
}

export interface WorkflowSignalInfo {
  id: string;
  name: string;
  payload: unknown;
  dedupeKey: string | null;
  /** Step key that consumed it; null while buffered. */
  consumedBy: string | null;
  createdAt: Date;
  consumedAt: Date | null;
}

export interface WorkflowDetail extends WorkflowRun {
  generation: number;
  parentStepKey: string | null;
  lockedBy: string | null;
  lockedUntil: Date | null;
  steps: WorkflowStep[];
  signals: WorkflowSignalInfo[];
  children: {
    id: string;
    name: string;
    status: WorkflowStatus;
    stepKey: string | null;
  }[];
}

export interface KindMetrics {
  /** Job kind or workflow name. */
  name: string;
  counts: Record<string, number>;
  /** Leases that expired and haven't been reaped yet. */
  stalled: number;
  /** Oldest `available_at` among runnable rows: queue lag. */
  oldestQueuedAt: Date | null;
}

export class Inspector {
  private readonly t: string;
  private readonly w: string;
  private readonly ws: string;
  private readonly wsig: string;

  public constructor(
    private readonly pool: Pool,
    tableName: string,
  ) {
    const names = workflowTableNames(tableName);
    this.t = quoteIdentifier(tableName);
    this.w = quoteIdentifier(names.workflows);
    this.ws = quoteIdentifier(names.steps);
    this.wsig = quoteIdentifier(names.signals);
  }

  public async now(): Promise<Date> {
    const { rows } = await this.pool.query<{ now: Date }>(
      "SELECT NOW() AS now",
    );
    return rows[0]?.now ?? new Date();
  }

  public async listJobs(filter: ListFilter): Promise<JobDetail[]> {
    const { rows } = await this.pool.query<JobRow>(
      `SELECT * FROM ${this.t}
       WHERE (cardinality($1::text[]) = 0 OR kind = ANY($1))
         AND (cardinality($2::text[]) = 0 OR status = ANY($2))
       ORDER BY created_at DESC, id
       LIMIT $3`,
      [filter.names, filter.statuses, filter.limit],
    );
    return rows.map(toJobDetail);
  }

  public async getJob(id: string): Promise<JobDetail | null> {
    const { rows } = await this.pool.query<JobRow>(
      `SELECT * FROM ${this.t} WHERE id = $1`,
      [id],
    );
    return rows[0] ? toJobDetail(rows[0]) : null;
  }

  public async listWorkflows(filter: ListFilter): Promise<WorkflowSummary[]> {
    const { rows } = await this.pool.query<
      WorkflowRow & { waiting_on: WorkflowSummary["waitingOn"] | null }
    >(
      `SELECT w.*,
              (SELECT json_agg(json_build_object(
                        'key', s.step_key, 'kind', s.kind, 'signalName', s.signal_name)
                      ORDER BY s.created_at)
               FROM ${this.ws} s
               WHERE s.workflow_id = w.id AND s.status = 'waiting') AS waiting_on
       FROM ${this.w} w
       WHERE (cardinality($1::text[]) = 0 OR w.name = ANY($1))
         AND (cardinality($2::text[]) = 0 OR w.status = ANY($2))
       ORDER BY w.created_at DESC, w.id
       LIMIT $3`,
      [filter.names, filter.statuses, filter.limit],
    );
    return rows.map((row) => ({
      id: row.id,
      name: row.name,
      status: row.status,
      attempts: row.attempts,
      maxAttempts: row.max_attempts,
      turns: row.turns,
      parentId: row.parent_id,
      availableAt: row.available_at,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      finishedAt: row.finished_at,
      lastError: row.last_error,
      waitingOn: row.waiting_on ?? [],
    }));
  }

  public async getWorkflow(id: string): Promise<WorkflowDetail | null> {
    const { rows } = await this.pool.query<WorkflowRow>(
      `SELECT * FROM ${this.w} WHERE id = $1`,
      [id],
    );
    const row = rows[0];
    if (!row) {
      return null;
    }
    const [steps, signals, children] = await Promise.all([
      this.pool.query<StepRow>(
        `SELECT * FROM ${this.ws} WHERE workflow_id = $1 ORDER BY created_at, step_key`,
        [id],
      ),
      this.pool.query<{
        id: string;
        name: string;
        payload: unknown;
        dedupe_key: string | null;
        consumed_by: string | null;
        created_at: Date;
        consumed_at: Date | null;
      }>(
        `SELECT id::text, name, payload, dedupe_key, consumed_by, created_at, consumed_at
         FROM ${this.wsig} WHERE workflow_id = $1 ORDER BY id`,
        [id],
      ),
      this.pool.query<{
        id: string;
        name: string;
        status: WorkflowStatus;
        parent_step_key: string | null;
      }>(
        `SELECT id, name, status, parent_step_key FROM ${this.w}
         WHERE parent_id = $1 ORDER BY created_at, id`,
        [id],
      ),
    ]);
    return {
      ...PgWorkflowStore.toRun(row),
      generation: row.generation,
      parentStepKey: row.parent_step_key,
      lockedBy: row.locked_by,
      lockedUntil: row.locked_until,
      steps: steps.rows.map((s) => PgWorkflowStore.toStep(s)),
      signals: signals.rows.map((s) => ({
        id: s.id,
        name: s.name,
        payload: s.payload,
        dedupeKey: s.dedupe_key,
        consumedBy: s.consumed_by,
        createdAt: s.created_at,
        consumedAt: s.consumed_at,
      })),
      children: children.rows.map((c) => ({
        id: c.id,
        name: c.name,
        status: c.status,
        stepKey: c.parent_step_key,
      })),
    };
  }

  /** Per-kind counts in one scan, like `metrics()` but grouped. */
  public async jobMetrics(kinds: readonly string[]): Promise<KindMetrics[]> {
    const { rows } = await this.pool.query<{
      name: string;
      counts: Record<string, number>;
      stalled: number;
      oldest_queued_at: Date | null;
    }>(
      `SELECT kind AS name,
              json_build_object(${JOB_STATUSES.map(
                (s) => `'${s}', COUNT(*) FILTER (WHERE status = '${s}')`,
              ).join(", ")}) AS counts,
              COUNT(*) FILTER (WHERE status = 'processing' AND locked_until < NOW())::int AS stalled,
              MIN(available_at) FILTER (WHERE status = 'queued') AS oldest_queued_at
       FROM ${this.t}
       WHERE cardinality($1::text[]) = 0 OR kind = ANY($1)
       GROUP BY kind
       ORDER BY kind`,
      [kinds],
    );
    return rows.map(toKindMetrics);
  }

  public async workflowMetrics(
    names: readonly string[],
  ): Promise<KindMetrics[]> {
    const { rows } = await this.pool.query<{
      name: string;
      counts: Record<string, number>;
      stalled: number;
      oldest_queued_at: Date | null;
    }>(
      `SELECT name,
              json_build_object(${WORKFLOW_STATUSES.map(
                (s) => `'${s}', COUNT(*) FILTER (WHERE status = '${s}')`,
              ).join(", ")}) AS counts,
              COUNT(*) FILTER (WHERE status = 'running' AND locked_until < NOW())::int AS stalled,
              MIN(available_at) FILTER (WHERE status = 'queued') AS oldest_queued_at
       FROM ${this.w}
       WHERE cardinality($1::text[]) = 0 OR name = ANY($1)
       GROUP BY name
       ORDER BY name`,
      [names],
    );
    return rows.map(toKindMetrics);
  }
}

function toJobDetail(row: JobRow): JobDetail {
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
    lockedBy: row.locked_by,
    lockedUntil: row.locked_until,
    output: row.output ?? null,
    parentWorkflowId: row.parent_workflow_id ?? null,
  };
}

function toKindMetrics(row: {
  name: string;
  counts: Record<string, number>;
  stalled: number;
  oldest_queued_at: Date | null;
}): KindMetrics {
  return {
    name: row.name,
    counts: row.counts,
    stalled: row.stalled,
    oldestQueuedAt: row.oldest_queued_at,
  };
}
