import { randomUUID } from "node:crypto";
import type { Pool, PoolClient } from "pg";

import { WorkflowNotFoundError } from "../errors.js";
import type { TraceCarrier } from "../telemetry.js";
import type { Queryable } from "../types.js";
import type {
  WorkflowRun,
  WorkflowStatus,
  WorkflowStep,
  WorkflowStepKind,
} from "../workflow-types.js";
import {
  type ChildJobTables,
  childJobActive,
  childJobTables,
  findStrandedParents,
  resolveChildJobSteps,
  resolveParents,
} from "./child-jobs.js";
import type { Lease } from "./pg-store.js";
import { derivedIdentifier, quoteIdentifier } from "./sql.js";

export function workflowTableNames(tableName: string): {
  workflows: string;
  steps: string;
  signals: string;
} {
  return {
    workflows: derivedIdentifier(tableName, "workflows"),
    steps: derivedIdentifier(tableName, "wf_steps"),
    signals: derivedIdentifier(tableName, "wf_signals"),
  };
}

export interface WorkflowRow {
  id: string;
  name: string;
  input: unknown;
  output: unknown;
  status: WorkflowStatus;
  priority: number;
  dedupe_key: string | null;
  generation: number;
  parent_id: string | null;
  parent_step_key: string | null;
  cancel_requested: boolean;
  available_at: Date | null;
  locked_by: string | null;
  locked_until: Date | null;
  attempts: number;
  max_attempts: number;
  turns: number;
  created_at: Date;
  updated_at: Date;
  started_at: Date | null;
  finished_at: Date | null;
  last_error: string | null;
  /** Present from schema version 6. */
  trace_context?: TraceCarrier | null;
}

export interface ClaimedWorkflowRow extends WorkflowRow {
  db_now: Date;
}

export interface StepRow {
  workflow_id: string;
  step_key: string;
  kind: WorkflowStepKind;
  status: "waiting" | "completed" | "failed" | "cancelled";
  attempts: number;
  output: unknown;
  error: string | null;
  wake_at: Date | null;
  signal_name: string | null;
  child_id: string | null;
  created_at: Date;
  updated_at: Date;
  completed_at: Date | null;
}

export interface NewWorkflow {
  id: string | null;
  name: string;
  input: unknown;
  priority: number;
  maxAttempts: number;
  dedupeKey: string | null;
  runAt: Date | null;
  delayMs: number;
  parentId: string | null;
  parentStepKey: string | null;
  /** Written only by a store created with `traceContext: true`. */
  traceContext?: TraceCarrier | null;
}

export interface StepWrite {
  key: string;
  kind: WorkflowStepKind;
  status: StepRow["status"];
  attempts: number;
  /** Already JSON-encoded. */
  output: string | null;
  error: string | null;
  /** Absolute deadline, or … */
  wakeAt: Date | null;
  /** … relative to the database clock. */
  wakeAfterMs: number | null;
  signalName: string | null;
  childId: string | null;
}

export type Fenced<T> = { owned: true; value: T } | { owned: false };

export type SuspendResult =
  | { state: "waiting"; wakeAt: Date | null }
  | { state: "queued" }
  | { state: "cancelled" }
  | { state: "lease_lost" };

export interface SignalResult {
  /** False when the workflow had already finished: nothing was stored. */
  delivered: boolean;
  /** True when a signal with the same `dedupeKey` was already stored. */
  deduplicated: boolean;
  /** True when it woke a workflow parked on this signal. */
  woke: boolean;
}

const TERMINAL = "('completed', 'failed', 'cancelled')";
const STALLED_ERROR =
  "StalledJobError: lease expired before the workflow turn finished (worker crashed, stalled or lost its connection)";

/** All SQL for workflows. Every write from a turn is fenced on its lease. */
export class PgWorkflowStore {
  public readonly channel: string;
  private readonly w: string;
  private readonly ws: string;
  private readonly wsig: string;
  private readonly children: ChildJobTables;

  public constructor(
    private readonly pool: Pool,
    tableName: string,
    /** Store `NewWorkflow.traceContext` (needs schema version 6). */
    private readonly traceContext = false,
    /** Cancels a queued child job (`PgQueueStore.cancel`). */
    private readonly cancelJob: (
      id: string,
    ) => Promise<unknown> = async () => {},
  ) {
    const names = workflowTableNames(tableName);
    this.w = quoteIdentifier(names.workflows);
    this.ws = quoteIdentifier(names.steps);
    this.wsig = quoteIdentifier(names.signals);
    this.channel = derivedIdentifier(tableName, "skiplane_wf");
    this.children = childJobTables(tableName);
  }

  // ---------------------------------------------------------------- starting

  public async insertOne(
    row: NewWorkflow,
    client: Queryable = this.pool,
  ): Promise<{ id: string; deduplicated: boolean }> {
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const { ids, inserted } = await this.insert([row], client);
      const id = ids[0] as string;
      if (inserted.has(id)) {
        return { id, deduplicated: false };
      }
      if (row.id !== null && (await this.exists(row.id, client))) {
        return { id: row.id, deduplicated: true };
      }
      if (row.dedupeKey !== null) {
        const existing = await this.findActiveByDedupeKey(
          row.name,
          row.dedupeKey,
          client,
        );
        if (existing) {
          return { id: existing, deduplicated: true };
        }
      }
    }
    throw new Error(`Could not start workflow ${row.name}.`);
  }

  public async insert(
    rows: readonly NewWorkflow[],
    client: Queryable = this.pool,
  ): Promise<{ ids: string[]; inserted: Set<string> }> {
    const ids = rows.map((r) => r.id ?? randomUUID());
    const traced = this.traceContext;
    const params: unknown[] = [
      ids,
      rows.map((r) => r.name),
      rows.map((r) => JSON.stringify(r.input ?? null)),
      rows.map((r) => r.priority),
      rows.map((r) => r.maxAttempts),
      rows.map((r) => r.dedupeKey),
      rows.map((r) => r.runAt),
      rows.map((r) => r.delayMs),
      rows.map((r) => r.parentId),
      rows.map((r) => r.parentStepKey),
      this.channel,
    ];
    if (traced) {
      params.push(
        rows.map((r) =>
          r.traceContext ? JSON.stringify(r.traceContext) : null,
        ),
      );
    }
    const result = await client.query<{ id: string }>(
      `WITH input AS (
         SELECT * FROM unnest(
           $1::uuid[], $2::text[], $3::text[], $4::int[], $5::int[], $6::text[],
           $7::timestamptz[], $8::bigint[], $9::uuid[], $10::text[]${traced ? ", $12::text[]" : ""}
         ) AS i(id, name, input, priority, max_attempts, dedupe_key, run_at, delay_ms,
                parent_id, parent_step_key${traced ? ", trace_context" : ""})
       ), ins AS (
         INSERT INTO ${this.w}
           (id, name, input, status, priority, max_attempts, dedupe_key, available_at,
            parent_id, parent_step_key${traced ? ", trace_context" : ""})
         SELECT id, name, input::jsonb, 'queued', priority, max_attempts, dedupe_key,
                COALESCE(run_at, NOW() + delay_ms * INTERVAL '1 millisecond'),
                parent_id, parent_step_key${traced ? ", trace_context::jsonb" : ""}
         FROM input
         ON CONFLICT DO NOTHING
         RETURNING id, name, available_at
       ), notified AS MATERIALIZED (
         SELECT COUNT(pg_notify($11, name)) AS n
         FROM (SELECT DISTINCT name FROM ins WHERE available_at <= NOW()) k
       )
       SELECT ins.id FROM ins CROSS JOIN notified`,
      params,
    );
    return { ids, inserted: new Set(result.rows.map((r) => r.id)) };
  }

  public async findActiveByDedupeKey(
    name: string,
    dedupeKey: string,
    client: Queryable = this.pool,
  ): Promise<string | null> {
    const result = await client.query<{ id: string }>(
      `SELECT id FROM ${this.w}
       WHERE name = $1 AND dedupe_key = $2 AND status IN ('queued', 'running', 'waiting')`,
      [name, dedupeKey],
    );
    return result.rows[0]?.id ?? null;
  }

  public async exists(
    id: string,
    client: Queryable = this.pool,
  ): Promise<boolean> {
    const result = await client.query(`SELECT 1 FROM ${this.w} WHERE id = $1`, [
      id,
    ]);
    return (result.rowCount ?? 0) > 0;
  }

  // ----------------------------------------------------------------- reading

  public async get(
    id: string,
  ): Promise<{ row: WorkflowRow; steps: StepRow[] } | null> {
    const result = await this.pool.query<WorkflowRow>(
      `SELECT * FROM ${this.w} WHERE id = $1`,
      [id],
    );
    const row = result.rows[0];
    if (!row) {
      return null;
    }
    return { row, steps: await this.loadSteps(id) };
  }

  public async getStatus(id: string): Promise<WorkflowStatus | null> {
    const result = await this.pool.query<{ status: WorkflowStatus }>(
      `SELECT status FROM ${this.w} WHERE id = $1`,
      [id],
    );
    return result.rows[0]?.status ?? null;
  }

  public async loadSteps(id: string): Promise<StepRow[]> {
    const result = await this.pool.query<StepRow>(
      `SELECT * FROM ${this.ws} WHERE workflow_id = $1 ORDER BY created_at, step_key`,
      [id],
    );
    return result.rows;
  }

  // ------------------------------------------------------- claiming / leases

  /** Claims runnable workflows: queued, or waiting with a deadline that passed. */
  public async claim(
    names: readonly string[],
    limit: number,
    leaseMs: number,
  ): Promise<ClaimedWorkflowRow[]> {
    const result = await this.pool.query<ClaimedWorkflowRow>(
      // Same per-name LATERAL index scan as the job claim (see PgQueueStore).
      `WITH next AS (
         SELECT c.id FROM unnest($1::text[]) AS k(name)
         CROSS JOIN LATERAL (
           SELECT id, priority, available_at, created_at FROM ${this.w}
           WHERE status IN ('queued', 'waiting') AND available_at IS NOT NULL
             AND name = k.name AND available_at <= NOW()
           ORDER BY priority DESC, available_at, created_at
           FOR UPDATE SKIP LOCKED
           LIMIT $2
         ) c
         ORDER BY c.priority DESC, c.available_at, c.created_at
         LIMIT $2
       )
       UPDATE ${this.w} w
       SET status = 'running',
           turns = w.turns + 1,
           locked_by = gen_random_uuid(),
           locked_until = NOW() + ($3 * INTERVAL '1 millisecond'),
           started_at = COALESCE(w.started_at, NOW()),
           updated_at = NOW()
       FROM next
       WHERE w.id = next.id
       RETURNING w.*, NOW() AS db_now`,
      [names, limit, leaseMs],
    );
    return result.rows;
  }

  /** Returns the leases still held and which of those were asked to cancel. */
  public async extendLeases(
    leases: readonly Lease[],
    leaseMs: number,
  ): Promise<{ held: Set<string>; cancelled: Set<string> }> {
    const result = await this.pool.query<{
      locked_by: string;
      cancel_requested: boolean;
    }>(
      `UPDATE ${this.w} w
       SET locked_until = NOW() + ($3 * INTERVAL '1 millisecond'), updated_at = NOW()
       FROM (SELECT * FROM unnest($1::uuid[], $2::uuid[]) AS l(id, token) ORDER BY id) l
       WHERE w.id = l.id AND w.locked_by = l.token AND w.status = 'running'
       RETURNING w.locked_by, w.cancel_requested`,
      [leases.map((l) => l.id), leases.map((l) => l.token), leaseMs],
    );
    return {
      held: new Set(result.rows.map((r) => r.locked_by)),
      cancelled: new Set(
        result.rows.filter((r) => r.cancel_requested).map((r) => r.locked_by),
      ),
    };
  }

  /** Re-queues (or fails, out of attempts) workflows whose turn's lease expired. */
  public async reapStalled(
    names: readonly string[],
    limit = 100,
  ): Promise<WorkflowRow[]> {
    const reaped: WorkflowRow[] = [];
    const { rows } = await this.pool.query<{ id: string }>(
      `SELECT id FROM ${this.w}
       WHERE status = 'running' AND name = ANY($1::text[]) AND locked_until < NOW()
       ORDER BY id LIMIT $2`,
      [names, limit],
    );
    for (const { id } of rows) {
      const row = await this.tx(async (client) => {
        const locked = await client.query<WorkflowRow>(
          `SELECT * FROM ${this.w}
           WHERE id = $1 AND status = 'running' AND locked_until < NOW()
           FOR UPDATE SKIP LOCKED`,
          [id],
        );
        const current = locked.rows[0];
        if (!current) {
          return null;
        }
        if (current.attempts + 1 >= current.max_attempts) {
          return this.finish(client, current.id, "failed", null, STALLED_ERROR);
        }
        const updated = await client.query<WorkflowRow>(
          `UPDATE ${this.w}
           SET status = 'queued', attempts = attempts + 1, available_at = NOW(),
               locked_by = NULL, locked_until = NULL, last_error = $2, updated_at = NOW()
           WHERE id = $1
           RETURNING *`,
          [current.id, STALLED_ERROR],
        );
        await client.query("SELECT pg_notify($1, $2)", [
          this.channel,
          current.name,
        ]);
        return updated.rows[0] ?? null;
      });
      if (row) {
        reaped.push(row);
      }
    }
    return reaped;
  }

  // ------------------------------------------------------------------- steps

  /**
   * Inserts or advances a step, fenced on the lease. A step that is already
   * `completed` or `failed` is never overwritten: the stored row is returned.
   */
  public async recordStep(
    lease: Lease,
    step: StepWrite,
    client?: PoolClient,
  ): Promise<Fenced<StepRow & { db_now: Date }>> {
    const db = client ?? this.pool;
    const result = await db.query<{
      owned: boolean;
      step: (StepRow & { db_now: string }) | null;
    }>(
      `WITH owner AS (
         SELECT id FROM ${this.w}
         WHERE id = $1 AND locked_by = $2 AND status = 'running'
         FOR SHARE
       ), up AS (
         INSERT INTO ${this.ws} AS s
           (workflow_id, step_key, kind, status, attempts, output, error, wake_at,
            signal_name, child_id, completed_at)
         SELECT owner.id, $3, $4, $5, $6, $7::jsonb, $8,
                COALESCE($9::timestamptz, NOW() + $10 * INTERVAL '1 millisecond'),
                $11, $12, CASE WHEN $5 = 'waiting' THEN NULL ELSE NOW() END
         FROM owner
         ON CONFLICT (workflow_id, step_key) DO UPDATE
         SET status = EXCLUDED.status, attempts = EXCLUDED.attempts,
             output = EXCLUDED.output, error = EXCLUDED.error,
             wake_at = EXCLUDED.wake_at, completed_at = EXCLUDED.completed_at,
             updated_at = NOW()
         WHERE s.status = 'waiting'
         RETURNING s.*
       )
       SELECT EXISTS (SELECT 1 FROM owner) AS owned,
              (SELECT to_jsonb(up) || jsonb_build_object('db_now', NOW()) FROM up) AS step`,
      [
        lease.id,
        lease.token,
        step.key,
        step.kind,
        step.status,
        step.attempts,
        step.output,
        step.error,
        step.wakeAt,
        step.wakeAfterMs,
        step.signalName,
        step.childId,
      ],
    );
    const row = result.rows[0];
    if (!row?.owned) {
      return { owned: false };
    }
    if (row.step) {
      return { owned: true, value: reviveStep(row.step) };
    }
    const existing = await db.query<StepRow & { db_now: Date }>(
      `SELECT *, NOW() AS db_now FROM ${this.ws} WHERE workflow_id = $1 AND step_key = $2`,
      [lease.id, step.key],
    );
    return {
      owned: true,
      value: existing.rows[0] as StepRow & { db_now: Date },
    };
  }

  /**
   * Runs `fn` in a transaction and writes the completed checkpoint in the
   * same transaction. The lease fence is taken at the end (just before
   * COMMIT), so a long transaction never blocks the batched heartbeat.
   */
  public async runTransactionStep<T>(
    lease: Lease,
    key: string,
    attempts: number,
    fn: (client: PoolClient) => Promise<T>,
    encode: (value: T) => string,
  ): Promise<Fenced<StepRow>> {
    const client = await this.pool.connect();
    let broken: Error | undefined;
    let userError: unknown;
    try {
      await client.query("BEGIN");
      let output = "";
      let failed = false;
      try {
        output = encode(await fn(client));
      } catch (error) {
        failed = true;
        userError = error;
      }
      if (failed) {
        await client.query("ROLLBACK");
        throw userError;
      }
      const recorded = await this.recordStep(
        lease,
        {
          key,
          kind: "transaction",
          status: "completed",
          attempts,
          output,
          error: null,
          wakeAt: null,
          wakeAfterMs: null,
          signalName: null,
          childId: null,
        },
        client,
      );
      if (!recorded.owned || recorded.value.status !== "completed") {
        // Lost the lease, or another worker already completed this step:
        // undo our writes; the caller uses the stored result.
        await client.query("ROLLBACK");
        return recorded;
      }
      if (recorded.value.attempts !== attempts) {
        // ON CONFLICT kept a row completed by someone else.
        await client.query("ROLLBACK");
        return recorded;
      }
      await client.query("COMMIT");
      return recorded;
    } catch (error) {
      if (error !== userError && isConnectionError(error)) {
        broken = error instanceof Error ? error : new Error(String(error));
      }
      throw error;
    } finally {
      client.release(broken);
    }
  }

  /**
   * Consumes the oldest buffered signal named `name` into step `key`, or
   * records the step as waiting (with an optional timeout). A waiting step
   * whose timeout passed is completed as timed out.
   */
  public async consumeOrWaitSignal(
    lease: Lease,
    key: string,
    name: string,
    timeoutMs: number | null,
  ): Promise<Fenced<StepRow>> {
    return this.tx(async (client) => {
      if (!(await this.lockOwned(client, lease))) {
        return { owned: false };
      }
      const existing = await client.query<StepRow & { timed_out: boolean }>(
        `SELECT *, (wake_at IS NOT NULL AND wake_at <= NOW()) AS timed_out
         FROM ${this.ws} WHERE workflow_id = $1 AND step_key = $2`,
        [lease.id, key],
      );
      const step = existing.rows[0];
      if (step && step.status !== "waiting") {
        return { owned: true, value: step };
      }
      const signal = await client.query<{ id: string; payload: unknown }>(
        `SELECT id, payload FROM ${this.wsig}
         WHERE workflow_id = $1 AND name = $2 AND consumed_by IS NULL
         ORDER BY id LIMIT 1
         FOR UPDATE`,
        [lease.id, name],
      );
      const found = signal.rows[0];
      let write: Pick<StepWrite, "status" | "output">;
      if (found) {
        await client.query(
          `UPDATE ${this.wsig} SET consumed_by = $2, consumed_at = NOW() WHERE id = $1`,
          [found.id, key],
        );
        write = {
          status: "completed",
          output: JSON.stringify({ received: true, payload: found.payload }),
        };
      } else if (step?.timed_out) {
        write = {
          status: "completed",
          output: JSON.stringify({ received: false }),
        };
      } else if (step) {
        return { owned: true, value: step };
      } else {
        write = { status: "waiting", output: null };
      }
      const recorded = await this.recordStep(
        lease,
        {
          key,
          kind: "signal",
          ...write,
          attempts: 0,
          error: null,
          wakeAt: step?.wake_at ?? null,
          wakeAfterMs: step ? null : timeoutMs,
          signalName: name,
          childId: null,
        },
        client,
      );
      return recorded;
    });
  }

  /**
   * Starts a child workflow for step `key`, exactly once: under the parent's
   * row lock, an existing step row means the child was already started.
   */
  public async invokeChild(
    lease: Lease,
    key: string,
    child: NewWorkflow,
  ): Promise<Fenced<StepRow>> {
    return this.tx(async (client) => {
      if (!(await this.lockOwned(client, lease))) {
        return { owned: false };
      }
      const existing = await client.query<StepRow>(
        `SELECT * FROM ${this.ws} WHERE workflow_id = $1 AND step_key = $2`,
        [lease.id, key],
      );
      if (existing.rows[0]) {
        return { owned: true, value: existing.rows[0] };
      }
      const childId = child.id ?? randomUUID();
      await this.insert(
        [{ ...child, id: childId, parentId: lease.id, parentStepKey: key }],
        client,
      );
      return this.recordStep(
        lease,
        {
          key,
          kind: "workflow",
          status: "waiting",
          attempts: 0,
          output: null,
          error: null,
          wakeAt: null,
          wakeAfterMs: null,
          signalName: null,
          childId,
        },
        client,
      );
    });
  }

  /**
   * Starts a child job for step `key`, exactly once: under the parent's row
   * lock, an existing step row means the job was already inserted.
   * `insertJob` inserts it on the same transaction (schema version 7).
   */
  public async invokeChildJob(
    lease: Lease,
    key: string,
    insertJob: (client: PoolClient, childId: string) => Promise<void>,
  ): Promise<Fenced<StepRow>> {
    return this.tx(async (client) => {
      if (!(await this.lockOwned(client, lease))) {
        return { owned: false };
      }
      const existing = await client.query<StepRow>(
        `SELECT * FROM ${this.ws} WHERE workflow_id = $1 AND step_key = $2`,
        [lease.id, key],
      );
      if (existing.rows[0]) {
        return { owned: true, value: existing.rows[0] };
      }
      const childId = randomUUID();
      await insertJob(client, childId);
      return this.recordStep(
        lease,
        {
          key,
          kind: "job",
          status: "waiting",
          attempts: 0,
          output: null,
          error: null,
          wakeAt: null,
          wakeAfterMs: null,
          signalName: null,
          childId,
        },
        client,
      );
    });
  }

  /**
   * Re-reads a waiting job step, resolving it first if its child finished
   * without resolving it (reaped, cancelled, or settled by an older worker).
   */
  public async pollChildJob(
    lease: Lease,
    key: string,
  ): Promise<Fenced<StepRow>> {
    return this.tx(async (client) => {
      if (!(await this.lockOwned(client, lease))) {
        return { owned: false };
      }
      await resolveChildJobSteps(client, this.children, lease.id, key);
      const step = await client.query<StepRow>(
        `SELECT * FROM ${this.ws} WHERE workflow_id = $1 AND step_key = $2`,
        [lease.id, key],
      );
      return { owned: true, value: step.rows[0] as StepRow };
    });
  }

  /**
   * Checkpoints the winner of `ctx.race` under `key` and, in the same
   * transaction, cancels the losing branches' waiting steps so they never
   * wake the workflow or consume a signal. Returns the children those steps
   * were waiting on, for the caller to cancel once this has committed.
   */
  public async recordRace(
    lease: Lease,
    key: string,
    result: { output: string } | { error: string },
    loserKeys: readonly string[],
  ): Promise<
    Fenced<{
      row: StepRow;
      children: { kind: WorkflowStepKind; id: string }[];
    }>
  > {
    return this.tx(async (client) => {
      if (!(await this.lockOwned(client, lease))) {
        return { owned: false };
      }
      const children = await this.cancelWaiting(client, lease.id, loserKeys);
      const recorded = await this.recordStep(
        lease,
        {
          key,
          kind: "race",
          status: "output" in result ? "completed" : "failed",
          attempts: 0,
          output: "output" in result ? result.output : null,
          error: "error" in result ? result.error : null,
          wakeAt: null,
          wakeAfterMs: null,
          signalName: null,
          childId: null,
        },
        client,
      );
      if (!recorded.owned) {
        return recorded;
      }
      return {
        owned: true,
        value: { row: recorded.value, children },
      };
    });
  }

  /** Cancels waits a losing race branch registered after the race was decided. */
  public async cancelSteps(
    lease: Lease,
    keys: readonly string[],
  ): Promise<Fenced<{ kind: WorkflowStepKind; id: string }[]>> {
    return this.tx(async (client) => {
      if (!(await this.lockOwned(client, lease))) {
        return { owned: false };
      }
      return {
        owned: true,
        value: await this.cancelWaiting(client, lease.id, keys),
      };
    });
  }

  private async cancelWaiting(
    client: PoolClient,
    id: string,
    keys: readonly string[],
  ): Promise<{ kind: WorkflowStepKind; id: string }[]> {
    if (keys.length === 0) {
      return [];
    }
    const { rows } = await client.query<{
      kind: WorkflowStepKind;
      child_id: string | null;
    }>(
      `UPDATE ${this.ws}
       SET status = 'cancelled', error = 'Its ctx.race branch lost',
           completed_at = NOW(), updated_at = NOW()
       WHERE workflow_id = $1 AND step_key = ANY($2::text[]) AND status = 'waiting'
       RETURNING kind, child_id`,
      [id, keys],
    );
    return rows
      .filter((r) => r.child_id !== null)
      .map((r) => ({ kind: r.kind, id: r.child_id as string }));
  }

  /** Cancels a child job or workflow left behind by a lost `ctx.race` branch. */
  public async cancelChild(child: {
    kind: WorkflowStepKind;
    id: string;
  }): Promise<void> {
    if (child.kind === "job") {
      await this.cancelJob(child.id);
    } else if (child.kind === "workflow") {
      await this.cancel(child.id);
    }
  }

  /**
   * Resolves and wakes workflows whose child jobs finished without waking
   * them (reaped after a crash, cancelled, or settled by a pre-2.7 worker).
   * Needs schema version 7.
   */
  public async sweepChildJobs(limit = 100): Promise<void> {
    const parents = await findStrandedParents(this.pool, this.children, limit);
    if (parents.length > 0) {
      await resolveParents(this.pool, this.children, parents);
    }
  }

  // ------------------------------------------------------- turn settlement

  /**
   * Parks the workflow on `waitKeys`, unless one of them is already
   * satisfied (a child finished, a signal arrived, a deadline passed while
   * the turn was running), in which case it is re-queued at once. Signals,
   * child completions and this all lock the workflow row first, so a wake
   * can't be lost in between.
   */
  public async suspend(
    lease: Lease,
    waitKeys: readonly string[],
  ): Promise<SuspendResult> {
    const result = await this.tx<SuspendResult>(async (client) => {
      const owned = await this.lockOwned(client, lease);
      if (!owned) {
        return { state: "lease_lost" };
      }
      if (owned.cancel_requested) {
        await this.finish(client, lease.id, "cancelled", null, null);
        return { state: "cancelled" };
      }
      const check = await client.query<{
        ready: boolean;
        wake_at: Date | null;
      }>(
        `SELECT
           COALESCE(BOOL_OR(
             s.status <> 'waiting'
             OR (s.wake_at IS NOT NULL AND s.wake_at <= NOW())
             OR (s.kind = 'signal' AND EXISTS (
                   SELECT 1 FROM ${this.wsig} g
                   WHERE g.workflow_id = s.workflow_id AND g.name = s.signal_name
                     AND g.consumed_by IS NULL))
             OR (s.kind = 'workflow' AND EXISTS (
                   SELECT 1 FROM ${this.w} c
                   WHERE c.id = s.child_id AND c.status IN ${TERMINAL}))
             OR (s.kind = 'job' AND NOT ${childJobActive(this.children)})
           ), FALSE) AS ready,
           MIN(s.wake_at) FILTER (WHERE s.status = 'waiting') AS wake_at
         FROM ${this.ws} s
         WHERE s.workflow_id = $1 AND s.step_key = ANY($2::text[])`,
        [lease.id, waitKeys],
      );
      const { ready, wake_at } = check.rows[0] ?? {
        ready: false,
        wake_at: null,
      };
      await client.query(
        `UPDATE ${this.w}
         SET status = CASE WHEN $2 THEN 'queued' ELSE 'waiting' END,
             available_at = CASE WHEN $2 THEN NOW() ELSE $3::timestamptz END,
             attempts = 0, locked_by = NULL, locked_until = NULL, updated_at = NOW()
         WHERE id = $1`,
        [lease.id, ready, wake_at],
      );
      if (ready) {
        await client.query("SELECT pg_notify($1, $2)", [
          this.channel,
          owned.name,
        ]);
        return { state: "queued" };
      }
      return { state: "waiting", wakeAt: wake_at };
    });
    return result;
  }

  public async complete(lease: Lease, output: string | null): Promise<boolean> {
    return this.finishOwned(lease, "completed", output, null);
  }

  public async failPermanent(lease: Lease, error: string): Promise<boolean> {
    return this.finishOwned(lease, "failed", null, error);
  }

  public async markCancelled(lease: Lease): Promise<boolean> {
    const done = await this.finishOwned(lease, "cancelled", null, null);
    if (done) {
      await this.cancelChildren(lease.id);
    }
    return done;
  }

  /**
   * A turn threw. Re-queue after `delayMs`, or fail once `max_attempts`
   * consecutive turns failed. A turn that made progress starts the count over.
   */
  public async failTurn(
    lease: Lease,
    error: string,
    delayMs: number,
    progressed: boolean,
  ): Promise<{ state: "queued" | "failed" } | null> {
    return this.tx(async (client) => {
      const owned = await this.lockOwned(client, lease);
      if (!owned) {
        return null;
      }
      const attempts = progressed ? 1 : owned.attempts + 1;
      if (attempts >= owned.max_attempts) {
        await this.finish(client, lease.id, "failed", null, error);
        return { state: "failed" };
      }
      await client.query(
        `UPDATE ${this.w}
         SET status = 'queued', attempts = $2, last_error = $3,
             available_at = NOW() + ($4 * INTERVAL '1 millisecond'),
             locked_by = NULL, locked_until = NULL, updated_at = NOW()
         WHERE id = $1`,
        [lease.id, attempts, error, Math.max(0, Math.round(delayMs))],
      );
      if (delayMs <= 0) {
        await client.query("SELECT pg_notify($1, $2)", [
          this.channel,
          owned.name,
        ]);
      }
      return { state: "queued" };
    });
  }

  /** Hands a workflow back after a shutdown interrupted its turn. */
  public async requeue(lease: Lease): Promise<boolean> {
    const result = await this.pool.query(
      `WITH upd AS (
         UPDATE ${this.w}
         SET status = 'queued', available_at = NOW(), locked_by = NULL,
             locked_until = NULL, updated_at = NOW()
         WHERE id = $1 AND locked_by = $2 AND status = 'running'
         RETURNING name
       )
       SELECT pg_notify($3, name) FROM upd`,
      [lease.id, lease.token, this.channel],
    );
    return result.rowCount === 1;
  }

  // ------------------------------------------------------------- external

  /**
   * Stores a signal and wakes the workflow if it is parked on that signal
   * name. One statement, so it is atomic on an autocommit client too.
   */
  public async signal(
    id: string,
    name: string,
    payload: string,
    dedupeKey: string | null,
    client: Queryable = this.pool,
  ): Promise<SignalResult> {
    const result = await client.query<{
      status: WorkflowStatus | null;
      inserted: number;
      woke: number;
    }>(
      `WITH wf AS (
         SELECT id, name, status FROM ${this.w} WHERE id = $1 FOR UPDATE
       ), ins AS (
         INSERT INTO ${this.wsig} (workflow_id, name, payload, dedupe_key)
         SELECT id, $2, $3::jsonb, $4 FROM wf WHERE status NOT IN ${TERMINAL}
         ON CONFLICT DO NOTHING
         RETURNING id
       ), woken AS (
         UPDATE ${this.w} w
         SET status = 'queued', available_at = NOW(), updated_at = NOW()
         FROM wf
         -- Any parked workflow wakes; if it isn't waiting for this name it
         -- parks again after a replay. Checking its steps here would read a
         -- snapshot older than the row lock and could miss a fresh wait.
         WHERE w.id = wf.id AND wf.status = 'waiting' AND EXISTS (SELECT 1 FROM ins)
         RETURNING w.name
       )
       SELECT (SELECT status FROM wf) AS status,
              (SELECT COUNT(*) FROM ins)::int AS inserted,
              (SELECT COUNT(pg_notify($5, name)) FROM woken)::int AS woke`,
      [id, name, payload, dedupeKey, this.channel],
    );
    const row = result.rows[0];
    if (!row?.status) {
      throw new WorkflowNotFoundError(`Workflow ${id} does not exist.`);
    }
    const terminal = ["completed", "failed", "cancelled"].includes(row.status);
    return {
      delivered: !terminal,
      deduplicated: !terminal && row.inserted === 0,
      woke: row.woke > 0,
    };
  }

  /**
   * Cancels a queued or waiting workflow at once, or asks a running one to
   * stop (its `signal` aborts at the next heartbeat). Active children are
   * cancelled too, after the parent's transaction committed.
   */
  public async cancel(id: string): Promise<boolean> {
    const outcome = await this.tx(async (client) => {
      const locked = await client.query<WorkflowRow>(
        `SELECT * FROM ${this.w} WHERE id = $1 FOR UPDATE`,
        [id],
      );
      const row = locked.rows[0];
      if (!row || ["completed", "failed", "cancelled"].includes(row.status)) {
        return false;
      }
      if (row.status === "running") {
        await client.query(
          `UPDATE ${this.w} SET cancel_requested = TRUE, updated_at = NOW() WHERE id = $1`,
          [id],
        );
        return true;
      }
      await this.finish(client, id, "cancelled", null, null);
      return true;
    });
    if (outcome) {
      await this.cancelChildren(id);
    }
    return outcome;
  }

  public async prune(options: {
    olderThanMs: number;
    statuses: readonly WorkflowStatus[];
    name: string | null;
    batchSize: number;
  }): Promise<number> {
    let total = 0;
    for (;;) {
      const result = await this.pool.query(
        `DELETE FROM ${this.w}
         WHERE id IN (
           SELECT id FROM ${this.w}
           WHERE status = ANY($1::text[])
             AND finished_at < NOW() - ($2 * INTERVAL '1 millisecond')
             AND ($3::text IS NULL OR name = $3)
           LIMIT $4
         )`,
        [
          options.statuses,
          options.olderThanMs,
          options.name,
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

  public async metrics(name: string | null): Promise<{
    counts: Record<WorkflowStatus, number>;
    stalled: number;
    oldestQueuedAt: Date | null;
  }> {
    const result = await this.pool.query<
      Record<WorkflowStatus, number> & {
        stalled: number;
        oldest_queued_at: Date | null;
      }
    >(
      `SELECT
         COUNT(*) FILTER (WHERE status = 'queued')::int AS queued,
         COUNT(*) FILTER (WHERE status = 'running')::int AS running,
         COUNT(*) FILTER (WHERE status = 'waiting')::int AS waiting,
         COUNT(*) FILTER (WHERE status = 'completed')::int AS completed,
         COUNT(*) FILTER (WHERE status = 'failed')::int AS failed,
         COUNT(*) FILTER (WHERE status = 'cancelled')::int AS cancelled,
         COUNT(*) FILTER (WHERE status = 'running' AND locked_until < NOW())::int AS stalled,
         MIN(available_at) FILTER (WHERE status = 'queued') AS oldest_queued_at
       FROM ${this.w}
       WHERE ($1::text IS NULL OR name = $1)`,
      [name],
    );
    const row = result.rows[0];
    return {
      counts: {
        queued: row?.queued ?? 0,
        running: row?.running ?? 0,
        waiting: row?.waiting ?? 0,
        completed: row?.completed ?? 0,
        failed: row?.failed ?? 0,
        cancelled: row?.cancelled ?? 0,
      },
      stalled: row?.stalled ?? 0,
      oldestQueuedAt: row?.oldest_queued_at ?? null,
    };
  }

  // ---------------------------------------------------------------- helpers

  private async finishOwned(
    lease: Lease,
    status: "completed" | "failed" | "cancelled",
    output: string | null,
    error: string | null,
  ): Promise<boolean> {
    return this.tx(async (client) => {
      if (!(await this.lockOwned(client, lease))) {
        return false;
      }
      await this.finish(client, lease.id, status, output, error);
      return true;
    });
  }

  /**
   * Moves a locked workflow to a terminal status and, for a child, resolves
   * the parent's waiting step and wakes the parent. Lock order is always
   * child then parent; nothing locks a parent and then its child.
   */
  private async finish(
    client: PoolClient,
    id: string,
    status: "completed" | "failed" | "cancelled",
    output: string | null,
    error: string | null,
  ): Promise<WorkflowRow | null> {
    const updated = await client.query<WorkflowRow>(
      `UPDATE ${this.w}
       SET status = $2, output = $3::jsonb, last_error = COALESCE($4, last_error),
           finished_at = NOW(), available_at = NULL, locked_by = NULL,
           locked_until = NULL, updated_at = NOW()
       WHERE id = $1
       RETURNING *`,
      [id, status, output, error],
    );
    const row = updated.rows[0] ?? null;
    if (!row?.parent_id || !row.parent_step_key) {
      return row;
    }
    await client.query(`SELECT 1 FROM ${this.w} WHERE id = $1 FOR UPDATE`, [
      row.parent_id,
    ]);
    const stepError =
      status === "completed"
        ? null
        : status === "cancelled"
          ? `Child workflow ${id} was cancelled`
          : `Child workflow ${id} failed: ${error ?? "unknown error"}`;
    const resolved = await client.query(
      `UPDATE ${this.ws}
       SET status = $3, output = $4::jsonb, error = $5, completed_at = NOW(), updated_at = NOW()
       WHERE workflow_id = $1 AND step_key = $2 AND status = 'waiting'`,
      [
        row.parent_id,
        row.parent_step_key,
        status === "completed" ? "completed" : "failed",
        output,
        stepError,
      ],
    );
    if ((resolved.rowCount ?? 0) > 0) {
      await client.query(
        `WITH woken AS (
           UPDATE ${this.w}
           SET status = 'queued', available_at = NOW(), updated_at = NOW()
           WHERE id = $1 AND status = 'waiting'
           RETURNING name
         )
         SELECT pg_notify($2, name) FROM woken`,
        [row.parent_id, this.channel],
      );
    }
    return row;
  }

  private async cancelChildren(id: string): Promise<void> {
    const { rows } = await this.pool.query<{ id: string }>(
      `SELECT id FROM ${this.w} WHERE parent_id = $1 AND status NOT IN ${TERMINAL}`,
      [id],
    );
    for (const child of rows) {
      await this.cancel(child.id);
    }
    // Queued child jobs are cancelled; running ones finish, and their
    // outcome is dropped (the parent's step is no longer waiting).
    const jobs = await this.pool.query<{ child_id: string }>(
      `SELECT child_id FROM ${this.ws}
       WHERE workflow_id = $1 AND kind = 'job' AND status = 'waiting'`,
      [id],
    );
    for (const job of jobs.rows) {
      await this.cancelJob(job.child_id);
    }
  }

  private async lockOwned(
    client: PoolClient,
    lease: Lease,
  ): Promise<WorkflowRow | null> {
    const result = await client.query<WorkflowRow>(
      `SELECT * FROM ${this.w}
       WHERE id = $1 AND locked_by = $2 AND status = 'running'
       FOR UPDATE`,
      [lease.id, lease.token],
    );
    return result.rows[0] ?? null;
  }

  private async tx<T>(fn: (client: PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const value = await fn(client);
      await client.query("COMMIT");
      client.release();
      return value;
    } catch (error) {
      try {
        await client.query("ROLLBACK");
        client.release();
      } catch (rollbackError) {
        client.release(
          rollbackError instanceof Error
            ? rollbackError
            : new Error(String(rollbackError)),
        );
      }
      throw error;
    }
  }

  public static toRun(row: WorkflowRow): WorkflowRun {
    return {
      id: row.id,
      name: row.name,
      input: row.input,
      output: row.output ?? null,
      status: row.status,
      priority: row.priority,
      dedupeKey: row.dedupe_key,
      parentId: row.parent_id,
      attempts: row.attempts,
      maxAttempts: row.max_attempts,
      turns: row.turns,
      cancelRequested: row.cancel_requested,
      availableAt: row.available_at,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      startedAt: row.started_at,
      finishedAt: row.finished_at,
      lastError: row.last_error,
    };
  }

  public static toStep(row: StepRow): WorkflowStep {
    return {
      key: row.step_key,
      kind: row.kind,
      status: row.status,
      attempts: row.attempts,
      output: row.output ?? null,
      error: row.error,
      wakeAt: row.wake_at,
      signalName: row.signal_name,
      childId: row.child_id,
      createdAt: row.created_at,
      completedAt: row.completed_at,
    };
  }
}

function isConnectionError(error: unknown): boolean {
  // pg errors from the server carry a SQLSTATE; socket/protocol errors don't.
  return (
    typeof (error as { code?: unknown })?.code !== "string" ||
    (error as { code: string }).code.startsWith("08")
  );
}

/** `to_jsonb` turns timestamps into strings. */
function reviveStep(
  raw: StepRow & { db_now: string },
): StepRow & { db_now: Date } {
  const date = (v: unknown) => (v == null ? null : new Date(v as string));
  return {
    ...raw,
    wake_at: date(raw.wake_at),
    created_at: date(raw.created_at) as Date,
    updated_at: date(raw.updated_at) as Date,
    completed_at: date(raw.completed_at),
    db_now: date(raw.db_now) as Date,
  };
}
