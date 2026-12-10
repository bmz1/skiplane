import type { Pool, PoolClient } from "pg";

import { derivedIdentifier, quoteIdentifier } from "./sql.js";

/**
 * Jobs started by `ctx.invokeJob` carry `parent_workflow_id` and
 * `parent_step_key` (schema version 7). When one finishes, the parent's
 * waiting step is resolved and the parent woken, under the parent's row lock.
 *
 * The worker that settles a child does this in the same transaction (see
 * `PgQueueStore.settleChild`). Everything here is the fallback for children
 * finished some other way: reaped after a crash, cancelled, or settled by a
 * worker from before 2.7. It only reads columns every schema version has
 * (`output` through `to_jsonb`), so it works whatever the job table holds.
 *
 * Lock order is always job row, then workflow row; nothing that holds a
 * workflow row lock waits for a job row.
 */
export interface ChildJobTables {
  jobs: string;
  workflows: string;
  steps: string;
  /** NOTIFY channel workflow workers listen on. */
  workflowChannel: string;
}

export function childJobTables(tableName: string): ChildJobTables {
  return {
    jobs: quoteIdentifier(tableName),
    workflows: quoteIdentifier(derivedIdentifier(tableName, "workflows")),
    steps: quoteIdentifier(derivedIdentifier(tableName, "wf_steps")),
    workflowChannel: derivedIdentifier(tableName, "skiplane_wf"),
  };
}

/** SQL predicate: the child job of step `s` is still queued or processing. */
export function childJobActive(t: ChildJobTables, step = "s"): string {
  return `EXISTS (SELECT 1 FROM ${t.jobs} cj
                  WHERE cj.id = ${step}.child_id AND cj.status IN ('queued', 'processing'))`;
}

/**
 * Resolves the parent's waiting job steps (all of them, or `stepKey`) whose
 * child finished or no longer exists. A missing child counts as completed
 * without output: a pre-2.7 worker deleted it with `removeOnComplete`.
 * The caller must hold the parent's row lock. Returns how many it resolved.
 */
export async function resolveChildJobSteps(
  client: PoolClient,
  t: ChildJobTables,
  parentId: string,
  stepKey: string | null = null,
): Promise<number> {
  const result = await client.query(
    `WITH done AS (
       SELECT s.step_key, s.child_id, cj.status AS job_status,
              to_jsonb(cj) -> 'output' AS job_output, cj.last_error
       FROM ${t.steps} s
       LEFT JOIN ${t.jobs} cj ON cj.id = s.child_id
       WHERE s.workflow_id = $1 AND s.kind = 'job' AND s.status = 'waiting'
         AND ($2::text IS NULL OR s.step_key = $2)
         AND (cj.id IS NULL OR cj.status IN ('completed', 'failed', 'cancelled'))
     )
     UPDATE ${t.steps} s
     SET status = CASE WHEN d.job_status IS NULL OR d.job_status = 'completed'
                       THEN 'completed' ELSE 'failed' END,
         output = CASE WHEN d.job_status = 'completed' THEN d.job_output END,
         error = CASE
                   WHEN d.job_status = 'cancelled' THEN 'Child job ' || d.child_id || ' was cancelled'
                   WHEN d.job_status = 'failed'
                     THEN 'Child job ' || d.child_id || ' failed: ' || COALESCE(d.last_error, 'unknown error')
                 END,
         completed_at = NOW(), updated_at = NOW()
     FROM done d
     WHERE s.workflow_id = $1 AND s.step_key = d.step_key`,
    [parentId, stepKey],
  );
  return result.rowCount ?? 0;
}

/** Re-queues a parked parent. The caller must hold its row lock. */
export async function wakeParent(
  client: PoolClient,
  t: ChildJobTables,
  parentId: string,
): Promise<void> {
  await client.query(
    `WITH woken AS (
       UPDATE ${t.workflows}
       SET status = 'queued', available_at = NOW(), updated_at = NOW()
       WHERE id = $1 AND status = 'waiting'
       RETURNING name
     )
     SELECT pg_notify($2, name) FROM woken`,
    [parentId, t.workflowChannel],
  );
}

/** Locks each parent in turn, resolves its finished child job steps, wakes it. */
export async function resolveParents(
  pool: Pool,
  t: ChildJobTables,
  parentIds: Iterable<string>,
): Promise<void> {
  for (const parentId of new Set(parentIds)) {
    const client = await pool.connect();
    let broken: Error | undefined;
    try {
      await client.query("BEGIN");
      const locked = await client.query(
        `SELECT 1 FROM ${t.workflows} WHERE id = $1 FOR UPDATE`,
        [parentId],
      );
      if (
        (locked.rowCount ?? 0) > 0 &&
        (await resolveChildJobSteps(client, t, parentId)) > 0
      ) {
        await wakeParent(client, t, parentId);
      }
      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK").catch((rollbackError: unknown) => {
        broken =
          rollbackError instanceof Error
            ? rollbackError
            : new Error(String(rollbackError));
      });
      throw error;
    } finally {
      client.release(broken);
    }
  }
}

/**
 * Parents with a waiting job step whose child is no longer active. Cheap:
 * scans only waiting job steps (partial index from migration 7).
 */
export async function findStrandedParents(
  pool: Pool,
  t: ChildJobTables,
  limit: number,
): Promise<string[]> {
  const { rows } = await pool.query<{ workflow_id: string }>(
    `SELECT DISTINCT s.workflow_id FROM ${t.steps} s
     WHERE s.kind = 'job' AND s.status = 'waiting' AND NOT ${childJobActive(t)}
     LIMIT $1`,
    [limit],
  );
  return rows.map((r) => r.workflow_id);
}
