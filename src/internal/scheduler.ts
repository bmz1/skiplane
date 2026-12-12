import { Cron } from "croner";
import type { Pool, PoolClient } from "pg";
import type { Queryable } from "../types.js";

import type { SafeEmitter } from "./emitter.js";
import type { NewJob, PgQueueStore } from "./pg-store.js";
import type { NewWorkflow, PgWorkflowStore } from "./pg-workflow-store.js";
import { derivedIdentifier, quoteIdentifier } from "./sql.js";
import type { WorkerEvents } from "./worker.js";

export type CatchUp = "latest" | "none" | "all";
export type Overlap = "allow" | "skip";

/** A schedule as `new Skiplane({ schedules })` declares it, after defaults. */
export type ScheduleTarget = "job" | "workflow";

export interface ResolvedSchedule {
  name: string;
  target: ScheduleTarget;
  /** Job kind or workflow name. */
  kind: string;
  cron: string;
  timezone: string;
  payload: unknown;
  priority: number;
  maxAttempts: number;
  catchUp: CatchUp;
  overlap: Overlap;
}

export interface ScheduleRow {
  name: string;
  /** Present from schema version 7. */
  target?: ScheduleTarget;
  kind: string;
  cron: string;
  timezone: string;
  payload: unknown;
  priority: number;
  max_attempts: number;
  catch_up: CatchUp;
  overlap: Overlap;
  paused: boolean;
  next_run_at: Date;
  last_run_at: Date | null;
  created_at: Date;
  updated_at: Date;
}

/**
 * Under `catchUp: "none"`, a tick is run only if the scheduler sees it within
 * this long; older ones count as missed (process down, all workers busy).
 */
export const MISSED_TICK_GRACE_MS = 60_000;
/** Per schedule and transaction under `catchUp: "all"`; the rest follow on the next pass. */
const BACKFILL_BATCH_SIZE = 100;
const TICK_BATCH_SIZE = 100;
/** Re-check at least this often, to see schedules resumed or retimed elsewhere. */
const MAX_SLEEP_MS = 60_000;
const LOCKED_RETRY_MS = 250;

export const CATCH_UP_VALUES: readonly CatchUp[] = ["latest", "none", "all"];
export const OVERLAP_VALUES: readonly Overlap[] = ["allow", "skip"];

export function schedulesTableName(tableName: string): string {
  return derivedIdentifier(tableName, "schedules");
}

/** The dedupe key that makes `overlap: "skip"` reuse the active-only dedupe index. */
export function overlapKey(name: string): string {
  return `skiplane:schedule:${name}`;
}

const crons = new Map<string, Cron>();

/** Parses (and caches) a pattern; throws on a bad pattern or time zone. */
export function cronFor(pattern: string, timezone: string): Cron {
  const key = `${timezone}\u0000${pattern}`;
  let cron = crons.get(key);
  if (!cron) {
    try {
      cron = new Cron(pattern, { timezone });
      // croner only checks the time zone when it computes a date.
      cron.nextRun();
    } catch (error) {
      throw new Error(
        `Invalid cron schedule "${pattern}" in time zone "${timezone}": ${
          error instanceof Error ? error.message : String(error)
        }`,
        { cause: error },
      );
    }
    crons.set(key, cron);
  }
  return cron;
}

/** First tick strictly after `after`, or null if the pattern never fires again. */
export function nextTick(
  pattern: string,
  timezone: string,
  after: Date,
): Date | null {
  return cronFor(pattern, timezone).nextRun(after);
}

/** The latest tick at or before `at`. */
function latestTick(cron: Cron, at: Date): Date | null {
  return cron.previousRuns(1, new Date(at.getTime() + 1))[0] ?? null;
}

interface Plan {
  ticks: Date[];
  next: Date | null;
}

/**
 * Which ticks of a due schedule to enqueue now, and where its cursor goes.
 * `row.next_run_at <= now` is the oldest tick not handled yet.
 */
export function planTicks(
  row: Pick<ScheduleRow, "cron" | "timezone" | "catch_up" | "next_run_at">,
  now: Date,
): Plan {
  const cron = cronFor(row.cron, row.timezone);
  if (row.catch_up === "all") {
    const ticks: Date[] = [];
    let tick: Date | null = row.next_run_at;
    while (tick && tick <= now && ticks.length < BACKFILL_BATCH_SIZE) {
      ticks.push(tick);
      tick = cron.nextRun(tick);
    }
    return { ticks, next: tick };
  }
  const latest = latestTick(cron, now);
  // `next_run_at` may not be a tick of the current pattern (bad clock, a
  // hand-edited row): it is still due, and counts as the latest.
  const due = latest && latest >= row.next_run_at ? latest : row.next_run_at;
  const run =
    row.catch_up === "latest" ||
    now.getTime() - due.getTime() <= MISSED_TICK_GRACE_MS;
  return { ticks: run ? [due] : [], next: cron.nextRun(now) };
}

export interface ScheduledRun {
  schedule: string;
  /** Whether the tick enqueued a job or started a workflow. */
  target: ScheduleTarget;
  /** Job kind, or workflow name. */
  kind: string;
  scheduledFor: Date;
  /**
   * Id of the job (or, for a workflow schedule, the workflow) the tick
   * started. Null when `overlap: "skip"` skipped it because a run was active.
   */
  jobId: string | null;
}

/**
 * Stores declared schedules and enqueues their due ticks. Any number of
 * processes may tick at once: due rows are claimed `FOR UPDATE SKIP LOCKED`,
 * and their jobs are inserted in the same transaction that advances
 * `next_run_at`, so each tick is enqueued once.
 */
export class Scheduler {
  public readonly table: string;
  private readonly names: string[];
  private synced?: Promise<void>;
  private ticking?: Promise<void>;
  /** `Date.now()` before which no schedule of ours is due. */
  private nextCheckAt = 0;

  public constructor(
    private readonly pool: Pool,
    private readonly store: PgQueueStore,
    private readonly workflowStore: PgWorkflowStore,
    tableName: string,
    private readonly schedules: readonly ResolvedSchedule[],
    private readonly events: SafeEmitter<WorkerEvents>,
    /** Runs before the first sync, e.g. to validate payloads. */
    private readonly beforeSync: () => Promise<void> = async () => {},
    /** Whether the table has the `target` column (schema version 7). */
    private readonly hasTargets: () => boolean = () => false,
  ) {
    this.table = quoteIdentifier(schedulesTableName(tableName));
    this.names = schedules.map((s) => s.name);
  }

  public get declared(): ReadonlySet<string> {
    return new Set(this.names);
  }

  /** Ms until the next tick is worth checking for; 0 when due now. */
  public get msUntilDue(): number {
    return this.names.length === 0
      ? Number.POSITIVE_INFINITY
      : Math.max(0, this.nextCheckAt - Date.now());
  }

  /** Upserts the declared schedules once per process. */
  public sync(client?: Queryable): Promise<void> {
    // A caller-owned transaction may roll back. Never memoize its upserts.
    if (client && !this.synced) return this.upsert(client);
    this.synced ??= this.upsert().catch((error: unknown) => {
      this.synced = undefined;
      throw error;
    });
    return this.synced;
  }

  /** Enqueues every due tick; concurrent callers share one pass. */
  public tickIfDue(): Promise<void> {
    if (this.msUntilDue > 0) {
      return Promise.resolve();
    }
    this.ticking ??= this.tick().finally(() => {
      this.ticking = undefined;
    });
    return this.ticking;
  }

  private async upsert(client: Queryable = this.pool): Promise<void> {
    if (this.schedules.length === 0) {
      return;
    }
    await this.beforeSync();
    const { rows } = await client.query<{ now: Date }>("SELECT NOW() AS now");
    const now = rows[0]?.now ?? new Date();
    const s = this.schedules;
    // A changed pattern or zone restarts the cursor from now; anything else
    // (payload, options) keeps it, so a deploy doesn't skip or repeat ticks.
    // Without the `target` column (schema < 7) every schedule is a job one.
    const targets =
      client === this.pool
        ? this.hasTargets()
        : (
            await client.query(
              "SELECT 1 FROM pg_attribute WHERE attrelid=$1::regclass AND attname='target' AND NOT attisdropped",
              [this.table],
            )
          ).rowCount === 1;
    const target = (prefix: string) => (targets ? `${prefix}target, ` : "");
    await client.query(
      `INSERT INTO ${this.table} AS s
         (name, ${target("")}kind, cron, timezone, payload, priority, max_attempts,
          catch_up, overlap, next_run_at)
       SELECT name, ${target("")}kind, cron, timezone, payload::jsonb, priority, max_attempts,
              catch_up, overlap, next_run_at
       FROM unnest(
         $1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::int[],
         $7::int[], $8::text[], $9::text[], $10::timestamptz[]${targets ? ", $11::text[]" : ""}
       ) AS i(name, kind, cron, timezone, payload, priority, max_attempts,
              catch_up, overlap, next_run_at${targets ? ", target" : ""})
       ON CONFLICT (name) DO UPDATE SET${targets ? "\n         target = EXCLUDED.target," : ""}
         kind = EXCLUDED.kind,
         payload = EXCLUDED.payload,
         priority = EXCLUDED.priority,
         max_attempts = EXCLUDED.max_attempts,
         catch_up = EXCLUDED.catch_up,
         overlap = EXCLUDED.overlap,
         cron = EXCLUDED.cron,
         timezone = EXCLUDED.timezone,
         next_run_at = CASE
           WHEN s.cron = EXCLUDED.cron AND s.timezone = EXCLUDED.timezone
           THEN s.next_run_at ELSE EXCLUDED.next_run_at END,
         updated_at = NOW()
       WHERE (${target("s.")}s.kind, s.payload, s.priority, s.max_attempts, s.catch_up,
              s.overlap, s.cron, s.timezone)
         IS DISTINCT FROM
             (${target("EXCLUDED.")}EXCLUDED.kind, EXCLUDED.payload, EXCLUDED.priority,
              EXCLUDED.max_attempts, EXCLUDED.catch_up, EXCLUDED.overlap,
              EXCLUDED.cron, EXCLUDED.timezone)`,
      [
        s.map((x) => x.name),
        s.map((x) => x.kind),
        s.map((x) => x.cron),
        s.map((x) => x.timezone),
        s.map((x) => JSON.stringify(x.payload ?? null)),
        s.map((x) => x.priority),
        s.map((x) => x.maxAttempts),
        s.map((x) => x.catchUp),
        s.map((x) => x.overlap),
        // Validated at construction: every declared pattern fires again.
        s.map((x) => nextTick(x.cron, x.timezone, now)),
        ...(targets ? [s.map((x) => x.target)] : []),
      ],
    );
  }

  private async tick(): Promise<void> {
    await this.sync();
    for (;;) {
      const client = await this.pool.connect();
      let runs: ScheduledRun[];
      let more: boolean;
      let releaseError: Error | undefined;
      try {
        await client.query("BEGIN");
        ({ runs, more } = await this.tickBatch(client));
        await client.query("COMMIT");
      } catch (error) {
        await client.query("ROLLBACK").catch((rollbackError: unknown) => {
          releaseError =
            rollbackError instanceof Error
              ? rollbackError
              : new Error(String(rollbackError));
        });
        throw error;
      } finally {
        client.release(releaseError);
      }
      for (const run of runs) {
        this.events.emit("scheduleTicked", run);
      }
      if (!more) {
        return;
      }
    }
  }

  private async tickBatch(
    client: PoolClient,
  ): Promise<{ runs: ScheduledRun[]; more: boolean }> {
    const { rows } = await client.query<ScheduleRow & { db_now: Date }>(
      `SELECT *, NOW() AS db_now FROM ${this.table}
       WHERE name = ANY($1) AND NOT paused AND next_run_at <= NOW()
       ORDER BY next_run_at
       LIMIT $2
       FOR UPDATE SKIP LOCKED`,
      [this.names, TICK_BATCH_SIZE],
    );

    const jobs: NewJob[] = [];
    const workflows: NewWorkflow[] = [];
    const plannedJobs: Omit<ScheduledRun, "jobId">[] = [];
    const plannedWorkflows: Omit<ScheduledRun, "jobId">[] = [];
    const cursors: { name: string; next: Date | null; last: Date | null }[] =
      [];
    for (const row of rows) {
      const { ticks, next } = planTicks(row, row.db_now);
      const target = row.target ?? "job";
      for (const tick of ticks) {
        const dedupeKey = row.overlap === "skip" ? overlapKey(row.name) : null;
        const run = {
          schedule: row.name,
          target,
          kind: row.kind,
          scheduledFor: tick,
        };
        if (target === "workflow") {
          workflows.push({
            id: null,
            name: row.kind,
            input: row.payload,
            priority: row.priority,
            maxAttempts: row.max_attempts,
            dedupeKey,
            runAt: tick,
            delayMs: 0,
            parentId: null,
            parentStepKey: null,
          });
          plannedWorkflows.push(run);
        } else {
          jobs.push({
            kind: row.kind,
            payload: row.payload,
            priority: row.priority,
            maxAttempts: row.max_attempts,
            dedupeKey,
            runAt: tick,
            delayMs: 0,
          });
          plannedJobs.push(run);
        }
      }
      cursors.push({ name: row.name, next, last: ticks.at(-1) ?? null });
    }

    const runs: ScheduledRun[] = [];
    const record = (
      planned: Omit<ScheduledRun, "jobId">[],
      { ids, inserted }: { ids: string[]; inserted: Set<string> },
    ) => {
      planned.forEach((run, i) => {
        const id = ids[i] as string;
        runs.push({ ...run, jobId: inserted.has(id) ? id : null });
      });
    };
    if (jobs.length > 0) {
      record(plannedJobs, await this.store.insert(jobs, client));
    }
    if (workflows.length > 0) {
      record(
        plannedWorkflows,
        await this.workflowStore.insert(workflows, client),
      );
    }

    // A pattern that never fires again pauses its schedule.
    const next = await client.query<{ ms: number | null }>(
      `WITH cursor AS (
         SELECT * FROM unnest($1::text[], $2::timestamptz[], $3::timestamptz[])
           AS c(name, next_run_at, last_run_at)
       ), moved AS (
         UPDATE ${this.table} s SET
           next_run_at = COALESCE(c.next_run_at, s.next_run_at),
           paused = s.paused OR c.next_run_at IS NULL,
           last_run_at = COALESCE(c.last_run_at, s.last_run_at),
           updated_at = NOW()
         FROM cursor c
         WHERE s.name = c.name
         RETURNING s.name, s.next_run_at, s.paused
       )
       SELECT EXTRACT(EPOCH FROM MIN(next_run_at) - NOW()) * 1000 AS ms
       FROM (
         SELECT next_run_at FROM moved WHERE NOT paused
         UNION ALL
         SELECT next_run_at FROM ${this.table}
         WHERE name = ANY($4) AND NOT paused AND name <> ALL($1)
       ) n`,
      [
        cursors.map((c) => c.name),
        cursors.map((c) => c.next),
        cursors.map((c) => c.last),
        this.names,
      ],
    );
    const more = rows.length === TICK_BATCH_SIZE || nextIsDue(next.rows[0]?.ms);
    const ms = Number(next.rows[0]?.ms ?? Number.POSITIVE_INFINITY);
    // Rows locked by another ticker show up here as due: it is handling
    // them, so look again shortly rather than spin.
    const sleepMs = ms <= 0 && rows.length === 0 ? LOCKED_RETRY_MS : ms;
    this.nextCheckAt =
      Date.now() + Math.min(MAX_SLEEP_MS, Math.max(sleepMs, 0));
    return { runs, more: more && rows.length > 0 };
  }
}

function nextIsDue(ms: number | null | undefined): boolean {
  return ms !== null && ms !== undefined && Number(ms) <= 0;
}
