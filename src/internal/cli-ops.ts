/**
 * The CLI's `jobs`, `workflows`, `schedules` and `metrics` commands. Reads
 * use {@link Inspector}; every write calls the public `Skiplane` method of
 * the same name, so the CLI behaves exactly like application code would.
 */
import type { Pool } from "pg";

import { Skiplane } from "../skiplane.js";
import {
  fields,
  json,
  relative,
  table,
  timestamp,
  truncate,
} from "./cli-format.js";
import {
  Inspector,
  JOB_STATUSES,
  type KindMetrics,
  WORKFLOW_STATUSES,
} from "./inspect.js";
import {
  CORE_SCHEMA_VERSION,
  MigrationController,
  SCHEDULES_SCHEMA_VERSION,
  WORKFLOWS_SCHEMA_VERSION,
} from "./migration-controller.js";

export interface OpsIo {
  stdout: (text: string) => void;
  stderr: (text: string) => void;
}

export interface OpsOptions {
  kind?: string[];
  name?: string[];
  status?: string[];
  limit?: string;
  delay?: string;
  payload?: string;
  "dedupe-key"?: string;
  json?: boolean;
}

/** Thrown for bad arguments: the CLI prints usage and exits 2. */
export class UsageError extends Error {}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const DEFAULT_LIMIT = 20;
const MAX_LIMIT = 10_000;

export const NOUNS: Record<string, "jobs" | "workflows" | "schedules"> = {
  job: "jobs",
  jobs: "jobs",
  workflow: "workflows",
  workflows: "workflows",
  wf: "workflows",
  schedule: "schedules",
  schedules: "schedules",
};

export class Ops {
  private readonly skiplane: Skiplane;
  private readonly inspector: Inspector;
  private readonly migrations: MigrationController;

  public constructor(
    private readonly pool: Pool,
    private readonly names: { tableName: string; migrationsTableName: string },
    private readonly options: OpsOptions,
    private readonly io: OpsIo,
  ) {
    // No definitions, no LISTEN, never migrates: retry/cancel/signal only
    // need the tables. Schema checks still apply (SchemaNotMigratedError).
    this.skiplane = new Skiplane({
      pool,
      ...names,
      autoMigrate: false,
      listen: false,
    });
    this.inspector = new Inspector(pool, names.tableName);
    this.migrations = new MigrationController(
      pool,
      names.tableName,
      names.migrationsTableName,
    );
  }

  public async close(): Promise<void> {
    await this.skiplane.close();
  }

  /** Returns the exit code. */
  public async run(
    noun: "jobs" | "workflows" | "schedules" | "metrics",
    verb: string | undefined,
    args: readonly string[],
  ): Promise<number> {
    if (noun === "metrics") {
      return this.metrics();
    }
    const action = verb ?? "list";
    switch (`${noun} ${action}`) {
      case "jobs list":
        return this.listJobs();
      case "jobs show":
        return this.showJob(one(args, "job id"));
      case "jobs retry":
        return this.each(
          ids(args),
          "retried",
          "not failed or cancelled",
          (id) => this.skiplane.requeue(id, { delayMs: this.delayMs() }),
        );
      case "jobs cancel":
        return this.each(ids(args), "cancelled", "not queued", (id) =>
          this.skiplane.cancel(id),
        );
      case "workflows list":
        return this.listWorkflows();
      case "workflows show":
        return this.showWorkflow(one(args, "workflow id"));
      case "workflows cancel":
        return this.each(
          ids(args),
          "cancel requested",
          "already finished",
          (id) => this.skiplane.workflows.cancel(id),
        );
      case "workflows signal":
        return this.signal(args);
      case "schedules list":
        return this.listSchedules();
      case "schedules pause":
        return this.each(names(args), "paused", "no such schedule", (n) =>
          this.skiplane.pauseSchedule(n),
        );
      case "schedules resume":
        return this.each(names(args), "resumed", "no such schedule", (n) =>
          this.skiplane.resumeSchedule(n),
        );
      case "schedules trigger":
        return this.trigger(names(args));
      default:
        throw new UsageError(`Unknown command: ${noun} ${action}`);
    }
  }

  // ------------------------------------------------------------------- jobs

  private async listJobs(): Promise<number> {
    const filter = {
      names: this.options.kind ?? [],
      statuses: this.statuses(JOB_STATUSES),
      limit: this.limit(),
    };
    await this.require(CORE_SCHEMA_VERSION);
    const jobs = await this.inspector.listJobs(filter);
    if (this.options.json) {
      this.io.stdout(`${json(jobs)}\n`);
      return 0;
    }
    const now = await this.inspector.now();
    this.io.stdout(
      table(
        [
          "ID",
          "KIND",
          "STATUS",
          "ATTEMPTS",
          "CREATED",
          "NEXT/FINISHED",
          "LAST ERROR",
        ],
        jobs.map((j) => [
          j.id,
          j.kind,
          j.status,
          `${j.attempts}/${j.maxAttempts}`,
          relative(j.createdAt, now),
          relative(j.finishedAt ?? j.availableAt, now),
          truncate(j.lastError, 60),
        ]),
      ) || "No jobs.\n",
    );
    return 0;
  }

  private async showJob(id: string): Promise<number> {
    await this.require(CORE_SCHEMA_VERSION);
    const job = await this.inspector.getJob(id);
    if (!job) {
      this.io.stderr(`No job ${id}.\n`);
      return 1;
    }
    if (this.options.json) {
      this.io.stdout(`${json(job)}\n`);
      return 0;
    }
    const now = await this.inspector.now();
    this.io.stdout(
      fields([
        ["id", job.id],
        ["kind", job.kind],
        ["status", job.status],
        ["attempts", `${job.attempts}/${job.maxAttempts}`],
        ["priority", String(job.priority)],
        ["dedupe key", job.dedupeKey ?? "-"],
        ["created", timestamp(job.createdAt, now)],
        ["available", timestamp(job.availableAt, now)],
        ["started", timestamp(job.startedAt, now)],
        ["finished", timestamp(job.finishedAt, now)],
        ...(job.status === "processing"
          ? ([
              ["locked by", job.lockedBy ?? "-"],
              ["lease until", timestamp(job.lockedUntil, now)],
            ] as [string, string][])
          : []),
        ["payload", json(job.payload)],
        ...(job.parentWorkflowId
          ? ([["parent workflow", job.parentWorkflowId]] as [string, string][])
          : []),
        ...(job.output !== null
          ? ([["output", json(job.output)]] as [string, string][])
          : []),
        ["last error", job.lastError ?? "-"],
      ]),
    );
    return 0;
  }

  // -------------------------------------------------------------- workflows

  private async listWorkflows(): Promise<number> {
    const filter = {
      names: this.options.name ?? [],
      statuses: this.statuses(WORKFLOW_STATUSES),
      limit: this.limit(),
    };
    await this.require(WORKFLOWS_SCHEMA_VERSION);
    const runs = await this.inspector.listWorkflows(filter);
    if (this.options.json) {
      this.io.stdout(`${json(runs)}\n`);
      return 0;
    }
    const now = await this.inspector.now();
    this.io.stdout(
      table(
        [
          "ID",
          "NAME",
          "STATUS",
          "TURNS",
          "CREATED",
          "WAITING ON",
          "NEXT",
          "LAST ERROR",
        ],
        runs.map((r) => [
          r.id,
          r.name,
          r.status,
          String(r.turns),
          relative(r.createdAt, now),
          r.waitingOn.length === 0
            ? "-"
            : r.waitingOn.map(describeWait).join(", "),
          r.finishedAt ? "-" : relative(r.availableAt, now),
          truncate(r.lastError, 60),
        ]),
      ) || "No workflows.\n",
    );
    return 0;
  }

  private async showWorkflow(id: string): Promise<number> {
    await this.require(WORKFLOWS_SCHEMA_VERSION);
    const run = await this.inspector.getWorkflow(id);
    if (!run) {
      this.io.stderr(`No workflow ${id}.\n`);
      return 1;
    }
    if (this.options.json) {
      this.io.stdout(`${json(run)}\n`);
      return 0;
    }
    const now = await this.inspector.now();
    let out = fields([
      ["id", run.id],
      ["name", run.name],
      [
        "status",
        run.cancelRequested && run.status === "running"
          ? `${run.status} (cancel requested)`
          : run.status,
      ],
      ["turns", String(run.turns)],
      [
        "attempts",
        `${run.attempts}/${run.maxAttempts} consecutive failed turns`,
      ],
      [
        "parent",
        run.parentId ? `${run.parentId} (step ${run.parentStepKey})` : "-",
      ],
      ["dedupe key", run.dedupeKey ?? "-"],
      ["created", timestamp(run.createdAt, now)],
      ["next run", run.finishedAt ? "-" : timestamp(run.availableAt, now)],
      ["finished", timestamp(run.finishedAt, now)],
      ...(run.status === "running"
        ? ([
            ["locked by", run.lockedBy ?? "-"],
            ["lease until", timestamp(run.lockedUntil, now)],
          ] as [string, string][])
        : []),
      ["input", json(run.input)],
      ["output", json(run.output)],
      ["last error", run.lastError ?? "-"],
    ]);
    out += `\nSteps (${run.steps.length})\n`;
    out +=
      table(
        ["KEY", "KIND", "STATUS", "ATTEMPTS", "DETAIL", "COMPLETED"],
        run.steps.map((s) => [
          s.key,
          s.kind,
          s.status,
          String(s.attempts),
          stepDetail(s, now),
          relative(s.completedAt, now),
        ]),
      ) || "  none\n";
    out += `\nSignals (${run.signals.length})\n`;
    out +=
      table(
        ["ID", "NAME", "RECEIVED", "CONSUMED BY", "DEDUPE KEY", "PAYLOAD"],
        run.signals.map((s) => [
          s.id,
          s.name,
          relative(s.createdAt, now),
          s.consumedBy ?? "(buffered)",
          s.dedupeKey ?? "-",
          truncate(JSON.stringify(s.payload), 60),
        ]),
      ) || "  none\n";
    if (run.children.length > 0) {
      out += `\nChildren (${run.children.length})\n`;
      out += table(
        ["ID", "NAME", "STATUS", "STEP"],
        run.children.map((c) => [c.id, c.name, c.status, c.stepKey ?? "-"]),
      );
    }
    this.io.stdout(out);
    return 0;
  }

  private async signal(args: readonly string[]): Promise<number> {
    const [id, name, ...rest] = args;
    if (id === undefined || name === undefined || rest.length > 0) {
      throw new UsageError(
        "Usage: skiplane workflows signal <id> <name> [--payload <json>]",
      );
    }
    assertUuid(id);
    let payload: unknown = null;
    if (this.options.payload !== undefined) {
      try {
        payload = JSON.parse(this.options.payload);
      } catch (error) {
        throw new UsageError(
          `--payload is not valid JSON: ${(error as Error).message}`,
        );
      }
    }
    const result = await this.skiplane.workflows.signal(id, name, payload, {
      dedupeKey: this.options["dedupe-key"],
    });
    if (this.options.json) {
      this.io.stdout(`${json(result, 0)}\n`);
    } else if (!result.delivered) {
      this.io.stdout(`not delivered: workflow ${id} already finished\n`);
    } else {
      this.io.stdout(
        `${result.deduplicated ? "deduplicated" : "delivered"} ${name} to ${id}` +
          `${result.woke ? " (woke it)" : ""}\n`,
      );
    }
    return result.delivered ? 0 : 1;
  }

  // -------------------------------------------------------------- schedules

  private async listSchedules(): Promise<number> {
    const schedules = await this.skiplane.listSchedules();
    if (this.options.json) {
      this.io.stdout(
        `${json(schedules.map(({ declared: _, ...rest }) => rest))}\n`,
      );
      return 0;
    }
    const now = await this.inspector.now();
    this.io.stdout(
      table(
        ["NAME", "KIND", "CRON", "TIMEZONE", "NEXT", "LAST", "STATE"],
        schedules.map((s) => [
          s.name,
          s.kind,
          s.cron,
          s.timezone,
          s.paused ? "-" : relative(s.nextRunAt, now),
          relative(s.lastRunAt, now),
          s.paused ? "paused" : "active",
        ]),
      ) || "No schedules.\n",
    );
    return 0;
  }

  private async trigger(scheduleNames: readonly string[]): Promise<number> {
    let code = 0;
    for (const name of scheduleNames) {
      const result = await this.skiplane.triggerSchedule(name);
      if (result === null) {
        this.io.stderr(`${name}: no such schedule\n`);
        code = 1;
      } else {
        this.io.stdout(
          `${name}: ${result.deduplicated ? "already running as" : "enqueued"} job ${result.id}\n`,
        );
      }
    }
    return code;
  }

  // ---------------------------------------------------------------- metrics

  private async metrics(): Promise<number> {
    const { currentVersion } = await this.migrations.status();
    await this.require(CORE_SCHEMA_VERSION);
    const [jobs, workflows, schedules] = await Promise.all([
      this.inspector.jobMetrics(this.options.kind ?? []),
      currentVersion >= WORKFLOWS_SCHEMA_VERSION
        ? this.inspector.workflowMetrics(this.options.name ?? [])
        : Promise.resolve(null),
      currentVersion >= SCHEDULES_SCHEMA_VERSION
        ? this.skiplane.listSchedules()
        : Promise.resolve(null),
    ]);
    if (this.options.json) {
      this.io.stdout(
        `${json({
          jobs,
          workflows,
          schedules: schedules?.map(({ declared: _, ...rest }) => rest) ?? null,
        })}\n`,
      );
      return 0;
    }
    const now = await this.inspector.now();
    const section = (
      title: string,
      label: string,
      statuses: readonly string[],
      rows: KindMetrics[],
    ) =>
      `${title}\n${
        table(
          [label, ...statuses.map((s) => s.toUpperCase()), "STALLED", "LAG"],
          rows.map((m) => [
            m.name,
            ...statuses.map((s) => String(m.counts[s] ?? 0)),
            String(m.stalled),
            lag(m.oldestQueuedAt, now),
          ]),
        ) || "  none\n"
      }`;
    let out = section("Jobs", "KIND", JOB_STATUSES, jobs);
    if (workflows) {
      out += `\n${section("Workflows", "NAME", WORKFLOW_STATUSES, workflows)}`;
    }
    if (schedules && schedules.length > 0) {
      const paused = schedules.filter((s) => s.paused).length;
      const next = schedules
        .filter((s) => !s.paused)
        .map((s) => s.nextRunAt)
        .sort((a, b) => a.getTime() - b.getTime())[0];
      out += `\nSchedules: ${schedules.length} (${paused} paused), next tick ${relative(next ?? null, now)}\n`;
    }
    this.io.stdout(out);
    return 0;
  }

  // ---------------------------------------------------------------- helpers

  private async each(
    targets: readonly string[],
    done: string,
    skipped: string,
    fn: (target: string) => Promise<boolean>,
  ): Promise<number> {
    let code = 0;
    for (const target of targets) {
      if (await fn(target)) {
        this.io.stdout(`${done} ${target}\n`);
      } else {
        this.io.stderr(`${target}: not found or ${skipped}\n`);
        code = 1;
      }
    }
    return code;
  }

  private async require(version: number): Promise<void> {
    await new MigrationController(
      this.pool,
      this.names.tableName,
      this.names.migrationsTableName,
      version,
    ).verifyNow();
  }

  private statuses(allowed: readonly string[]): string[] {
    const statuses = (this.options.status ?? []).flatMap((s) => s.split(","));
    for (const status of statuses) {
      if (!allowed.includes(status)) {
        throw new UsageError(
          `Unknown status "${status}": expected ${allowed.join(", ")}`,
        );
      }
    }
    return statuses;
  }

  private limit(): number {
    return integer("--limit", this.options.limit, DEFAULT_LIMIT, 1, MAX_LIMIT);
  }

  private delayMs(): number {
    return integer(
      "--delay",
      this.options.delay,
      0,
      0,
      Number.MAX_SAFE_INTEGER,
    );
  }
}

function integer(
  flag: string,
  raw: string | undefined,
  fallback: number,
  min: number,
  max: number,
): number {
  if (raw === undefined) {
    return fallback;
  }
  const n = Number(raw);
  if (!Number.isInteger(n) || n < min || n > max) {
    throw new UsageError(
      `${flag} must be an integer from ${min} to ${max}, got ${raw}`,
    );
  }
  return n;
}

function assertUuid(id: string): void {
  if (!UUID.test(id)) {
    throw new UsageError(`Not a UUID: ${id}`);
  }
}

function one(args: readonly string[], what: string): string {
  if (args.length !== 1 || args[0] === undefined) {
    throw new UsageError(`Expected one ${what}.`);
  }
  assertUuid(args[0]);
  return args[0];
}

function ids(args: readonly string[]): readonly string[] {
  if (args.length === 0) {
    throw new UsageError("Expected at least one id.");
  }
  args.forEach(assertUuid);
  return args;
}

function names(args: readonly string[]): readonly string[] {
  if (args.length === 0) {
    throw new UsageError("Expected at least one schedule name.");
  }
  return args;
}

function lag(oldest: Date | null, now: Date): string {
  if (oldest === null || oldest > now) {
    return "-";
  }
  return relative(oldest, now).replace(" ago", "");
}

function describeWait(w: {
  key: string;
  kind: string;
  signalName: string | null;
}): string {
  switch (w.kind) {
    case "signal":
      return `${w.key} (signal ${w.signalName})`;
    case "sleep":
      return `${w.key} (sleep)`;
    case "workflow":
      return `${w.key} (child)`;
    default:
      return `${w.key} (retry)`;
  }
}

function stepDetail(
  s: {
    status: string;
    kind: string;
    signalName: string | null;
    childId: string | null;
    wakeAt: Date | null;
    error: string | null;
  },
  now: Date,
): string {
  const parts: string[] = [];
  if (s.signalName) parts.push(`signal ${s.signalName}`);
  if (s.childId) parts.push(`child ${s.childId}`);
  if (s.status === "waiting" && s.wakeAt) {
    parts.push(
      `${s.kind === "step" ? "retry" : "wakes"} ${relative(s.wakeAt, now)}`,
    );
  }
  if (s.error) parts.push(truncate(s.error, 60));
  return parts.join(", ") || "-";
}
