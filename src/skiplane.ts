import { Pool } from "pg";

import {
  type AnyJobDefinition,
  type DefinitionByName,
  exponentialBackoff,
  type InputOf,
  type JobOf,
} from "./define-job.js";
import { isWorkflowDefinition } from "./define-workflow.js";
import { DuplicateJobError } from "./errors.js";
import { SafeEmitter } from "./internal/emitter.js";
import {
  CORE_SCHEMA_VERSION,
  JOB_OUTPUT_SCHEMA_VERSION,
  MigrationController,
  type MigrationStatus,
  resolveTableNames,
  SCHEDULES_SCHEMA_VERSION,
  TELEMETRY_SCHEMA_VERSION,
  WORKFLOWS_SCHEMA_VERSION,
} from "./internal/migration-controller.js";
import { Notifier } from "./internal/notifier.js";
import { type NewJob, PgQueueStore } from "./internal/pg-store.js";
import { PgWorkflowStore } from "./internal/pg-workflow-store.js";
import {
  CATCH_UP_VALUES,
  type CatchUp,
  cronFor,
  nextTick,
  OVERLAP_VALUES,
  type Overlap,
  overlapKey,
  type ResolvedSchedule,
  type ScheduleRow,
  Scheduler,
  schedulesTableName,
} from "./internal/scheduler.js";
import {
  clampInt,
  MAX_INT4,
  MAX_TIMER_MS,
  MIN_INT4,
  quoteIdentifier,
} from "./internal/sql.js";
import { validatePayload } from "./internal/standard-schema.js";
import { Worker, type WorkerEvents } from "./internal/worker.js";
import { WorkflowRunner } from "./internal/workflow-runner.js";
import { traced } from "./internal/traced.js";
import type { SkiplaneTelemetry, TraceCarrier } from "./telemetry.js";
import type {
  Backoff,
  Job,
  JobStatus,
  Queryable,
  QueueMetrics,
} from "./types.js";
import { WorkflowClient } from "./workflow-client.js";
import type {
  AnyWorkflowDefinition,
  WorkflowInputOf,
} from "./workflow-types.js";

/**
 * Enqueue `job` on a cron schedule. Declared in code and upserted (by `name`)
 * into the schedules table when the first worker starts; any running worker
 * of any process enqueues each tick once.
 */
export type Schedule<D extends AnyJobDefinition> = {
  /** Unique across the table; renaming creates a new schedule. */
  name: string;
  job: D;
  /**
   * 5 fields (minute precision) or 6 (leading seconds), plus `@hourly`,
   * `@daily`, … `L`, `W` and `#` work too. Parsed by croner.
   */
  cron: string;
  /** IANA zone the pattern is read in, e.g. `"Europe/Budapest"`. Default `"UTC"`. */
  timezone?: string;
  /**
   * Ticks missed while nothing was running (downtime, a long pause):
   * `"latest"` runs the most recent one (default), `"none"` skips them (a
   * tick seen more than a minute late counts as missed), `"all"` runs every
   * one of them, oldest first.
   */
  catchUp?: CatchUp;
  /**
   * `"skip"` drops a tick while the previous run is still queued or
   * processing. Default `"allow"`.
   */
  overlap?: Overlap;
  /** Default: the job's `priority`, else 0. */
  priority?: number;
  /** Default: the job's `maxAttempts`, else `defaultMaxAttempts`. */
  maxAttempts?: number;
} & (undefined extends InputOf<D>
  ? { payload?: InputOf<D> }
  : { payload: InputOf<D> });

/** A `Schedule` for any of `D`'s job kinds. */
export type ScheduleOf<D extends AnyJobDefinition> = D extends AnyJobDefinition
  ? Schedule<D>
  : never;

/**
 * Start `workflow` on a cron schedule. Same options as a job `Schedule`;
 * `overlap: "skip"` skips a tick while the previous run is queued, running
 * or waiting. Requires schema version 7.
 */
export type WorkflowSchedule<D extends AnyWorkflowDefinition> = Omit<
  Schedule<AnyJobDefinition>,
  "job" | "payload" | "priority" | "maxAttempts"
> & {
  workflow: D;
  /** Default: the workflow's `priority`, else 0. */
  priority?: number;
  /** Default: the workflow's `maxAttempts`, else `defaultMaxAttempts`. */
  maxAttempts?: number;
} & (undefined extends WorkflowInputOf<D>
    ? { input?: WorkflowInputOf<D> }
    : { input: WorkflowInputOf<D> });

/** A `WorkflowSchedule` for any of `D`'s workflows. */
export type WorkflowScheduleOf<D extends AnyWorkflowDefinition> =
  D extends AnyWorkflowDefinition ? WorkflowSchedule<D> : never;

export interface ScheduleInfo {
  name: string;
  /** What each tick starts. */
  target: "job" | "workflow";
  /** Job kind, or workflow name when `target` is `"workflow"`. */
  kind: string;
  cron: string;
  timezone: string;
  payload: unknown;
  catchUp: CatchUp;
  overlap: Overlap;
  paused: boolean;
  /** Oldest tick not enqueued yet. */
  nextRunAt: Date;
  /** Tick most recently enqueued. */
  lastRunAt: Date | null;
  /**
   * Whether this instance declares it. Rows no instance declares any more
   * (a renamed or deleted schedule) are never ticked; `removeSchedule()` them.
   */
  declared: boolean;
}

export interface SkiplaneOptions<
  J extends readonly AnyJobDefinition[],
  W extends readonly AnyWorkflowDefinition[] = readonly [],
> {
  /** Every job kind this instance can enqueue or run. Names must be unique. */
  jobs?: J;
  /**
   * Every durable workflow this instance can start or run. Names must be
   * unique. Requires schema version 5 (applied by `autoMigrate`, or
   * `npx skiplane migrate`).
   */
  workflows?: W;
  /**
   * Cron schedules, ticked by this instance's workers. Each enqueues a job
   * (`job`) or starts a workflow (`workflow`). Requires schema version 4,
   * or 7 if any starts a workflow (applied by `autoMigrate`, or
   * `npx skiplane migrate`).
   */
  schedules?: readonly (
    | ScheduleOf<J[number]>
    | WorkflowScheduleOf<W[number]>
  )[];
  connectionString?: string;
  pool?: Pool;
  tableName?: string;
  migrationsTableName?: string;
  /**
   * Run migrations on first use. Default `true`. Set `false` to apply them
   * yourself (`npx skiplane migrate`, `runMigrations()`, or the SQL from
   * `npx skiplane sql` in Flyway/Liquibase/…): Skiplane then only checks the
   * schema version and throws `SchemaNotMigratedError` if it's behind.
   */
  autoMigrate?: boolean;
  /** Default for jobs without `maxAttempts`. Default 5. */
  defaultMaxAttempts?: number;
  /** Default for jobs without `backoff`. Default `exponentialBackoff()`. */
  backoff?: Backoff;
  /**
   * Visibility timeout: a claimed job is re-queued if its worker stops
   * renewing the lease for this long. Renewed every `leaseMs / 3`. Default 30s.
   */
  leaseMs?: number;
  /** Fallback poll interval. With `listen`, new jobs start immediately. Default 1000. */
  pollIntervalMs?: number;
  /**
   * Wake workers with LISTEN/NOTIFY. Uses one pool connection while workers
   * run. Disable behind PgBouncer in transaction mode. Default `true`.
   */
  listen?: boolean;
  /**
   * Traces and metrics for enqueues, job attempts, workflow turns and steps:
   * `telemetry: openTelemetry()` from `skiplane/otel`. Trace context is
   * stored with each job and workflow, so a handler's spans join the trace
   * that enqueued it. Requires schema version 6. Default: off, at no cost.
   */
  telemetry?: SkiplaneTelemetry;
}

export interface EnqueueOptions {
  /** Absolute run time. Mutually exclusive with `delayMs`. */
  runAt?: Date;
  /** Delay relative to the database clock (avoids app/DB clock skew). */
  delayMs?: number;
  /** Higher runs first. Default: the job's `priority`, else 0. */
  priority?: number;
  maxAttempts?: number;
  /**
   * While a job with the same kind and key is queued or processing, enqueue
   * returns that job's id (`deduplicated: true`) instead of inserting.
   */
  dedupeKey?: string;
  /**
   * Enqueue on this client, typically a `PoolClient` inside your own
   * transaction. The job (and its NOTIFY) only exists if you COMMIT.
   */
  client?: Queryable;
}

export interface EnqueueResult {
  id: string;
  /** True when an active job with the same `dedupeKey` already existed. */
  deduplicated: boolean;
}

export interface WorkOptions<
  TName extends string = string,
  TWorkflow extends string = string,
> {
  /**
   * Job kinds this worker runs. Default: all registered kinds, unless only
   * `workflows` is given.
   */
  kinds?: readonly TName[];
  /**
   * Workflows this worker runs, sharing `concurrency` with its jobs. Default:
   * all registered workflows, unless only `kinds` is given.
   */
  workflows?: readonly TWorkflow[];
  /** Jobs run in parallel by this worker. Default 1. */
  concurrency?: number;
  pollIntervalMs?: number;
  /** Aborting it is equivalent to `worker.stop()`. */
  signal?: AbortSignal;
}

type AnySchedule =
  | ScheduleOf<AnyJobDefinition>
  | WorkflowScheduleOf<AnyWorkflowDefinition>;

/** @internal Used by `skiplane/effect` after `Schema.encodeEffect` already validated. */
export const SKIP_ENQUEUE_VALIDATION = Symbol("skiplane.skipEnqueueValidation");

export type { Worker };

type Defs<J extends readonly AnyJobDefinition[]> = J[number];
type Names<J extends readonly AnyJobDefinition[]> = Defs<J>["name"];
type WorkflowNames<W extends readonly AnyWorkflowDefinition[]> =
  W[number]["name"];

type WithJob<E, TJob> = { [P in keyof E]: P extends "job" ? TJob : E[P] };

/** A job whose stored payload failed its schema: the raw JSON, untyped. */
type UndecodedJob<TJob extends Job> = Job<unknown, TJob["kind"]>;

export type SkiplaneEvents<TJob extends Job> = {
  [K in keyof WorkerEvents]: K extends "jobStalled"
    ? // The reaper emits the stored row as is, before any decoding.
      WithJob<WorkerEvents[K], UndecodedJob<TJob>>
    : K extends "jobFailed"
      ? // Narrow on `payloadDecoded` before reading `job.payload`.
          | (WithJob<WorkerEvents[K], TJob> & { payloadDecoded: true })
          | (WithJob<WorkerEvents[K], UndecodedJob<TJob>> & {
              payloadDecoded: false;
            })
      : WithJob<WorkerEvents[K], TJob>;
};

/**
 * A typed registry of job kinds backed by one Postgres table.
 *
 * ```ts
 * const skiplane = new Skiplane({ pool, jobs: [sendEmail, buildReport] });
 * await skiplane.enqueue(sendEmail, { to: "a@b.c" });
 * await using worker = skiplane.work({ concurrency: 10 });
 * ```
 */
export class Skiplane<
  const J extends readonly AnyJobDefinition[] = readonly [],
  const W extends readonly AnyWorkflowDefinition[] = readonly [],
> implements AsyncDisposable
{
  /** Start, signal, inspect and cancel durable workflows. */
  public readonly workflows: WorkflowClient<W>;
  private readonly workflowStore: PgWorkflowStore;
  private readonly workflowRunner: WorkflowRunner;
  private readonly workflowDefinitions = new Map<
    string,
    AnyWorkflowDefinition
  >();
  private readonly workflowsMigrations: MigrationController;
  private readonly childJobsMigrations: MigrationController;
  private readonly pool: Pool;
  private readonly ownsPool: boolean;
  private readonly store: PgQueueStore;
  private readonly migrations: MigrationController;
  private readonly notifier?: Notifier;
  private readonly scheduler?: Scheduler;
  private readonly schedulesTable: string;
  private readonly schedulesMigrations: MigrationController;
  private readonly definitions = new Map<string, AnyJobDefinition>();
  private readonly events = new SafeEmitter<WorkerEvents>();
  private readonly telemetry?: SkiplaneTelemetry;
  private readonly workers = new Set<Worker>();
  private closePromise?: Promise<void>;
  private closed = false;
  private readonly settings: {
    autoMigrate: boolean;
    defaultMaxAttempts: number;
    backoff: Backoff;
    leaseMs: number;
    pollIntervalMs: number;
  };

  public constructor(options: SkiplaneOptions<J, W>) {
    const connectionString =
      options.connectionString ??
      process.env.POSTGRES_URL ??
      process.env.DATABASE_URL;
    if (!options.pool && !connectionString) {
      throw new Error(
        "A connection string is required when no Pool instance is provided.",
      );
    }
    this.pool = options.pool ?? new Pool({ connectionString });
    this.ownsPool = options.pool === undefined;
    if (this.ownsPool) {
      this.pool.on("error", (error) => this.events.emit("error", { error }));
    }

    for (const definition of options.jobs ?? []) {
      if (isWorkflowDefinition(definition)) {
        throw new Error(
          `"${(definition as { name: string }).name}" is a workflow: pass it in \`workflows\`, not \`jobs\`.`,
        );
      }
      if (this.definitions.has(definition.name)) {
        throw new Error(`Duplicate job name: ${definition.name}`);
      }
      this.definitions.set(definition.name, definition);
    }
    for (const definition of options.workflows ?? []) {
      if (!isWorkflowDefinition(definition)) {
        throw new Error(
          `"${(definition as { name: string }).name}" is not a workflow: define it with defineWorkflow().`,
        );
      }
      if (this.workflowDefinitions.has(definition.name)) {
        throw new Error(`Duplicate workflow name: ${definition.name}`);
      }
      this.workflowDefinitions.set(definition.name, definition);
    }

    const { tableName, migrationsTableName } = resolveTableNames(options);

    this.settings = {
      autoMigrate: options.autoMigrate ?? true,
      defaultMaxAttempts: clampInt(
        "defaultMaxAttempts",
        options.defaultMaxAttempts,
        5,
        1,
        MAX_INT4,
      ),
      backoff: options.backoff ?? exponentialBackoff(),
      leaseMs: clampInt("leaseMs", options.leaseMs, 30_000, 100, MAX_TIMER_MS),
      pollIntervalMs: clampInt(
        "pollIntervalMs",
        options.pollIntervalMs,
        1_000,
        10,
        MAX_TIMER_MS,
      ),
    };
    this.telemetry = options.telemetry;
    const traced = this.telemetry !== undefined;
    this.store = new PgQueueStore(this.pool, tableName, traced);
    this.schedulesTable = quoteIdentifier(schedulesTableName(tableName));
    const schedules = this.resolveSchedules(options.schedules ?? []);
    const hasWorkflows = this.workflowDefinitions.size > 0;
    // Each feature needs its own schema version; nothing more is required.
    const requiredVersion = Math.max(
      CORE_SCHEMA_VERSION,
      schedules.length > 0 ? SCHEDULES_SCHEMA_VERSION : 0,
      hasWorkflows ? WORKFLOWS_SCHEMA_VERSION : 0,
      traced ? TELEMETRY_SCHEMA_VERSION : 0,
      [...this.definitions.values()].some((d) => d.output) ||
        schedules.some((d) => d.target === "workflow")
        ? JOB_OUTPUT_SCHEMA_VERSION
        : 0,
    );
    this.migrations = new MigrationController(
      this.pool,
      tableName,
      migrationsTableName,
      requiredVersion,
    );
    const controllerFor = (version: number) =>
      requiredVersion >= version
        ? this.migrations
        : new MigrationController(
            this.pool,
            tableName,
            migrationsTableName,
            version,
          );
    this.workflowsMigrations = controllerFor(WORKFLOWS_SCHEMA_VERSION);
    this.childJobsMigrations = controllerFor(JOB_OUTPUT_SCHEMA_VERSION);
    this.workflowStore = new PgWorkflowStore(
      this.pool,
      tableName,
      traced,
      (id) => this.store.cancel(id),
    );
    this.workflowRunner = new WorkflowRunner({
      store: this.workflowStore,
      definitions: this.workflowDefinitions,
      jobs: this.definitions,
      jobStore: this.store,
      ensureChildJobs: () =>
        this.childJobsMigrations.ensure({ apply: this.settings.autoMigrate }),
      defaultBackoff: this.settings.backoff,
      defaultMaxAttempts: this.settings.defaultMaxAttempts,
      events: this.events,
      telemetry: this.telemetry,
    });
    this.workflows = new WorkflowClient<W>({
      store: this.workflowStore,
      definitions: this.workflowDefinitions,
      defaultMaxAttempts: this.settings.defaultMaxAttempts,
      telemetry: this.telemetry,
      ensureMigrations: () =>
        this.workflowsMigrations.ensure({ apply: this.settings.autoMigrate }),
      assertOpen: (operation) => this.assertOpen(operation),
    });
    this.schedulesMigrations = controllerFor(SCHEDULES_SCHEMA_VERSION);
    if (schedules.length > 0) {
      this.scheduler = new Scheduler(
        this.pool,
        this.store,
        this.workflowStore,
        tableName,
        schedules,
        this.events,
        () => this.validateSchedules(options.schedules ?? []),
        () => this.schemaAtLeast(JOB_OUTPUT_SCHEMA_VERSION),
      );
    }
    if (options.listen ?? true) {
      this.notifier = new Notifier(
        this.pool,
        hasWorkflows
          ? [this.store.channel, this.workflowStore.channel]
          : [this.store.channel],
        (error) => this.events.emit("error", { error }),
      );
    }
  }

  public on<K extends keyof SkiplaneEvents<JobOf<Defs<J>>>>(
    event: K,
    listener: (payload: SkiplaneEvents<JobOf<Defs<J>>>[K]) => void,
  ): this {
    this.events.on(event, listener as (payload: WorkerEvents[K]) => void);
    return this;
  }

  public off<K extends keyof SkiplaneEvents<JobOf<Defs<J>>>>(
    event: K,
    listener: (payload: SkiplaneEvents<JobOf<Defs<J>>>[K]) => void,
  ): this {
    this.events.off(event, listener as (payload: WorkerEvents[K]) => void);
    return this;
  }

  public once<K extends keyof SkiplaneEvents<JobOf<Defs<J>>>>(
    event: K,
    listener: (payload: SkiplaneEvents<JobOf<Defs<J>>>[K]) => void,
  ): this {
    this.events.once(event, listener as (payload: WorkerEvents[K]) => void);
    return this;
  }

  public async runMigrations(): Promise<void> {
    this.assertOpen("runMigrations");
    return this.migrations.run();
  }

  /** Applied and required schema versions. Never changes the schema. */
  public async migrationStatus(): Promise<MigrationStatus> {
    this.assertOpen("migrationStatus");
    return this.migrations.status();
  }

  /**
   * Throws `SchemaNotMigratedError` if the schema is behind. Call it at boot
   * with `autoMigrate: false` to fail fast instead of on the first enqueue.
   * Never changes the schema, whatever `autoMigrate` is.
   */
  public async verifyMigrations(): Promise<void> {
    this.assertOpen("verifyMigrations");
    return this.migrations.verifyNow();
  }

  public enqueue<D extends Defs<J>>(
    job: D,
    payload: InputOf<D>,
    options?: EnqueueOptions,
  ): Promise<EnqueueResult>;
  public enqueue<N extends Names<J>>(
    name: N,
    payload: InputOf<DefinitionByName<Defs<J>, N>>,
    options?: EnqueueOptions,
  ): Promise<EnqueueResult>;
  public async enqueue(
    job: AnyJobDefinition | string,
    payload: unknown,
    options: EnqueueOptions = {},
  ): Promise<EnqueueResult> {
    this.assertOpen("enqueue");
    const definition = this.resolve(job);
    const row = await this.prepare(definition, payload, options);
    await this.ensureMigrations();
    if (this.telemetry) {
      return traced(
        this.telemetry.enqueue({
          type: "job",
          name: definition.name,
          operation: "enqueue",
          count: 1,
        }),
        (scope) =>
          this.insertOne(
            definition,
            { ...row, traceContext: scope.carrier },
            options,
          ),
        (result) => ({
          outcome: result.deduplicated ? "deduplicated" : "completed",
          attributes: { "skiplane.job.id": result.id },
        }),
      );
    }
    return this.insertOne(definition, row, options);
  }

  private async insertOne(
    definition: AnyJobDefinition,
    row: NewJob,
    options: EnqueueOptions,
  ): Promise<EnqueueResult> {
    // A dedupe hit can race with the existing job finishing: try again.
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const { ids, inserted } = await this.store.insert([row], options.client);
      const id = ids[0] as string;
      if (inserted.has(id)) {
        return { id, deduplicated: false };
      }
      if (row.dedupeKey === null) {
        throw new DuplicateJobError(`Job ${id} could not be inserted.`);
      }
      const existing = await this.store.findActiveByDedupeKey(
        definition.name,
        row.dedupeKey,
        options.client,
      );
      if (existing) {
        return { id: existing, deduplicated: true };
      }
    }
    throw new DuplicateJobError(
      `Could not enqueue ${definition.name} with dedupeKey ${row.dedupeKey}.`,
    );
  }

  /** Inserts many jobs of one kind in a single round trip. */
  public enqueueMany<D extends Defs<J>>(
    job: D,
    payloads: readonly InputOf<D>[],
    options?: Omit<EnqueueOptions, "dedupeKey">,
  ): Promise<string[]>;
  public enqueueMany<N extends Names<J>>(
    name: N,
    payloads: readonly InputOf<DefinitionByName<Defs<J>, N>>[],
    options?: Omit<EnqueueOptions, "dedupeKey">,
  ): Promise<string[]>;
  public async enqueueMany(
    job: AnyJobDefinition | string,
    payloads: readonly unknown[],
    options: Omit<EnqueueOptions, "dedupeKey"> = {},
  ): Promise<string[]> {
    this.assertOpen("enqueueMany");
    if (payloads.length === 0) {
      return [];
    }
    const definition = this.resolve(job);
    const rows = await Promise.all(
      payloads.map((payload) => this.prepare(definition, payload, options)),
    );
    await this.ensureMigrations();
    if (this.telemetry) {
      return traced(
        this.telemetry.enqueue({
          type: "job",
          name: definition.name,
          operation: "enqueueMany",
          count: rows.length,
        }),
        async (scope) => {
          for (const row of rows) row.traceContext = scope.carrier;
          return (await this.store.insert(rows, options.client)).ids;
        },
        () => ({ outcome: "completed" }),
      );
    }
    const { ids } = await this.store.insert(rows, options.client);
    return ids;
  }

  /** Starts a worker. Call several times for different kinds/concurrency. */
  public work(options: WorkOptions<Names<J>, WorkflowNames<W>> = {}): Worker {
    this.assertOpen("work");
    const onlyWorkflows =
      options.kinds === undefined && options.workflows !== undefined;
    const onlyKinds =
      options.workflows === undefined && options.kinds !== undefined;
    const kinds: readonly string[] =
      options.kinds ?? (onlyWorkflows ? [] : [...this.definitions.keys()]);
    const workflowNames: readonly string[] =
      options.workflows ??
      (onlyKinds ? [] : [...this.workflowDefinitions.keys()]);
    for (const kind of kinds) {
      if (!this.definitions.has(kind)) {
        throw new Error(`Unknown job kind: ${kind}`);
      }
    }
    for (const name of workflowNames) {
      if (!this.workflowDefinitions.has(name)) {
        throw new Error(`Unknown workflow: ${name}`);
      }
    }
    if (kinds.length === 0 && workflowNames.length === 0) {
      throw new Error("A worker needs at least one job kind or workflow.");
    }

    const worker = new Worker({
      store: this.store,
      definitions: this.definitions,
      kinds,
      concurrency: clampInt("concurrency", options.concurrency, 1, 1, MAX_INT4),
      pollIntervalMs: clampInt(
        "pollIntervalMs",
        options.pollIntervalMs,
        this.settings.pollIntervalMs,
        10,
        MAX_TIMER_MS,
      ),
      leaseMs: this.settings.leaseMs,
      defaultBackoff: this.settings.backoff,
      ensureReady: () => this.ensureMigrations(),
      events: this.events,
      notifier: this.notifier,
      scheduler: this.scheduler,
      telemetry: this.telemetry,
      workflows:
        workflowNames.length > 0
          ? {
              store: this.workflowStore,
              runner: this.workflowRunner,
              names: workflowNames,
              sweepChildJobs: async () => {
                if (this.schemaAtLeast(JOB_OUTPUT_SCHEMA_VERSION)) {
                  await this.workflowStore.sweepChildJobs();
                }
              },
            }
          : undefined,
      externalSignal: options.signal,
      onStop: () => {
        this.workers.delete(worker);
      },
    });
    if (!options.signal?.aborted) {
      this.workers.add(worker);
    }
    return worker;
  }

  /** The job with its payload decoded by the kind's schema. */
  public async getJob(id: string): Promise<JobOf<Defs<J>> | null> {
    this.assertOpen("getJob");
    await this.ensureMigrations();
    const row = await this.store.getJob(id);
    if (!row) {
      return null;
    }
    const job = PgQueueStore.toJob(row);
    const schema = this.definitions.get(job.kind)?.schema;
    if (schema) {
      job.payload = await validatePayload(schema, job.payload);
    }
    return job as JobOf<Defs<J>>;
  }

  /** Cancels a queued job. Returns false if it is not (or no longer) queued. */
  public async cancel(id: string): Promise<boolean> {
    this.assertOpen("cancel");
    await this.ensureMigrations();
    return this.store.cancel(id);
  }

  /** Re-queues a failed or cancelled job with its attempts reset. */
  public async retry(
    id: string,
    options: { runAt?: Date; delayMs?: number } = {},
  ): Promise<boolean> {
    this.assertOpen("retry");
    if (options.runAt && options.delayMs !== undefined) {
      throw new Error("Pass either runAt or delayMs, not both.");
    }
    const delayMs = clampInt("delayMs", options.delayMs, 0, 0);
    await this.ensureMigrations();
    return this.store.requeue(id, options.runAt ?? null, delayMs);
  }

  /** Deletes finished jobs older than `olderThanMs` (by `finishedAt`). */
  public async prune(options: {
    olderThanMs: number;
    statuses?: readonly Extract<
      JobStatus,
      "completed" | "failed" | "cancelled"
    >[];
    kind?: Names<J>;
    batchSize?: number;
  }): Promise<number> {
    this.assertOpen("prune");
    const olderThanMs = clampInt("olderThanMs", options.olderThanMs, 0, 0);
    const batchSize = clampInt(
      "batchSize",
      options.batchSize,
      10_000,
      1,
      MAX_INT4,
    );
    await this.ensureMigrations();
    return this.store.prune({
      olderThanMs,
      statuses: options.statuses ?? ["completed", "cancelled"],
      kind: options.kind ?? null,
      batchSize,
    });
  }

  public async metrics(kind?: Names<J>): Promise<QueueMetrics> {
    this.assertOpen("metrics");
    await this.ensureMigrations();
    return this.store.metrics(kind ?? null);
  }

  /** Every schedule in the table, including ones this instance doesn't declare. */
  public async listSchedules(): Promise<ScheduleInfo[]> {
    this.assertOpen("listSchedules");
    await this.ensureSchedules();
    const { rows } = await this.pool.query<ScheduleRow>(
      `SELECT * FROM ${this.schedulesTable} ORDER BY name`,
    );
    const declared = this.scheduler?.declared ?? new Set<string>();
    return rows.map((row) => ({
      name: row.name,
      target: row.target ?? "job",
      kind: row.kind,
      cron: row.cron,
      timezone: row.timezone,
      payload: row.payload,
      catchUp: row.catch_up,
      overlap: row.overlap,
      paused: row.paused,
      nextRunAt: row.next_run_at,
      lastRunAt: row.last_run_at,
      declared: declared.has(row.name),
    }));
  }

  /**
   * Stops enqueuing ticks until `resumeSchedule()`, for every process. Survives
   * deploys: redeclaring a schedule doesn't resume it. False if it doesn't exist.
   */
  public async pauseSchedule(name: string): Promise<boolean> {
    this.assertOpen("pauseSchedule");
    await this.ensureSchedules();
    const result = await this.pool.query(
      `UPDATE ${this.schedulesTable} SET paused = TRUE, updated_at = NOW()
       WHERE name = $1`,
      [name],
    );
    return (result.rowCount ?? 0) > 0;
  }

  /** Resumes from the next tick after now: ticks missed while paused are skipped. */
  public async resumeSchedule(name: string): Promise<boolean> {
    this.assertOpen("resumeSchedule");
    await this.ensureSchedules();
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const { rows } = await client.query<ScheduleRow & { db_now: Date }>(
        `SELECT *, NOW() AS db_now FROM ${this.schedulesTable}
         WHERE name = $1 FOR UPDATE`,
        [name],
      );
      const row = rows[0];
      const next = row ? nextTick(row.cron, row.timezone, row.db_now) : null;
      if (row && next) {
        await client.query(
          `UPDATE ${this.schedulesTable}
           SET paused = FALSE, next_run_at = $2, updated_at = NOW()
           WHERE name = $1`,
          [name, next],
        );
      }
      await client.query("COMMIT");
      return next !== null;
    } catch (error) {
      await client.query("ROLLBACK").catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  /**
   * Deletes a schedule's row. A schedule this or another running instance
   * still declares comes back when that instance next starts.
   */
  public async removeSchedule(name: string): Promise<boolean> {
    this.assertOpen("removeSchedule");
    await this.ensureSchedules();
    const result = await this.pool.query(
      `DELETE FROM ${this.schedulesTable} WHERE name = $1`,
      [name],
    );
    return (result.rowCount ?? 0) > 0;
  }

  /**
   * Enqueues a run now with the schedule's payload and options, honouring
   * `overlap`. Doesn't move the schedule. Null if the schedule doesn't exist.
   */
  public async triggerSchedule(
    name: string,
    options: { client?: Queryable } = {},
  ): Promise<EnqueueResult | null> {
    this.assertOpen("triggerSchedule");
    await this.ensureSchedules();
    const client = options.client ?? this.pool;
    const { rows } = await client.query<ScheduleRow>(
      `SELECT * FROM ${this.schedulesTable} WHERE name = $1`,
      [name],
    );
    const row = rows[0];
    if (!row) {
      return null;
    }
    const dedupeKey = row.overlap === "skip" ? overlapKey(row.name) : null;
    if (row.target === "workflow") {
      return this.triggerWorkflowSchedule(row, dedupeKey, client);
    }
    const insert = (traceContext: NewJob["traceContext"]) =>
      this.store.insert(
        [
          {
            kind: row.kind,
            payload: row.payload,
            priority: row.priority,
            maxAttempts: row.max_attempts,
            dedupeKey,
            runAt: null,
            delayMs: 0,
            traceContext,
          },
        ],
        client,
      );
    const { ids, inserted } = this.telemetry
      ? await traced(
          this.telemetry.enqueue({
            type: "job",
            name: row.kind,
            operation: "triggerSchedule",
            count: 1,
          }),
          (scope) => insert(scope.carrier),
          (result) => ({
            outcome: result.inserted.size > 0 ? "completed" : "deduplicated",
            attributes: { "skiplane.schedule.name": name },
          }),
        )
      : await insert(null);
    const id = ids[0] as string;
    if (inserted.has(id) || dedupeKey === null) {
      return { id, deduplicated: false };
    }
    const existing = await this.store.findActiveByDedupeKey(
      row.kind,
      dedupeKey,
      client,
    );
    // The active run finished in between: it's fine to report no new run.
    return { id: existing ?? id, deduplicated: true };
  }

  private async triggerWorkflowSchedule(
    row: ScheduleRow,
    dedupeKey: string | null,
    client: Queryable,
  ): Promise<EnqueueResult> {
    await this.workflowsMigrations.ensure({ apply: this.settings.autoMigrate });
    const insert = (traceContext: TraceCarrier | null) =>
      this.workflowStore.insert(
        [
          {
            id: null,
            name: row.kind,
            input: row.payload,
            priority: row.priority,
            maxAttempts: row.max_attempts,
            dedupeKey,
            runAt: null,
            delayMs: 0,
            parentId: null,
            parentStepKey: null,
            traceContext,
          },
        ],
        client,
      );
    const { ids, inserted } = this.telemetry
      ? await traced(
          this.telemetry.enqueue({
            type: "workflow",
            name: row.kind,
            operation: "triggerSchedule",
            count: 1,
          }),
          (scope) => insert(scope.carrier),
          (result) => ({
            outcome: result.inserted.size > 0 ? "completed" : "deduplicated",
            attributes: { "skiplane.schedule.name": row.name },
          }),
        )
      : await insert(null);
    const id = ids[0] as string;
    if (inserted.has(id) || dedupeKey === null) {
      return { id, deduplicated: false };
    }
    const existing = await this.workflowStore.findActiveByDedupeKey(
      row.kind,
      dedupeKey,
      client,
    );
    return { id: existing ?? id, deduplicated: true };
  }

  /** Stops all workers, closes the LISTEN connection and an owned pool. */
  public close(): Promise<void> {
    this.closed = true;
    this.closePromise ??= (async () => {
      await Promise.all([...this.workers].map((worker) => worker.stop()));
      await this.notifier?.close();
      if (this.ownsPool && !this.pool.ended) {
        await this.pool.end();
      }
    })();
    return this.closePromise;
  }

  public [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private assertOpen(operation: string): void {
    if (this.closed) {
      throw new Error(`Cannot call ${operation}() after close().`);
    }
  }

  private resolve(job: AnyJobDefinition | string): AnyJobDefinition {
    const name = typeof job === "string" ? job : job.name;
    const definition = this.definitions.get(name);
    if (!definition || (typeof job !== "string" && definition !== job)) {
      throw new Error(`Job "${name}" is not registered with this Skiplane.`);
    }
    return definition;
  }

  private async prepare(
    definition: AnyJobDefinition,
    payload: unknown,
    options: EnqueueOptions,
  ): Promise<NewJob> {
    if (options.runAt && options.delayMs !== undefined) {
      throw new Error("Pass either runAt or delayMs, not both.");
    }
    // Validate eagerly so bad payloads fail at the call site, not in a worker.
    // The input is stored; workers decode it with the same schema.
    if (
      definition.schema &&
      !(options as { [SKIP_ENQUEUE_VALIDATION]?: boolean })[
        SKIP_ENQUEUE_VALIDATION
      ]
    ) {
      await validatePayload(definition.schema, payload);
    }
    return {
      kind: definition.name,
      payload,
      priority: clampInt(
        "priority",
        options.priority,
        definition.priority ?? 0,
        MIN_INT4,
        MAX_INT4,
      ),
      maxAttempts: clampInt(
        "maxAttempts",
        options.maxAttempts,
        definition.maxAttempts ?? this.settings.defaultMaxAttempts,
        1,
        MAX_INT4,
      ),
      dedupeKey: options.dedupeKey ?? null,
      runAt: options.runAt ?? null,
      delayMs: clampInt("delayMs", options.delayMs, 0, 0),
    };
  }

  private ensureMigrations(): Promise<void> {
    return this.migrations.ensure({ apply: this.settings.autoMigrate });
  }

  private async ensureSchedules(): Promise<void> {
    await this.schedulesMigrations.ensure({ apply: this.settings.autoMigrate });
    await this.scheduler?.sync();
  }

  /** Highest schema version any migration check of this instance has seen. */
  private schemaAtLeast(version: number): boolean {
    return [
      this.migrations,
      this.workflowsMigrations,
      this.childJobsMigrations,
      this.schedulesMigrations,
    ].some((m) => (m.observedVersion ?? 0) >= version);
  }

  private scheduleTarget(
    schedule: AnySchedule,
  ): AnyJobDefinition | AnyWorkflowDefinition {
    if ("workflow" in schedule && schedule.workflow !== undefined) {
      const name = schedule.workflow.name;
      const definition = this.workflowDefinitions.get(name);
      if (!definition || definition !== schedule.workflow) {
        throw new Error(
          `Schedule "${schedule.name}": workflow "${name}" is not registered with this Skiplane.`,
        );
      }
      return definition;
    }
    return this.resolve((schedule as ScheduleOf<AnyJobDefinition>).job);
  }

  /** Checks what can be checked synchronously; payloads are validated before the first sync. */
  private resolveSchedules(
    schedules: readonly AnySchedule[],
  ): ResolvedSchedule[] {
    const names = new Set<string>();
    return schedules.map((schedule) => {
      if (!schedule.name) {
        throw new Error("A schedule needs a non-empty name.");
      }
      if (names.has(schedule.name)) {
        throw new Error(`Duplicate schedule name: ${schedule.name}`);
      }
      names.add(schedule.name);
      const definition = this.scheduleTarget(schedule);
      const timezone = schedule.timezone ?? "UTC";
      const catchUp = schedule.catchUp ?? "latest";
      const overlap = schedule.overlap ?? "allow";
      if (!CATCH_UP_VALUES.includes(catchUp)) {
        throw new Error(
          `Schedule "${schedule.name}": catchUp must be one of ${CATCH_UP_VALUES.join(", ")}.`,
        );
      }
      if (!OVERLAP_VALUES.includes(overlap)) {
        throw new Error(
          `Schedule "${schedule.name}": overlap must be one of ${OVERLAP_VALUES.join(", ")}.`,
        );
      }
      const cron = cronFor(schedule.cron, timezone);
      if (cron.nextRun() === null) {
        throw new Error(
          `Schedule "${schedule.name}": "${schedule.cron}" never fires.`,
        );
      }
      const workflow = isWorkflowDefinition(definition);
      return {
        name: schedule.name,
        target: workflow ? "workflow" : "job",
        kind: definition.name,
        cron: schedule.cron,
        timezone,
        payload: workflow
          ? (schedule as WorkflowScheduleOf<AnyWorkflowDefinition>).input
          : (schedule as ScheduleOf<AnyJobDefinition>).payload,
        priority: clampInt(
          "priority",
          schedule.priority,
          definition.priority ?? 0,
          MIN_INT4,
          MAX_INT4,
        ),
        maxAttempts: clampInt(
          "maxAttempts",
          schedule.maxAttempts,
          definition.maxAttempts ?? this.settings.defaultMaxAttempts,
          1,
          MAX_INT4,
        ),
        catchUp,
        overlap,
      };
    });
  }

  private async validateSchedules(
    schedules: readonly AnySchedule[],
  ): Promise<void> {
    for (const schedule of schedules) {
      const schema = this.scheduleTarget(schedule).schema;
      if (schema) {
        try {
          await validatePayload(
            schema,
            "workflow" in schedule && schedule.workflow !== undefined
              ? schedule.input
              : (schedule as ScheduleOf<AnyJobDefinition>).payload,
          );
        } catch (error) {
          throw new Error(
            `Schedule "${schedule.name}" has an invalid payload: ${
              error instanceof Error ? error.message : String(error)
            }`,
            { cause: error },
          );
        }
      }
    }
  }
}
