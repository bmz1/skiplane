import type { Pool } from "pg";
import type { Queryable } from "../types.js";

import { SchemaNotMigratedError } from "../errors.js";
import { workflowTableNames } from "./pg-workflow-store.js";
import { schedulesTableName } from "./scheduler.js";
import {
  assertValidIdentifier,
  derivedIdentifier,
  quoteIdentifier,
} from "./sql.js";

interface Migration {
  id: number;
  name: string;
  statements: string[];
}

export const DEFAULT_TABLE_NAME = "skiplane_jobs";

/** Schema version the job queue itself needs. */
export const CORE_SCHEMA_VERSION = 3;
/** Schema version `schedules` need (the schedules table). */
export const SCHEDULES_SCHEMA_VERSION = 4;
/** Schema version `workflows` need (workflow, step and signal tables). */
export const WORKFLOWS_SCHEMA_VERSION = 5;
/** Schema version `telemetry` needs (the `trace_context` columns). */
export const TELEMETRY_SCHEMA_VERSION = 6;
/**
 * Schema version job `output`, `ctx.invokeJob` and schedules that start
 * workflows need (output and parent columns on jobs, schedule targets).
 */
export const JOB_OUTPUT_SCHEMA_VERSION = 7;

export function resolveTableNames(options: {
  tableName?: string;
  migrationsTableName?: string;
}): { tableName: string; migrationsTableName: string } {
  const tableName = options.tableName ?? DEFAULT_TABLE_NAME;
  const migrationsTableName =
    options.migrationsTableName ?? derivedIdentifier(tableName, "migrations");
  assertValidIdentifier(tableName);
  assertValidIdentifier(migrationsTableName);
  return { tableName, migrationsTableName };
}

export interface MigrationStatus {
  /** Highest applied version, `0` when the migrations table doesn't exist. */
  currentVersion: number;
  /**
   * Version this instance needs: the job queue needs 3, `schedules` need 4,
   * `workflows` need 5, `telemetry` needs 6, job `output` and schedules that
   * start workflows need 7.
   * The CLI requires every migration this build ships.
   */
  requiredVersion: number;
  /** Migrations this build ships that are not applied yet, in order. */
  pending: { version: number; name: string }[];
  /** `currentVersion >= requiredVersion`; optional migrations may still be pending. */
  upToDate: boolean;
}

export interface MigrationScript {
  version: number;
  name: string;
  /**
   * The migration's statements followed by the bookkeeping that records it
   * in Skiplane's migrations table, so `autoMigrate: false` accepts it. No
   * BEGIN/COMMIT: Flyway, Liquibase and friends add their own transaction.
   */
  sql: string;
}

export interface MigrationScriptOptions {
  tableName?: string;
  migrationsTableName?: string;
  /** Only migrations with a version above this one. Default `0` (all). */
  after?: number;
}

/**
 * The SQL Skiplane would run, for applying migrations with your own tooling
 * instead of `autoMigrate`. Pass the same table names as to `new Skiplane()`.
 */
export function migrationScripts(
  options: MigrationScriptOptions = {},
): MigrationScript[] {
  const { tableName, migrationsTableName } = resolveTableNames(options);
  const after = options.after ?? 0;
  const migrationsTable = quoteIdentifier(migrationsTableName);
  return buildMigrations(tableName)
    .filter((m) => m.id > after)
    .map((m) => ({
      version: m.id,
      name: m.name,
      sql: `${[
        createMigrationsTableSql(migrationsTable),
        ...m.statements.map(dedent),
        `INSERT INTO ${migrationsTable} (id, name) VALUES (${m.id}, '${m.name}')
ON CONFLICT (id) DO NOTHING`,
      ].join(";\n\n")};\n`,
    }));
}

function createMigrationsTableSql(migrationsTable: string): string {
  return `CREATE TABLE IF NOT EXISTS ${migrationsTable} (
  id INTEGER PRIMARY KEY,
  name TEXT NOT NULL,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
)`;
}

/** Strips the source indentation of continuation lines. */
function dedent(statement: string): string {
  return statement.replace(/\n[ ]{8,10}/g, (m) =>
    m.length > 9 ? "\n  " : "\n",
  );
}

export class MigrationController {
  private readonly migrationsTable: string;
  private readonly migrations: Migration[];
  /** Version verification checks for; applying always goes to the latest. */
  public readonly requiredVersion: number;
  private pending?: Promise<void>;
  private complete = false;
  /** Schema version seen by the last successful `ensure`, if any. */
  public observedVersion: number | undefined;

  public constructor(
    private readonly pool: Pool,
    tableName: string,
    migrationsTableName: string,
    requiredVersion?: number,
  ) {
    this.migrationsTable = quoteIdentifier(migrationsTableName);
    this.migrations = buildMigrations(tableName);
    this.requiredVersion = requiredVersion ?? this.latestId;
  }

  public get latestId(): number {
    return Math.max(...this.migrations.map((m) => m.id));
  }

  public async status(): Promise<MigrationStatus> {
    const currentVersion = await this.currentVersion();
    const pending = this.migrations
      .filter((m) => m.id > currentVersion)
      .map((m) => ({ version: m.id, name: m.name }));
    return {
      currentVersion,
      requiredVersion: this.requiredVersion,
      pending,
      upToDate: currentVersion >= this.requiredVersion,
    };
  }

  /** Re-checks the database even if an earlier check passed. */
  public async verifyNow(): Promise<void> {
    await this.pending?.catch(() => {});
    this.complete = false;
    await this.ensure({ apply: false });
  }

  /**
   * `apply: true` runs pending migrations. `apply: false` only verifies that
   * they were applied, possibly by another process (deploy step).
   */
  public async ensure({
    apply,
    client,
  }: {
    apply: boolean;
    client?: Queryable;
  }): Promise<void> {
    if (this.complete) {
      return;
    }
    if (client && client !== this.pool) {
      // The caller may already hold the last pool connection. Never cache
      // migration state observed inside a transaction that could roll back.
      if (!apply) return this.verify(client);
      if ((await this.currentVersion(client)) >= this.latestId) return;
      // One atomic statement works both inside and outside BEGIN. Identifiers
      // are validated at construction and all migration names are constants.
      const table = this.migrationsTable;
      const steps = this.migrations.map(
        ({ id, name, statements }) =>
          `IF NOT EXISTS (SELECT 1 FROM ${table} WHERE id = ${id}) THEN
           ${statements.join(";\n")};
           INSERT INTO ${table} (id, name) VALUES (${id}, '${name}');
         END IF;`,
      );
      await client.query(`DO $migrate$
        BEGIN
          PERFORM pg_advisory_xact_lock(hashtext('skiplane'), hashtext('${table}'));
          ${createMigrationsTableSql(table)};
          ${steps.join("\n")}
        END $migrate$`);
      return;
    }
    this.pending ??= (apply ? this.applyAll() : this.verify())
      .then(() => {
        this.complete = true;
      })
      .finally(() => {
        this.pending = undefined;
      });
    await this.pending;
  }

  public async run(): Promise<void> {
    await this.pending?.catch(() => {});
    this.complete = false;
    await this.ensure({ apply: true });
  }

  private async currentVersion(client: Queryable = this.pool): Promise<number> {
    const exists = await client.query<{ exists: boolean }>(
      "SELECT to_regclass($1) IS NOT NULL AS exists",
      [this.migrationsTable],
    );
    if (!exists.rows[0]?.exists) {
      return 0;
    }
    const result = await client.query<{ max: number | null }>(
      `SELECT MAX(id) AS max FROM ${this.migrationsTable}`,
    );
    return result.rows[0]?.max ?? 0;
  }

  private async verify(client?: Queryable): Promise<void> {
    const currentVersion = await this.currentVersion(client);
    if (!client) this.observedVersion = currentVersion;
    if (currentVersion < this.requiredVersion) {
      throw new SchemaNotMigratedError({
        currentVersion,
        requiredVersion: this.requiredVersion,
        migrationsTable: this.migrationsTable,
      });
    }
  }

  private async applyAll(): Promise<void> {
    const client = await this.pool.connect();
    let locked = false;
    let releaseError: Error | undefined;
    try {
      // Session-level advisory lock: serializes migrators across processes,
      // including the CREATE TABLE IF NOT EXISTS below, which is not safe to
      // run concurrently (it can fail on the pg_type unique index).
      await client.query(
        "SELECT pg_advisory_lock(hashtext('skiplane'), hashtext($1))",
        [this.migrationsTable],
      );
      locked = true;

      await client.query(createMigrationsTableSql(this.migrationsTable));

      for (const migration of this.migrations) {
        await client.query("BEGIN");
        try {
          const applied = await client.query(
            `SELECT 1 FROM ${this.migrationsTable} WHERE id = $1`,
            [migration.id],
          );
          if ((applied.rowCount ?? 0) > 0) {
            await client.query("ROLLBACK");
            continue;
          }
          for (const statement of migration.statements) {
            await client.query(statement);
          }
          await client.query(
            `INSERT INTO ${this.migrationsTable} (id, name) VALUES ($1, $2)`,
            [migration.id, migration.name],
          );
          await client.query("COMMIT");
        } catch (error) {
          try {
            await client.query("ROLLBACK");
          } catch (rollbackError) {
            releaseError =
              rollbackError instanceof Error
                ? rollbackError
                : new Error(String(rollbackError));
          }
          throw error;
        }
      }
      this.observedVersion = this.latestId;
    } catch (error) {
      if (!locked) {
        releaseError =
          error instanceof Error ? error : new Error(String(error));
      }
      throw error;
    } finally {
      if (locked && !releaseError) {
        await client
          .query(
            "SELECT pg_advisory_unlock(hashtext('skiplane'), hashtext($1))",
            [this.migrationsTable],
          )
          .then(
            () => client.release(),
            (error: unknown) =>
              client.release(
                error instanceof Error ? error : new Error(String(error)),
              ),
          );
      } else {
        client.release(releaseError);
      }
    }
  }
}

function buildMigrations(tableName: string): Migration[] {
  const t = quoteIdentifier(tableName);
  const s = quoteIdentifier(schedulesTableName(tableName));
  const wfNames = workflowTableNames(tableName);
  const w = quoteIdentifier(wfNames.workflows);
  const ws = quoteIdentifier(wfNames.steps);
  const wsig = quoteIdentifier(wfNames.signals);
  const idx = (suffix: string) =>
    quoteIdentifier(derivedIdentifier(tableName, suffix));

  return [
    // 1 and 2 are the v1 schema, kept so v1 databases upgrade in place.
    {
      id: 1,
      name: "create_jobs_table",
      statements: [
        `CREATE TABLE IF NOT EXISTS ${t} (
          id UUID PRIMARY KEY,
          queue_name TEXT NOT NULL,
          payload JSONB NOT NULL,
          status TEXT NOT NULL,
          attempts INTEGER NOT NULL DEFAULT 0,
          max_attempts INTEGER NOT NULL DEFAULT 5,
          available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          started_at TIMESTAMPTZ,
          finished_at TIMESTAMPTZ,
          last_error TEXT
        )`,
        `CREATE INDEX IF NOT EXISTS ${quoteIdentifier(`${tableName}_queue_status_available_idx`.slice(0, 63))}
          ON ${t} (queue_name, status, available_at)`,
      ],
    },
    {
      id: 2,
      name: "add_job_lease",
      statements: [
        `ALTER TABLE ${t} ADD COLUMN IF NOT EXISTS locked_until TIMESTAMPTZ`,
      ],
    },
    {
      id: 3,
      name: "v2_kinds_priority_dedupe",
      statements: [
        // v1 queue names become job kinds: define a job with the old queue
        // name to drain jobs enqueued by v1.
        `ALTER TABLE ${t} RENAME COLUMN queue_name TO kind`,
        `ALTER TABLE ${t} ADD COLUMN priority INTEGER NOT NULL DEFAULT 0`,
        `ALTER TABLE ${t} ADD COLUMN dedupe_key TEXT`,
        `ALTER TABLE ${t} ADD COLUMN locked_by UUID`,
        // v1 workers must be stopped before migrating; anything still marked
        // processing is orphaned, so let the reaper pick it up immediately.
        `UPDATE ${t} SET locked_until = NOW() WHERE status = 'processing'`,
        `DROP INDEX IF EXISTS ${quoteIdentifier(`${tableName}_queue_status_available_idx`.slice(0, 63))}`,
        `CREATE INDEX ${idx("claim_idx")}
          ON ${t} (kind, priority DESC, available_at, created_at)
          WHERE status = 'queued'`,
        `CREATE INDEX ${idx("lease_idx")}
          ON ${t} (locked_until) WHERE status = 'processing'`,
        `CREATE UNIQUE INDEX ${idx("dedupe_idx")}
          ON ${t} (kind, dedupe_key)
          WHERE dedupe_key IS NOT NULL AND status IN ('queued', 'processing')`,
        `CREATE INDEX ${idx("finished_idx")}
          ON ${t} (finished_at) WHERE status IN ('completed', 'failed', 'cancelled')`,
      ],
    },
    // Only instances with `schedules` require it (SCHEDULES_SCHEMA_VERSION).
    {
      id: 4,
      name: "add_schedules",
      statements: [
        `CREATE TABLE ${s} (
          name TEXT PRIMARY KEY,
          kind TEXT NOT NULL,
          cron TEXT NOT NULL,
          timezone TEXT NOT NULL,
          payload JSONB NOT NULL,
          priority INTEGER NOT NULL,
          max_attempts INTEGER NOT NULL,
          catch_up TEXT NOT NULL,
          overlap TEXT NOT NULL,
          paused BOOLEAN NOT NULL DEFAULT FALSE,
          next_run_at TIMESTAMPTZ NOT NULL,
          last_run_at TIMESTAMPTZ,
          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )`,
        `CREATE INDEX ${idx("schedules_due_idx")}
          ON ${s} (next_run_at) WHERE NOT paused`,
      ],
    },
    // Only instances with `workflows` require it (WORKFLOWS_SCHEMA_VERSION).
    // Separate tables: the job table, its indexes and JobStatus are untouched.
    {
      id: 5,
      name: "add_workflows",
      statements: [
        `CREATE TABLE ${w} (
          id UUID PRIMARY KEY,
          name TEXT NOT NULL,
          input JSONB NOT NULL,
          output JSONB,
          status TEXT NOT NULL,
          priority INTEGER NOT NULL DEFAULT 0,
          dedupe_key TEXT,
          generation INTEGER NOT NULL DEFAULT 1,
          parent_id UUID REFERENCES ${w} (id) ON DELETE SET NULL,
          parent_step_key TEXT,
          cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
          available_at TIMESTAMPTZ,
          locked_by UUID,
          locked_until TIMESTAMPTZ,
          attempts INTEGER NOT NULL DEFAULT 0,
          max_attempts INTEGER NOT NULL,
          turns INTEGER NOT NULL DEFAULT 0,
          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          started_at TIMESTAMPTZ,
          finished_at TIMESTAMPTZ,
          last_error TEXT
        )`,
        // Runnable: queued, or waiting with a deadline. Untimed waits
        // (available_at IS NULL) stay out of the index entirely.
        `CREATE INDEX ${idx("wf_claim_idx")}
          ON ${w} (name, priority DESC, available_at, created_at)
          WHERE status IN ('queued', 'waiting') AND available_at IS NOT NULL`,
        `CREATE INDEX ${idx("wf_lease_idx")}
          ON ${w} (locked_until) WHERE status = 'running'`,
        `CREATE UNIQUE INDEX ${idx("wf_dedupe_idx")}
          ON ${w} (name, dedupe_key)
          WHERE dedupe_key IS NOT NULL AND status IN ('queued', 'running', 'waiting')`,
        `CREATE INDEX ${idx("wf_finished_idx")}
          ON ${w} (finished_at) WHERE status IN ('completed', 'failed', 'cancelled')`,
        `CREATE INDEX ${idx("wf_parent_idx")}
          ON ${w} (parent_id) WHERE parent_id IS NOT NULL`,
        `CREATE TABLE ${ws} (
          workflow_id UUID NOT NULL REFERENCES ${w} (id) ON DELETE CASCADE,
          step_key TEXT NOT NULL,
          kind TEXT NOT NULL,
          status TEXT NOT NULL,
          attempts INTEGER NOT NULL DEFAULT 0,
          output JSONB,
          error TEXT,
          wake_at TIMESTAMPTZ,
          signal_name TEXT,
          child_id UUID,
          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          completed_at TIMESTAMPTZ,
          PRIMARY KEY (workflow_id, step_key)
        )`,
        `CREATE TABLE ${wsig} (
          id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
          workflow_id UUID NOT NULL REFERENCES ${w} (id) ON DELETE CASCADE,
          name TEXT NOT NULL,
          payload JSONB NOT NULL,
          dedupe_key TEXT,
          consumed_by TEXT,
          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          consumed_at TIMESTAMPTZ
        )`,
        // Full (not partial): also serves the cascade from a workflow delete.
        `CREATE INDEX ${idx("wf_sig_idx")}
          ON ${wsig} (workflow_id, name, id)`,
        `CREATE UNIQUE INDEX ${idx("wf_sig_dedupe_idx")}
          ON ${wsig} (workflow_id, name, dedupe_key)
          WHERE dedupe_key IS NOT NULL`,
      ],
    },
    // Only instances with `telemetry` require it (TELEMETRY_SCHEMA_VERSION).
    // Nullable, no default: a catalog-only change, no table rewrite.
    {
      id: 6,
      name: "add_trace_context",
      statements: [
        `ALTER TABLE ${t} ADD COLUMN IF NOT EXISTS trace_context JSONB`,
        `ALTER TABLE ${w} ADD COLUMN IF NOT EXISTS trace_context JSONB`,
      ],
    },
    // Required by instances with job `output` or workflow schedules
    // (JOB_OUTPUT_SCHEMA_VERSION), and by `ctx.invokeJob` when first used.
    // Nullable columns without defaults: catalog-only, no table rewrite. The
    // job claim, lease and settle SQL never reads them.
    {
      id: 7,
      name: "add_job_output",
      statements: [
        `ALTER TABLE ${t} ADD COLUMN IF NOT EXISTS output JSONB`,
        `ALTER TABLE ${t} ADD COLUMN IF NOT EXISTS parent_workflow_id UUID`,
        `ALTER TABLE ${t} ADD COLUMN IF NOT EXISTS parent_step_key TEXT`,
        `CREATE INDEX ${idx("parent_wf_idx")}
          ON ${t} (parent_workflow_id) WHERE parent_workflow_id IS NOT NULL`,
        // Waiting `ctx.invokeJob` steps, for the sweep that resolves children
        // finished by a worker that could not wake the parent itself.
        `CREATE INDEX ${idx("wf_steps_job_idx")}
          ON ${ws} (child_id) WHERE kind = 'job' AND status = 'waiting'`,
        `ALTER TABLE ${s} ADD COLUMN IF NOT EXISTS target TEXT NOT NULL DEFAULT 'job'`,
      ],
    },
  ];
}
