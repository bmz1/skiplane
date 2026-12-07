import type { Pool } from "pg";

import { derivedIdentifier, quoteIdentifier } from "./sql.js";

interface Migration {
  id: number;
  name: string;
  statements: string[];
}

const NOT_MIGRATED =
  "Migrations have not been run. Call runMigrations() before using the queue or enable autoMigrate.";

export class MigrationController {
  private readonly migrationsTable: string;
  private readonly migrations: Migration[];
  private pending?: Promise<void>;
  private complete = false;

  public constructor(
    private readonly pool: Pool,
    tableName: string,
    migrationsTableName: string,
  ) {
    this.migrationsTable = quoteIdentifier(migrationsTableName);
    this.migrations = buildMigrations(tableName);
  }

  public get latestId(): number {
    return Math.max(...this.migrations.map((m) => m.id));
  }

  /**
   * `apply: true` runs pending migrations. `apply: false` only verifies that
   * they were applied, possibly by another process (deploy step).
   */
  public async ensure({ apply }: { apply: boolean }): Promise<void> {
    if (this.complete) {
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

  private async verify(): Promise<void> {
    const exists = await this.pool.query<{ exists: boolean }>(
      "SELECT to_regclass($1) IS NOT NULL AS exists",
      [this.migrationsTable],
    );
    if (!exists.rows[0]?.exists) {
      throw new Error(NOT_MIGRATED);
    }
    const result = await this.pool.query<{ max: number | null }>(
      `SELECT MAX(id) AS max FROM ${this.migrationsTable}`,
    );
    if ((result.rows[0]?.max ?? 0) < this.latestId) {
      throw new Error(NOT_MIGRATED);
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

      await client.query(
        `CREATE TABLE IF NOT EXISTS ${this.migrationsTable} (
          id INTEGER PRIMARY KEY,
          name TEXT NOT NULL,
          applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )`,
      );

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
  ];
}
