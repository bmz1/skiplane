#!/usr/bin/env node
/**
 * `npx skiplane <command>`: manage the schema, and inspect and operate on
 * jobs, workflows and schedules, without starting a queue.
 * Exported as `run()` so tests can drive it without spawning a process.
 */
import { mkdir, realpath, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { Pool } from "pg";

import { NOUNS, Ops, UsageError } from "./internal/cli-ops.js";
import {
  MigrationController,
  migrationScripts,
  resolveTableNames,
} from "./internal/migration-controller.js";

const USAGE = `Usage: skiplane <command> [options]

Schema:
  sql                            Print the migration SQL, or write one file per migration with --out
  migrate                        Apply pending migrations (same as runMigrations())
  status                         Show applied and required schema versions
  check                          Exit 1 if the schema is behind (for CI and deploy gates)

Inspect (read-only):
  metrics                        Counts, stalled leases and queue lag per job kind and workflow
  jobs [list]                    Newest first; filter with --kind, --status, --limit
  jobs show <id>                 One job: payload, lease, last error
  workflows [list]               Newest first; filter with --name, --status; shows what each waits on
  workflows show <id>            One run: input, output, step journal, signals, children
  schedules [list]               Cron schedules with their next and last tick

Operate (the same calls as the API):
  jobs retry <id>...             Re-queue failed or cancelled jobs, attempts reset (--delay <ms>)
  jobs cancel <id>...            Cancel queued jobs
  workflows cancel <id>...       Cancel runs and their children; a running one stops at its next heartbeat
  workflows signal <id> <name>   Send a signal (--payload <json>, --dedupe-key <key>)
  schedules pause <name>...      Stop ticking, for every process, until resumed
  schedules resume <name>...     Resume from the next tick after now
  schedules trigger <name>...    Enqueue a run now (honours overlap)

Options:
  --table <name>              Jobs table (default: skiplane_jobs)
  --migrations-table <name>   Migrations table (default: <table>_migrations)
  --database-url <url>        Default: $POSTGRES_URL, then $DATABASE_URL
  --kind <kind>               jobs, metrics: only this job kind (repeatable)
  --name <name>               workflows, metrics: only this workflow name (repeatable)
  --status <status>           list: only these statuses (repeatable or comma-separated)
  --limit <n>                 list: at most n rows (default 20)
  --json                      Machine-readable output
  --after <version>           sql: only migrations above this version
  --out <dir>                 sql: write Flyway-style V<n>__<name>.sql files
  -h, --help

Aliases: job, workflow, wf, schedule.
`;

export interface CliIo {
  stdout: (text: string) => void;
  stderr: (text: string) => void;
  env: Record<string, string | undefined>;
}

const defaultIo: CliIo = {
  stdout: (text) => process.stdout.write(text),
  stderr: (text) => process.stderr.write(text),
  env: process.env,
};

/** Returns the process exit code. */
export async function run(
  argv: readonly string[],
  io: CliIo = defaultIo,
): Promise<number> {
  let parsed: ReturnType<typeof parse>;
  try {
    parsed = parse(argv);
  } catch (error) {
    io.stderr(`${(error as Error).message}\n\n${USAGE}`);
    return 2;
  }
  const { values, positionals } = parsed;
  const command = positionals[0];
  if (values.help || command === undefined) {
    (values.help ? io.stdout : io.stderr)(USAGE);
    return values.help ? 0 : 2;
  }

  try {
    const names = resolveTableNames({
      tableName: values.table,
      migrationsTableName: values["migrations-table"],
    });
    switch (command) {
      case "sql":
        return await sql(names, values.after, values.out, io);
      case "migrate":
      case "status":
      case "check":
        return await withController(values["database-url"], names, io, (c) =>
          command === "migrate"
            ? migrate(c, io)
            : status(c, io, command === "check", values.json === true),
        );
      case "metrics":
        return await withPool(values["database-url"], io, (pool) =>
          operate(pool, names, values, io, "metrics", undefined, []),
        );
      default: {
        const noun = NOUNS[command];
        if (noun === undefined) {
          io.stderr(`Unknown command: ${command}\n\n${USAGE}`);
          return 2;
        }
        const [, verb, ...args] = positionals;
        return await withPool(values["database-url"], io, (pool) =>
          operate(pool, names, values, io, noun, verb, args),
        );
      }
    }
  } catch (error) {
    if (error instanceof UsageError) {
      io.stderr(`${error.message}\n\n${USAGE}`);
      return 2;
    }
    io.stderr(`skiplane ${command}: ${(error as Error).message ?? error}\n`);
    return 1;
  }
}

function parse(argv: readonly string[]) {
  return parseArgs({
    args: [...argv],
    allowPositionals: true,
    options: {
      table: { type: "string" },
      "migrations-table": { type: "string" },
      "database-url": { type: "string" },
      after: { type: "string" },
      out: { type: "string" },
      json: { type: "boolean" },
      kind: { type: "string", multiple: true },
      name: { type: "string", multiple: true },
      status: { type: "string", multiple: true },
      limit: { type: "string" },
      delay: { type: "string" },
      payload: { type: "string" },
      "dedupe-key": { type: "string" },
      help: { type: "boolean", short: "h" },
    },
  });
}

async function sql(
  names: { tableName: string; migrationsTableName: string },
  afterArg: string | undefined,
  out: string | undefined,
  io: CliIo,
): Promise<number> {
  const after = afterArg === undefined ? 0 : Number(afterArg);
  if (!Number.isInteger(after) || after < 0) {
    io.stderr(`--after must be a non-negative integer, got ${afterArg}\n`);
    return 2;
  }
  const scripts = migrationScripts({ ...names, after });
  if (out !== undefined) {
    await mkdir(out, { recursive: true });
    for (const script of scripts) {
      const file = join(out, `V${script.version}__${script.name}.sql`);
      await writeFile(file, script.sql);
      io.stderr(`wrote ${file}\n`);
    }
    return 0;
  }
  // stdout is meant for `| psql`: one transaction per migration, like
  // runMigrations(). Unlike runMigrations() it doesn't skip applied ones, so
  // pass --after <current version> when upgrading.
  io.stdout(
    scripts
      .map(
        (s) =>
          `-- skiplane migration ${s.version}: ${s.name}\nBEGIN;\n\n${s.sql}\nCOMMIT;\n`,
      )
      .join("\n"),
  );
  return 0;
}

async function withPool(
  databaseUrl: string | undefined,
  io: CliIo,
  fn: (pool: Pool) => Promise<number>,
): Promise<number> {
  const connectionString =
    databaseUrl ?? io.env.POSTGRES_URL ?? io.env.DATABASE_URL;
  if (!connectionString) {
    io.stderr(
      "No database: pass --database-url or set POSTGRES_URL or DATABASE_URL.\n",
    );
    return 2;
  }
  const pool = new Pool({ connectionString, max: 4 });
  try {
    return await fn(pool);
  } finally {
    await pool.end();
  }
}

function withController(
  databaseUrl: string | undefined,
  names: { tableName: string; migrationsTableName: string },
  io: CliIo,
  fn: (controller: MigrationController) => Promise<number>,
): Promise<number> {
  return withPool(databaseUrl, io, (pool) =>
    fn(
      new MigrationController(pool, names.tableName, names.migrationsTableName),
    ),
  );
}

async function operate(
  pool: Pool,
  names: { tableName: string; migrationsTableName: string },
  values: ReturnType<typeof parse>["values"],
  io: CliIo,
  noun: Parameters<Ops["run"]>[0],
  verb: string | undefined,
  args: readonly string[],
): Promise<number> {
  const ops = new Ops(pool, names, values, io);
  try {
    return await ops.run(noun, verb, args);
  } finally {
    await ops.close();
  }
}

async function migrate(
  controller: MigrationController,
  io: CliIo,
): Promise<number> {
  const before = await controller.status();
  await controller.run();
  if (before.pending.length === 0) {
    io.stdout(`Already at version ${before.currentVersion}.\n`);
  } else {
    for (const m of before.pending) {
      io.stdout(`applied ${m.version} ${m.name}\n`);
    }
    io.stdout(`Now at version ${before.requiredVersion}.\n`);
  }
  return 0;
}

async function status(
  controller: MigrationController,
  io: CliIo,
  check: boolean,
  json: boolean,
): Promise<number> {
  const s = await controller.status();
  if (json) {
    io.stdout(`${JSON.stringify(s)}\n`);
  } else {
    io.stdout(
      `current version:  ${s.currentVersion}\nrequired version: ${s.requiredVersion}\n` +
        (s.upToDate
          ? "up to date\n"
          : `pending:\n${s.pending.map((m) => `  ${m.version} ${m.name}\n`).join("")}`),
    );
  }
  return check && !s.upToDate ? 1 : 0;
}

// Run when executed directly (`npx skiplane`, `node dist/cli.js`), not when
// imported by tests. npm links bins through a symlink, hence realpath.
const entry = process.argv[1];
if (
  entry !== undefined &&
  import.meta.filename === (await realpath(entry).catch(() => entry))
) {
  process.exitCode = await run(process.argv.slice(2));
}
