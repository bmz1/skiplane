import { describe, expect, it } from "vitest";

import { run as cli } from "../src/cli.js";
import {
  defineJob,
  type Job,
  migrationScripts,
  SchemaNotMigratedError,
} from "../src/index.js";
import { makeSkiplane, row, tableName, waitFor } from "./helpers.js";
import { testPool } from "./setup.js";

describe("migrations", () => {
  it("upgrades a v1 table in place: queue names become kinds, orphans are reaped", async () => {
    const table = tableName();
    // The v1.x schema (migrations 1 and 2) with data written by v1 workers.
    await testPool.query(
      `CREATE TABLE "${table}_migrations" (id INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`,
    );
    await testPool.query(`CREATE TABLE "${table}" (
      id UUID PRIMARY KEY, queue_name TEXT NOT NULL, payload JSONB NOT NULL, status TEXT NOT NULL,
      attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 5,
      available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ,
      last_error TEXT, locked_until TIMESTAMPTZ)`);
    await testPool.query(
      `INSERT INTO "${table}_migrations" (id, name) VALUES (1, 'create_jobs_table'), (2, 'add_job_lease')`,
    );
    await testPool.query(`INSERT INTO "${table}" (id, queue_name, payload, status) VALUES
      ('00000000-0000-0000-0000-000000000001', 'default', '{"n":1}', 'queued'),
      ('00000000-0000-0000-0000-000000000002', 'default', '{"n":2}', 'processing')`);

    const seen: number[] = [];
    const legacy = defineJob("default", {
      handler: async (j: Job<{ n: number }>) => void seen.push(j.payload.n),
    });
    const s = makeSkiplane({ jobs: [legacy], tableName: table });
    s.work();
    await waitFor(() => seen.length === 2);
    expect(seen.sort()).toEqual([1, 2]);
    expect(
      (await row(table, "00000000-0000-0000-0000-000000000002")).attempts,
    ).toBe(1);
  });

  it("autoMigrate:false trusts migrations applied by another process, and only complete ones", async () => {
    const noop = defineJob("noop", { handler: async () => {} });
    const table = tableName();
    const app = makeSkiplane({
      jobs: [noop],
      tableName: table,
      autoMigrate: false,
    });
    await expect(app.enqueue(noop, undefined)).rejects.toThrow(
      /Migrations have not been run/,
    );

    await makeSkiplane({ jobs: [noop], tableName: table }).runMigrations();
    await testPool.query(`DELETE FROM "${table}_migrations" WHERE id >= 3`);
    await expect(app.enqueue(noop, undefined)).rejects.toThrow(
      /Migrations have not been run/,
    );

    await testPool.query(
      `INSERT INTO "${table}_migrations" (id, name) VALUES (3, 'x')`,
    );
    expect((await app.enqueue(noop, undefined)).deduplicated).toBe(false);
  });

  it("serializes concurrent migrators and is idempotent", async () => {
    const noop = defineJob("noop", { handler: async () => {} });
    const table = tableName();
    const a = makeSkiplane({ jobs: [noop], tableName: table });
    const b = makeSkiplane({ jobs: [noop], tableName: table });
    await Promise.all([a.runMigrations(), b.runMigrations(), a.metrics()]);
    await a.runMigrations();
    const { rows } = await testPool.query(
      `SELECT id FROM "${table}_migrations" ORDER BY id`,
    );
    expect(rows.map((r) => r.id)).toEqual([1, 2, 3, 4, 5, 6, 7]);
  });

  it("rolls back a failed migration", async () => {
    const noop = defineJob("noop", { handler: async () => {} });
    const table = tableName();
    await testPool.query(`CREATE TABLE "${table}" (id int)`); // incompatible pre-existing table
    const s = makeSkiplane({ jobs: [noop], tableName: table });
    await expect(s.runMigrations()).rejects.toThrow(/queue_name/);
    const { rows } = await testPool.query(
      `SELECT id FROM "${table}_migrations"`,
    );
    expect(rows).toEqual([]); // migration 1's index creation failed and rolled back
  });

  it("releases the client if acquiring the advisory lock fails", async () => {
    const noop = defineJob("noop", { handler: async () => {} });
    const table = tableName();
    let releasedWith: unknown = "not-called";
    const fakeClient = {
      query: async () => {
        throw new Error("lock timeout");
      },
      release: (err?: unknown) => {
        releasedWith = err;
      },
    };
    const fakePool = {
      connect: async () => fakeClient,
    } as unknown as typeof testPool;
    const s = makeSkiplane({
      jobs: [noop],
      pool: fakePool,
      tableName: table,
      listen: false,
    });
    await expect(s.runMigrations()).rejects.toThrow(/lock timeout/);
    expect(releasedWith).toBeInstanceOf(Error);
  });

  it("verifyMigrations fails fast with the versions involved, and migrationStatus reports them", async () => {
    const noop = defineJob("noop", { handler: async () => {} });
    const table = tableName();
    const app = makeSkiplane({
      jobs: [noop],
      tableName: table,
      autoMigrate: false,
    });
    expect(await app.migrationStatus()).toEqual({
      currentVersion: 0,
      requiredVersion: 3,
      pending: [
        { version: 1, name: "create_jobs_table" },
        { version: 2, name: "add_job_lease" },
        { version: 3, name: "v2_kinds_priority_dedupe" },
        { version: 4, name: "add_schedules" },
        { version: 5, name: "add_workflows" },
        { version: 6, name: "add_trace_context" },
        { version: 7, name: "add_job_output" },
      ],
      upToDate: false,
    });
    const error = await app.verifyMigrations().catch((e: unknown) => e);
    expect(error).toBeInstanceOf(SchemaNotMigratedError);
    expect(error).toMatchObject({ currentVersion: 0, requiredVersion: 3 });
    // Nothing was created by checking.
    const { rows } = await testPool.query(
      "SELECT to_regclass($1) AS t, to_regclass($2) AS m",
      [table, `${table}_migrations`],
    );
    expect(rows[0]).toEqual({ t: null, m: null });

    // autoMigrate:true instances also only check here.
    const auto = makeSkiplane({ jobs: [noop], tableName: table });
    await expect(auto.verifyMigrations()).rejects.toBeInstanceOf(
      SchemaNotMigratedError,
    );

    await auto.runMigrations();
    await app.verifyMigrations();
    expect(await app.migrationStatus()).toMatchObject({
      currentVersion: 7,
      pending: [],
      upToDate: true,
    });
  });

  it("migrationScripts applied by external tooling satisfy autoMigrate:false, one version at a time", async () => {
    const noop = defineJob("noop", { handler: async () => {} });
    const table = tableName();
    const app = makeSkiplane({
      jobs: [noop],
      tableName: table,
      autoMigrate: false,
    });
    const scripts = migrationScripts({ tableName: table });
    expect(scripts.map((m) => m.version)).toEqual([1, 2, 3, 4, 5, 6, 7]);
    expect(migrationScripts({ tableName: table, after: 2 })).toEqual([
      scripts[2],
      scripts[3],
      scripts[4],
      scripts[5],
      scripts[6],
    ]);

    // Like Flyway: each script in its own transaction, as one multi-statement string.
    for (const script of scripts.slice(0, 2)) {
      await testPool.query(`BEGIN; ${script.sql} COMMIT;`);
    }
    await expect(app.verifyMigrations()).rejects.toMatchObject({
      currentVersion: 2,
    });
    await testPool.query(`BEGIN; ${scripts[2]?.sql} COMMIT;`);
    await app.verifyMigrations(); // 4 (schedules) is optional for this app
    await testPool.query(`BEGIN; ${scripts[3]?.sql} COMMIT;`);
    expect((await app.enqueue(noop, undefined)).deduplicated).toBe(false);

    // The runtime migrator agrees nothing is left to do.
    await makeSkiplane({ jobs: [noop], tableName: table }).runMigrations();
    const { rows } = await testPool.query(
      `SELECT id, name FROM "${table}_migrations" ORDER BY id`,
    );
    expect(rows).toEqual(scripts.map((m) => ({ id: m.version, name: m.name })));
  });

  it("CLI: sql output pipes into psql, status/check gate on the version, migrate applies", async () => {
    const table = tableName();
    const io = () => {
      const out = { stdout: "", stderr: "" };
      return {
        out,
        io: {
          stdout: (t: string) => {
            out.stdout += t;
          },
          stderr: (t: string) => {
            out.stderr += t;
          },
          env: { POSTGRES_URL: process.env.POSTGRES_URL },
        },
      };
    };

    const check = io();
    expect(await cli(["check", "--table", table], check.io)).toBe(1);
    expect(check.out.stdout).toMatch(/current version:\s+0/);

    const sql = io();
    expect(await cli(["sql", "--table", table], sql.io)).toBe(0);
    await testPool.query(
      sql.out.stdout.replace(/(COMMIT;)[\s\S]*$/, "$1"), // migration 1 only
    );
    const status = io();
    expect(await cli(["status", "--table", table, "--json"], status.io)).toBe(
      0,
    );
    expect(JSON.parse(status.out.stdout)).toMatchObject({
      currentVersion: 1,
      upToDate: false,
    });

    const migrate = io();
    expect(await cli(["migrate", "--table", table], migrate.io)).toBe(0);
    expect(migrate.out.stdout).toBe(
      "applied 2 add_job_lease\napplied 3 v2_kinds_priority_dedupe\napplied 4 add_schedules\napplied 5 add_workflows\napplied 6 add_trace_context\napplied 7 add_job_output\nNow at version 7.\n",
    );
    expect(await cli(["check", "--table", table], io().io)).toBe(0);

    const bad = io();
    expect(await cli(["sql", "--after", "x"], bad.io)).toBe(2);
    expect(await cli(["nope"], bad.io)).toBe(2);
    expect(await cli(["status"], { ...bad.io, env: {} })).toBe(2);
  });
});
