import { describe, expect, it } from "vitest";

import { defineJob, type Job } from "../src/index.js";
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
    await testPool.query(`DELETE FROM "${table}_migrations" WHERE id = 3`);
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
    expect(rows.map((r) => r.id)).toEqual([1, 2, 3]);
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
});
