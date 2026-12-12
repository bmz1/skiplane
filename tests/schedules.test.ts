import { describe, expect, expectTypeOf, it } from "vitest";

import {
  defineJob,
  type ScheduledRun,
  SchemaNotMigratedError,
  type StandardSchemaV1,
} from "../src/index.js";
import { planTicks } from "../src/internal/scheduler.js";
import { makeSkiplane, tableName, wait, waitFor } from "./helpers.js";
import { testPool } from "./setup.js";

const Report: StandardSchemaV1<{ scope: string }, { scope: string }> = {
  "~standard": {
    version: 1,
    vendor: "test",
    validate: (v) =>
      typeof (v as { scope?: unknown })?.scope === "string"
        ? { value: v as { scope: string } }
        : { issues: [{ message: "scope required", path: ["scope"] }] },
  },
};

const noop = defineJob("noop", { handler: async () => {} });
const report = defineJob("report", { schema: Report, handler: async () => {} });

const EVERY_SECOND = "* * * * * *";
const EVERY_MINUTE = "* * * * *";

async function jobs(table: string) {
  const { rows } = await testPool.query<{
    id: string;
    kind: string;
    payload: unknown;
    available_at: Date;
    priority: number;
    max_attempts: number;
    status: string;
  }>(`SELECT * FROM "${table}" ORDER BY available_at, created_at`);
  return rows;
}

async function schedule(table: string, name: string) {
  const { rows } = await testPool.query(
    `SELECT * FROM "${table}_schedules" WHERE name = $1`,
    [name],
  );
  return rows[0];
}

function at(iso: string) {
  return new Date(iso);
}

describe("planTicks", () => {
  const base = {
    cron: "0 * * * *",
    timezone: "UTC",
    next_run_at: at("2026-01-01T01:00:00Z"),
  };
  const now = at("2026-01-01T04:30:00Z");

  it("latest: runs only the most recent missed tick", () => {
    expect(planTicks({ ...base, catch_up: "latest" }, now)).toEqual({
      ticks: [at("2026-01-01T04:00:00Z")],
      next: at("2026-01-01T05:00:00Z"),
    });
  });

  it("none: skips ticks seen more than a minute late, runs punctual ones", () => {
    expect(planTicks({ ...base, catch_up: "none" }, now)).toEqual({
      ticks: [],
      next: at("2026-01-01T05:00:00Z"),
    });
    expect(
      planTicks({ ...base, catch_up: "none" }, at("2026-01-01T04:00:30Z"))
        .ticks,
    ).toEqual([at("2026-01-01T04:00:00Z")]);
  });

  it("all: backfills every missed tick, oldest first, in bounded batches", () => {
    expect(planTicks({ ...base, catch_up: "all" }, now)).toEqual({
      ticks: [1, 2, 3, 4].map((h) => at(`2026-01-01T0${h}:00:00Z`)),
      next: at("2026-01-01T05:00:00Z"),
    });
    const long = planTicks(
      { ...base, cron: EVERY_MINUTE, catch_up: "all" },
      now,
    );
    expect(long.ticks).toHaveLength(100);
    expect(long.next).toEqual(at("2026-01-01T02:40:00Z"));
  });

  it("reads patterns in the schedule's time zone, across DST changes", () => {
    const daily = {
      cron: "30 2 * * *",
      timezone: "Europe/Budapest",
      catch_up: "latest" as const,
    };
    // 02:30 doesn't exist on 2026-03-29 (spring forward): next valid instant.
    expect(
      planTicks(
        { ...daily, next_run_at: at("2026-03-29T00:30:00Z") },
        at("2026-03-29T00:30:00Z"),
      ).next,
    ).toEqual(at("2026-03-29T01:00:00Z"));
    // 02:30 happens twice on 2026-10-25 (fall back): runs once.
    const fallBack = planTicks(
      { ...daily, next_run_at: at("2026-10-25T00:30:00Z") },
      at("2026-10-25T00:30:00Z"),
    );
    expect(fallBack.ticks).toEqual([at("2026-10-25T00:30:00Z")]);
    expect(fallBack.next).toEqual(at("2026-10-26T01:30:00Z"));
  });
});

describe("schedules", () => {
  it("types each schedule's payload by its job", () => {
    const table = tableName();
    makeSkiplane({
      jobs: [noop, report],
      tableName: table,
      schedules: [
        { name: "a", job: report, cron: EVERY_MINUTE, payload: { scope: "x" } },
        { name: "b", job: noop, cron: EVERY_MINUTE },
        // @ts-expect-error report needs a payload
        { name: "c", job: report, cron: EVERY_MINUTE },
        // @ts-expect-error wrong payload shape
        { name: "d", job: report, cron: EVERY_MINUTE, payload: { nope: 1 } },
      ],
    });
    expectTypeOf<ScheduledRun["jobId"]>().toEqualTypeOf<string | null>();
  });

  it("rejects bad declarations at construction", () => {
    const make = (schedule: Record<string, unknown>) => () =>
      makeSkiplane({
        jobs: [noop],
        schedules: [
          // biome-ignore lint/suspicious/noExplicitAny: testing runtime checks
          { name: "s", job: noop, cron: EVERY_MINUTE, ...schedule } as any,
        ],
      });
    expect(make({ cron: "bogus" })).toThrow(/Invalid cron schedule "bogus"/);
    expect(make({ timezone: "Mars/Base" })).toThrow(/Mars\/Base/);
    expect(make({ cron: "0 0 31 2 *" })).toThrow(/never fires/);
    expect(make({ catchUp: "some" })).toThrow(/catchUp must be one of/);
    expect(make({ overlap: "maybe" })).toThrow(/overlap must be one of/);
    expect(make({ job: report })).toThrow(/not registered/);
    expect(() =>
      makeSkiplane({
        jobs: [noop],
        schedules: [
          { name: "s", job: noop, cron: EVERY_MINUTE },
          { name: "s", job: noop, cron: EVERY_MINUTE },
        ],
      }),
    ).toThrow(/Duplicate schedule name: s/);
  });

  it("validates payloads with the job's schema before the first sync", async () => {
    const app = makeSkiplane({
      jobs: [report],
      schedules: [
        // biome-ignore lint/suspicious/noExplicitAny: invalid on purpose
        { name: "bad", job: report, cron: EVERY_MINUTE, payload: {} as any },
      ],
    });
    await expect(app.listSchedules()).rejects.toThrow(
      /Schedule "bad" has an invalid payload/,
    );
  });

  it("enqueues each tick exactly once across competing processes", async () => {
    const table = tableName();
    const runs: ScheduledRun[] = [];
    const options = {
      jobs: [report] as const,
      tableName: table,
      schedules: [
        {
          name: "every-second",
          job: report,
          cron: EVERY_SECOND,
          payload: { scope: "all" },
          priority: 7,
        },
      ],
    };
    const apps = [
      makeSkiplane(options),
      makeSkiplane(options),
      makeSkiplane(options),
    ];
    for (const app of apps) {
      app.on("scheduleTicked", (run) => runs.push(run));
      app.work({ concurrency: 2 });
      app.work({ concurrency: 2 }); // several workers in one process share a ticker
    }
    await waitFor(() => runs.length >= 3, 6000);
    await Promise.all(apps.map((app) => app.close()));

    const rows = await jobs(table);
    // Use the tick times the schedulers reported: a job still running when
    // close() stops its worker is handed back with available_at = NOW().
    const ticks = runs.map((r) => r.scheduledFor.getTime());
    expect(new Set(ticks).size).toBe(ticks.length);
    expect(ticks.every((t) => t % 1000 === 0)).toBe(true);
    expect(rows.length).toBe(runs.length);
    expect(new Set(rows.map((r) => r.id))).toEqual(
      new Set(runs.map((r) => r.jobId)),
    );
    expect(rows[0]).toMatchObject({
      kind: "report",
      payload: { scope: "all" },
      priority: 7,
      max_attempts: 5,
    });
    expect(runs[0]).toMatchObject({ schedule: "every-second", kind: "report" });
    expect((await schedule(table, "every-second")).last_run_at).toEqual(
      new Date(Math.max(...ticks)),
    );
  });

  it.each([
    ["latest", 1],
    ["none", 0],
    ["all", 10],
  ] as const)("catchUp %s after downtime", async (catchUp, expected) => {
    const table = tableName();
    // Hourly, at the minute five minutes ago: the latest tick is 5 min late.
    const latest = new Date(Date.now() - 5 * 60_000);
    latest.setUTCSeconds(0, 0);
    const runs: ScheduledRun[] = [];
    const app = makeSkiplane({
      jobs: [noop],
      tableName: table,
      schedules: [
        {
          name: "hourly",
          job: noop,
          cron: `${latest.getUTCMinutes()} * * * *`,
          catchUp,
        },
      ],
    });
    app.on("scheduleTicked", (run) => runs.push(run));
    await app.listSchedules(); // syncs
    // Ten missed ticks: the cursor sits nine hours before the latest one.
    await testPool.query(`UPDATE "${table}_schedules" SET next_run_at = $1`, [
      new Date(latest.getTime() - 9 * 3_600_000),
    ]);
    const worker = app.work();
    await waitFor(
      async () => (await schedule(table, "hourly")).next_run_at > new Date(),
    );
    await worker.stop();
    expect(await jobs(table)).toHaveLength(expected);
    expect(runs.map((r) => r.scheduledFor.getTime())).toEqual(
      Array.from(
        { length: expected },
        (_, i) => latest.getTime() - (expected - 1 - i) * 3_600_000,
      ),
    );
  });

  it('overlap "skip" drops ticks while the previous run is active', async () => {
    const table = tableName();
    let release!: () => void;
    const blocked = new Promise<void>((r) => {
      release = r;
    });
    const slow = defineJob("slow", { handler: () => blocked });
    const runs: ScheduledRun[] = [];
    const app = makeSkiplane({
      jobs: [slow],
      tableName: table,
      schedules: [
        { name: "slow", job: slow, cron: EVERY_SECOND, overlap: "skip" },
      ],
    });
    app.on("scheduleTicked", (run) => runs.push(run));
    app.work({ concurrency: 5 });
    await waitFor(() => runs.some((r) => r.jobId === null), 5000);
    expect(
      (await jobs(table)).filter((r) => r.status !== "completed"),
    ).toHaveLength(1);
    // A manual trigger honours overlap too.
    expect(await app.triggerSchedule("slow")).toMatchObject({
      deduplicated: true,
    });
    release();
  });

  it("pause, resume, trigger, remove and list", async () => {
    const table = tableName();
    const app = makeSkiplane({
      jobs: [noop],
      tableName: table,
      schedules: [{ name: "hourly", job: noop, cron: "0 * * * *" }],
    });
    // A row no instance declares any more is listed but never ticked.
    await app.listSchedules();
    await testPool.query(
      `INSERT INTO "${table}_schedules"
         (name, kind, cron, timezone, payload, priority, max_attempts, catch_up, overlap, next_run_at)
       VALUES ('old', 'noop', '* * * * * *', 'UTC', 'null', 0, 5, 'latest', 'allow', NOW() - INTERVAL '1 hour')`,
    );

    expect(await app.listSchedules()).toMatchObject([
      {
        name: "hourly",
        cron: "0 * * * *",
        timezone: "UTC",
        catchUp: "latest",
        overlap: "allow",
        paused: false,
        lastRunAt: null,
        declared: true,
      },
      { name: "old", declared: false },
    ]);

    const triggered = await app.triggerSchedule("hourly");
    expect(triggered).toMatchObject({ deduplicated: false });
    expect(await app.triggerSchedule("missing")).toBeNull();

    await testPool.query(
      `UPDATE "${table}_schedules" SET next_run_at = NOW() - INTERVAL '1 hour' WHERE name='hourly'`,
    );
    const due = await schedule(table, "hourly");
    expect(await app.resumeSchedule("hourly")).toBe(true);
    expect((await schedule(table, "hourly")).next_run_at).toEqual(
      due.next_run_at,
    );
    expect(await app.pauseSchedule("hourly")).toBe(true);
    await testPool.query(
      `UPDATE "${table}_schedules" SET next_run_at = NOW() - INTERVAL '1 hour'`,
    );
    const worker = app.work();
    await wait(200);
    await worker.stop();
    // Only the manual trigger: neither the paused nor the undeclared row ticked.
    expect((await jobs(table)).map((r) => r.id)).toEqual([triggered?.id]);

    expect(await app.resumeSchedule("hourly")).toBe(true);
    const resumed = await schedule(table, "hourly");
    expect(resumed.paused).toBe(false);
    expect(resumed.next_run_at.getTime()).toBeGreaterThan(Date.now());
    expect(resumed.next_run_at.getUTCMinutes()).toBe(0);

    expect(await app.removeSchedule("old")).toBe(true);
    expect(await app.removeSchedule("old")).toBe(false);
    expect(await app.pauseSchedule("old")).toBe(false);
    expect(await app.resumeSchedule("old")).toBe(false);
    expect((await app.listSchedules()).map((s) => s.name)).toEqual(["hourly"]);
  });

  it("redeploys keep the cursor unless the pattern or zone changed", async () => {
    const table = tableName();
    const declare = (cron: string, payload: unknown, timezone?: string) =>
      makeSkiplane({
        jobs: [noop],
        tableName: table,
        schedules: [{ name: "s", job: noop, cron, payload, timezone }],
      }).listSchedules();

    await declare("0 3 * * *", 1);
    const past = new Date(Date.now() - 3_600_000);
    await testPool.query(
      `UPDATE "${table}_schedules" SET next_run_at = $1, paused = TRUE`,
      [past],
    );
    await declare("0 3 * * *", 2);
    expect(await schedule(table, "s")).toMatchObject({
      next_run_at: past,
      payload: 2,
      paused: true, // runtime state survives redeclaring
    });
    await declare("0 4 * * *", 2);
    const retimed = await schedule(table, "s");
    expect(retimed.next_run_at.getTime()).toBeGreaterThan(Date.now());
    expect(retimed.next_run_at.getUTCHours()).toBe(4);
    await declare("0 4 * * *", 2, "America/New_York");
    expect((await schedule(table, "s")).timezone).toBe("America/New_York");
  });

  it("only instances with schedules require schema version 4", async () => {
    const table = tableName();
    // A database migrated by 2.1 (version 3), with autoMigrate off.
    await makeSkiplane({ jobs: [noop], tableName: table }).runMigrations();
    await testPool.query(`DROP TABLE "${table}_schedules"`);
    await testPool.query(
      `DROP TABLE "${table}_wf_signals", "${table}_wf_steps", "${table}_workflows"`,
    );
    await testPool.query(
      `ALTER TABLE "${table}" DROP COLUMN trace_context, DROP COLUMN output,
         DROP COLUMN parent_workflow_id, DROP COLUMN parent_step_key`,
    );
    await testPool.query(`DELETE FROM "${table}_migrations" WHERE id >= 4`);

    const plain = makeSkiplane({
      jobs: [noop],
      tableName: table,
      autoMigrate: false,
    });
    await plain.verifyMigrations();
    expect(await plain.migrationStatus()).toMatchObject({
      currentVersion: 3,
      requiredVersion: 3,
      pending: [
        { version: 4, name: "add_schedules" },
        { version: 5, name: "add_workflows" },
        { version: 6, name: "add_trace_context" },
        { version: 7, name: "add_job_output" },
      ],
      upToDate: true,
    });
    await expect(plain.listSchedules()).rejects.toBeInstanceOf(
      SchemaNotMigratedError,
    );

    const scheduled = makeSkiplane({
      jobs: [noop],
      tableName: table,
      autoMigrate: false,
      schedules: [{ name: "s", job: noop, cron: EVERY_MINUTE }],
    });
    await expect(scheduled.verifyMigrations()).rejects.toMatchObject({
      currentVersion: 3,
      requiredVersion: 4,
    });
    await plain.runMigrations();
    await scheduled.verifyMigrations();
    expect(await scheduled.listSchedules()).toHaveLength(1);
  });
});
