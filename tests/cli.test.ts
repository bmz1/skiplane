import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";

import { run as cli } from "../src/cli.js";
import {
  defineJob,
  defineWorkflow,
  fail,
  type StandardSchemaV1,
} from "../src/index.js";
import { makeSkiplane, tableName, waitFor } from "./helpers.js";

function shape<T>(): StandardSchemaV1<T, T> {
  return {
    "~standard": {
      version: 1,
      vendor: "test",
      validate: (value) => ({ value: value as T }),
    },
  };
}

function io() {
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
}

async function sk(table: string, ...argv: string[]) {
  const c = io();
  const code = await cli([...argv, "--table", table], c.io);
  return { code, ...c.out };
}

describe("CLI: jobs", () => {
  it("lists, filters, shows, retries and cancels jobs", async () => {
    const table = tableName();
    const email = defineJob("email", {
      schema: shape<{ to: string }>(),
      handler: () => fail("smtp down"),
    });
    const report = defineJob("report", { handler: () => {} });
    const s = makeSkiplane({ tableName: table, jobs: [email, report] });

    const { id: failedId } = await s.enqueue(email, { to: "a@x" });
    const { id: laterId } = await s.enqueue(report, null, { delayMs: 60_000 });
    const worker = s.work({ kinds: ["email"] });
    await waitFor(async () => (await s.getJob(failedId))?.status === "failed");
    await worker.stop();

    const all = await sk(table, "jobs");
    expect(all.code).toBe(0);
    expect(all.stdout).toMatch(/^ID\s+KIND\s+STATUS/);
    expect(all.stdout).toContain(failedId);
    expect(all.stdout).toContain(laterId);
    expect(all.stdout).toMatch(/smtp down/);

    const failed = await sk(
      table,
      "jobs",
      "list",
      "--status",
      "failed",
      "--json",
    );
    expect(JSON.parse(failed.stdout).map((j: { id: string }) => j.id)).toEqual([
      failedId,
    ]);
    const byKind = await sk(table, "job", "--kind", "report", "--json");
    expect(JSON.parse(byKind.stdout)).toHaveLength(1);
    expect((await sk(table, "jobs", "--status", "nope")).code).toBe(2);

    const show = await sk(table, "jobs", "show", failedId);
    expect(show.code).toBe(0);
    expect(show.stdout).toMatch(/status:\s+failed/);
    expect(show.stdout).toMatch(/"to": "a@x"/);
    expect((await sk(table, "jobs", "show", randomUUID())).code).toBe(1);
    expect((await sk(table, "jobs", "show", "nope")).code).toBe(2);

    const retry = await sk(
      table,
      "jobs",
      "retry",
      failedId,
      "--delay",
      "60000",
    );
    expect(retry).toMatchObject({ code: 0, stdout: `retried ${failedId}\n` });
    expect((await s.getJob(failedId))?.status).toBe("queued");
    // Only failed or cancelled jobs can be retried.
    expect((await sk(table, "jobs", "retry", failedId)).code).toBe(1);

    const cancel = await sk(table, "jobs", "cancel", failedId, laterId);
    expect(cancel.code).toBe(0);
    expect((await s.getJob(laterId))?.status).toBe("cancelled");
  });
});

describe("CLI: workflows", () => {
  it("shows the step journal, buffered signals and children; signals and cancels", async () => {
    const table = tableName();
    const child = defineWorkflow("child", {
      handler: async (_, ctx) => {
        await ctx.waitForSignal("hold", "never");
      },
    });
    const approval = defineWorkflow("approval", {
      schema: shape<{ doc: string }>(),
      handler: async ({ input }, ctx) => {
        await ctx.step("draft", () => ({ doc: input.doc }));
        const answer = await ctx.waitForSignal<{ ok: boolean }>(
          "wait-approval",
          "approved",
        );
        await ctx.invokeWorkflow("child", child, null);
        return answer;
      },
    });
    const s = makeSkiplane({ tableName: table, workflows: [approval, child] });
    const { id } = await s.workflows.start(approval, { doc: "d1" });
    s.work({ concurrency: 4 });
    await waitFor(
      async () => (await s.workflows.get(id))?.status === "waiting",
    );

    const list = await sk(table, "workflows", "--status", "waiting");
    expect(list.code).toBe(0);
    expect(list.stdout).toContain(id);
    expect(list.stdout).toContain("wait-approval (signal approved)");

    // A signal nobody waits for is buffered; the CLI shows it as such.
    expect(
      (await sk(table, "wf", "signal", id, "other", "--payload", '{"x":1}'))
        .code,
    ).toBe(0);
    let show = await sk(table, "workflows", "show", id);
    expect(show.stdout).toMatch(/Steps \(2\)/);
    expect(show.stdout).toMatch(/draft\s+step\s+completed/);
    expect(show.stdout).toMatch(/wait-approval\s+signal\s+waiting/);
    expect(show.stdout).toMatch(/other\s+\S+ ago|other\s+now/);
    expect(show.stdout).toContain("(buffered)");

    const sent = await sk(
      table,
      "workflows",
      "signal",
      id,
      "approved",
      "--payload",
      '{"ok":true}',
    );
    expect(sent.code).toBe(0);
    expect(sent.stdout).toContain("(woke it)");
    await waitFor(async () => {
      const run = await s.workflows.get(id);
      return (
        run?.status === "waiting" &&
        run.steps.some((st) => st.kind === "workflow")
      );
    });

    show = await sk(table, "workflows", "show", id, "--json");
    const detail = JSON.parse(show.stdout);
    expect(
      detail.signals.map((sg: { consumedBy: string | null }) => sg.consumedBy),
    ).toEqual([null, "wait-approval"]);
    expect(detail.children).toHaveLength(1);
    expect(detail.children[0]).toMatchObject({
      name: "child",
      stepKey: "child",
    });

    const metrics = await sk(table, "metrics", "--json");
    const m = JSON.parse(metrics.stdout);
    expect(
      m.workflows.find((w: { name: string }) => w.name === "approval").counts
        .waiting,
    ).toBe(1);
    expect(m.schedules).toEqual([]);
    const text = await sk(table, "metrics");
    expect(text.stdout).toMatch(/^Jobs\n/);
    expect(text.stdout).toMatch(/Workflows\nNAME\s+QUEUED\s+RUNNING\s+WAITING/);

    const cancel = await sk(table, "workflows", "cancel", id);
    expect(cancel.code).toBe(0);
    await waitFor(
      async () => (await s.workflows.get(id))?.status === "cancelled",
    );
    const childId = detail.children[0].id;
    await waitFor(
      async () => (await s.workflows.get(childId))?.status === "cancelled",
    );
    // Finished: signals aren't delivered and cancel is a no-op.
    expect((await sk(table, "workflows", "signal", id, "approved")).code).toBe(
      1,
    );
    expect((await sk(table, "workflows", "cancel", id)).code).toBe(1);
  });

  it("fails clearly when the workflow tables are not migrated", async () => {
    const table = tableName();
    const s = makeSkiplane({ tableName: table, jobs: [] });
    await s.runMigrations();
    await s.close();
    // Migrated to the latest, so list works; drop the migration record to simulate v3.
    const { testPool } = await import("./setup.js");
    await testPool.query(`DELETE FROM "${table}_migrations" WHERE id > 3`);
    const r = await sk(table, "workflows");
    expect(r.code).toBe(1);
    expect(r.stderr).toMatch(/version 3.*5|SchemaNotMigrated|migrat/i);
    const m = await sk(table, "metrics", "--json");
    expect(JSON.parse(m.stdout)).toMatchObject({
      workflows: null,
      schedules: null,
    });
  });
});

describe("CLI: schedules", () => {
  it("lists, pauses, resumes and triggers", async () => {
    const table = tableName();
    const nightly = defineJob("nightly", {
      schema: shape<{ full: boolean }>(),
      handler: () => {},
    });
    const s = makeSkiplane({
      tableName: table,
      jobs: [nightly],
      schedules: [
        {
          name: "nightly",
          job: nightly,
          cron: "0 3 * * *",
          payload: { full: true },
        },
      ],
    });
    await s.listSchedules(); // syncs the declared schedule

    const list = await sk(table, "schedules");
    expect(list.stdout).toMatch(
      /nightly\s+nightly\s+0 3 \* \* \*\s+UTC\s+in \d+/,
    );
    expect((await sk(table, "schedules", "pause", "nightly")).code).toBe(0);
    expect((await sk(table, "schedules", "--json")).stdout).toContain(
      '"paused": true',
    );
    expect((await sk(table, "schedules", "resume", "nightly")).code).toBe(0);
    expect((await sk(table, "schedules", "pause", "missing")).code).toBe(1);

    const trigger = await sk(table, "schedules", "trigger", "nightly");
    expect(trigger.code).toBe(0);
    const jobId = /job (\S+)/.exec(trigger.stdout)?.[1] as string;
    expect((await s.getJob(jobId))?.payload).toEqual({ full: true });
  });
});

describe("CLI: usage", () => {
  it("exits 2 on bad arguments", async () => {
    const table = tableName();
    expect((await sk(table, "jobs", "frobnicate")).code).toBe(2);
    expect((await sk(table, "jobs", "retry")).code).toBe(2);
    expect((await sk(table, "jobs", "--limit", "0")).code).toBe(2);
    expect(
      (await sk(table, "wf", "signal", randomUUID(), "x", "--payload", "{"))
        .code,
    ).toBe(2);
  });
});
