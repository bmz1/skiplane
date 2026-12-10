import { describe, expect, expectTypeOf, it } from "vitest";

import {
  defineJob,
  defineWorkflow,
  fail,
  type OutputOf,
  SchemaNotMigratedError,
  type StandardSchemaV1,
  WorkflowStepError,
} from "../src/index.js";
import { makeSkiplane, row, tableName, wait, waitFor } from "./helpers.js";
import { testPool } from "./setup.js";

/** A pass-through Standard Schema that only carries a type. */
function shape<T>(): StandardSchemaV1<T, T> {
  return {
    "~standard": {
      version: 1,
      vendor: "test",
      validate: (value) => ({ value: value as T }),
    },
  };
}

/** Accepts `{ total: number }`; decodes `at` to a Date. */
const Receipt: StandardSchemaV1<
  { total: number; at: string },
  { total: number; at: Date }
> = {
  "~standard": {
    version: 1,
    vendor: "test",
    validate: (value) => {
      const v = value as { total?: unknown; at?: unknown };
      return typeof v?.total === "number" && typeof v.at === "string"
        ? { value: { total: v.total, at: new Date(v.at) } }
        : { issues: [{ message: "expected a receipt" }] };
    },
  },
};

async function steps(table: string, id: string) {
  const { rows } = await testPool.query(
    `SELECT step_key, kind, status, error FROM "${table}_wf_steps"
     WHERE workflow_id = $1 ORDER BY created_at, step_key`,
    [id],
  );
  return rows as {
    step_key: string;
    kind: string;
    status: string;
    error: string | null;
  }[];
}

describe("job output", () => {
  it("stores what a kind with an output schema returns, and only then", async () => {
    let returnBad = false;
    const charge = defineJob("charge", {
      schema: shape<{ cents: number }>(),
      output: Receipt,
      maxAttempts: 1,
      handler: async (job) =>
        returnBad
          ? ({ total: "x" } as never)
          : { total: job.payload.cents / 100, at: "2026-01-01T00:00:00.000Z" },
    });
    const plain = defineJob("plain", {
      handler: async () => ({ ignored: true }),
    });
    expectTypeOf<OutputOf<typeof charge>>().toEqualTypeOf<{
      total: number;
      at: Date;
    }>();
    expectTypeOf<OutputOf<typeof plain>>().toEqualTypeOf<{
      ignored: boolean;
    }>();

    const table = tableName();
    const s = makeSkiplane({ jobs: [charge, plain], tableName: table });
    const completed: unknown[] = [];
    s.on("jobCompleted", ({ job }) => completed.push(job.output));
    const a = await s.enqueue(charge, { cents: 1250 });
    const b = await s.enqueue(plain, undefined);
    s.work({ concurrency: 2 });
    await waitFor(() => completed.length === 2);

    const job = await s.getJob(a.id);
    expect(job?.output).toEqual({
      total: 12.5,
      at: "2026-01-01T00:00:00.000Z",
    });
    expect(completed).toContainEqual({
      total: 12.5,
      at: "2026-01-01T00:00:00.000Z",
    });
    // Kinds without `output` keep ignoring the return value.
    expect((await row(table, b.id)).output).toBeNull();
    expect((await s.getJob(b.id))?.output).toBeUndefined();

    returnBad = true;
    const failed = new Promise<string | null>((resolve) =>
      s.once("jobFailed", ({ job }) => resolve(job.lastError)),
    );
    await s.enqueue(charge, { cents: 1 });
    expect(await failed).toMatch(/expected a receipt/);
  });

  it("requires schema version 7 only for kinds with output", async () => {
    const table = tableName();
    const noop = defineJob("noop", { handler: async () => {} });
    await makeSkiplane({ jobs: [noop], tableName: table }).runMigrations();
    const withOutput = defineJob("o", {
      output: shape<number>(),
      handler: async () => 1,
    });
    const noOutput = defineJob("n", { handler: async () => {} });
    const app = makeSkiplane({
      jobs: [withOutput],
      tableName: table,
      autoMigrate: false,
    });
    const plain = makeSkiplane({
      jobs: [noOutput],
      tableName: table,
      autoMigrate: false,
    });
    await testPool.query(`DELETE FROM "${table}_migrations" WHERE id = 7`);
    await expect(app.verifyMigrations()).rejects.toMatchObject({
      currentVersion: 6,
      requiredVersion: 7,
    });
    await plain.verifyMigrations();
  });
});

describe("ctx.invokeJob", () => {
  it("runs a job as a child and resolves with its typed output", async () => {
    const charge = defineJob("charge", {
      schema: shape<{ cents: number }>(),
      output: Receipt,
      handler: async (job) => ({
        total: job.payload.cents / 100,
        at: "2026-01-01T00:00:00.000Z",
      }),
    });
    const lookup = defineJob("lookup", {
      removeOnComplete: true,
      handler: async (job: { payload: string }) => ({
        name: job.payload.toUpperCase(),
      }),
    });
    const order = defineWorkflow("order", {
      handler: async (_run, ctx) => {
        const [receipt, user] = await ctx.all([
          ctx.invokeJob("charge", charge, { cents: 999 }),
          ctx.invokeJob("lookup", lookup, "ann"),
        ]);
        expectTypeOf(receipt).toEqualTypeOf<{ total: number; at: Date }>();
        expectTypeOf(user).toEqualTypeOf<{ name: string }>();
        if (Math.random() > 2) {
          // @ts-expect-error: wrong payload
          await ctx.invokeJob("bad", charge, { cents: "1" });
        }
        return {
          total: receipt.total,
          isDate: receipt.at instanceof Date,
          name: user.name,
        };
      },
    });
    const table = tableName();
    const s = makeSkiplane({
      jobs: [charge, lookup],
      workflows: [order],
      tableName: table,
    });
    const { id } = await s.workflows.start(order, undefined);
    s.work({ concurrency: 4 });
    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.status).toBe("completed");
    expect(run.output).toEqual({ total: 9.99, isDate: true, name: "ANN" });
    const byKey = new Map(run.steps.map((st) => [st.key, st]));
    expect(run.steps.map((st) => [st.key, st.kind, st.status]).sort()).toEqual([
      ["charge", "job", "completed"],
      ["lookup", "job", "completed"],
    ]);
    const child = await s.getJob(byKey.get("charge")?.childId as string);
    expect(child).toMatchObject({ status: "completed", parentWorkflowId: id });
    // removeOnComplete still hands the output to the parent.
    expect(await s.getJob(byKey.get("lookup")?.childId as string)).toBeNull();
  });

  it("wakes a parent on another worker pool that doesn't declare workflows", async () => {
    const resize = defineJob("resize", {
      handler: async (job: { payload: number }) => job.payload * 2,
    });
    const wf = defineWorkflow("pipeline", {
      handler: async (_run, ctx) => {
        const a = await ctx.invokeJob("a", resize, 1);
        const b = await ctx.invokeJob("b", resize, a);
        return b;
      },
    });
    const table = tableName();
    const orchestrator = makeSkiplane({
      jobs: [resize],
      workflows: [wf],
      tableName: table,
    });
    const media = makeSkiplane({ jobs: [resize], tableName: table });
    orchestrator.work({ workflows: ["pipeline"] });
    media.work({ concurrency: 2 });
    const { id } = await orchestrator.workflows.start(wf, undefined);
    const run = await orchestrator.workflows.waitForResult(id, {
      timeoutMs: 5000,
    });
    expect(run.output).toBe(4);
  });

  it("invokes a job contract whose handler is registered elsewhere", async () => {
    const charge = defineJob("charge", {
      schema: shape<{ cents: number }>(),
      output: Receipt,
    });
    const chargeJob = charge.handle(async (job) => ({
      total: job.payload.cents / 100,
      at: "2026-01-01T00:00:00.000Z",
    }));
    expectTypeOf<OutputOf<typeof charge>>().toEqualTypeOf<{
      total: number;
      at: Date;
    }>();
    expectTypeOf<OutputOf<typeof chargeJob>>().toEqualTypeOf<{
      total: number;
      at: Date;
    }>();
    if (Math.random() > 2) {
      // @ts-expect-error: the handler must return the output schema's input
      charge.handle(async () => ({ total: "x" }));
    }
    const wf = defineWorkflow("checkout", {
      handler: async (_run, ctx) => {
        const receipt = await ctx.invokeJob("charge", charge, { cents: 250 });
        expectTypeOf(receipt).toEqualTypeOf<{ total: number; at: Date }>();
        return receipt.at instanceof Date ? receipt.total : -1;
      },
    });
    const table = tableName();
    const orchestrator = makeSkiplane({
      jobs: [charge],
      workflows: [wf],
      tableName: table,
    });
    const payments = makeSkiplane({ jobs: [chargeJob], tableName: table });
    orchestrator.work({ workflows: ["checkout"] });
    payments.work();
    const { id } = await orchestrator.workflows.start(wf, undefined);
    const run = await orchestrator.workflows.waitForResult(id, {
      timeoutMs: 5000,
    });
    expect(run.output).toBe(2.5);
  });

  it("throws WorkflowStepError when the job fails for good, for a saga to compensate", async () => {
    const flaky = defineJob("flaky", {
      maxAttempts: 2,
      handler: async (): Promise<number> => {
        throw new Error("card declined");
      },
    });
    const refused = defineJob("refused", {
      handler: async () => fail("no stock"),
    });
    const wf = defineWorkflow("saga", {
      handler: async (_run, ctx) => {
        const errors: string[] = [];
        for (const [key, job] of [
          ["flaky", flaky],
          ["refused", refused],
        ] as const) {
          try {
            await ctx.invokeJob(key, job as typeof flaky, undefined);
          } catch (error) {
            expect(error).toBeInstanceOf(WorkflowStepError);
            errors.push((error as Error).message);
          }
        }
        return errors;
      },
    });
    const s = makeSkiplane({ jobs: [flaky, refused], workflows: [wf] });
    const { id } = await s.workflows.start(wf, undefined);
    s.work({ concurrency: 3 });
    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.output).toEqual([
      expect.stringMatching(/Step "flaky" failed: .*card declined/),
      expect.stringMatching(/Step "refused" failed: .*no stock/),
    ]);
  });

  it("resolves the parent when the child is cancelled, reaped, or finished by an older worker", async () => {
    const slow = defineJob("slow", {
      handler: async (job: { payload: string }, { signal }) => {
        if (job.payload === "hang") {
          await new Promise((_, reject) =>
            signal.addEventListener("abort", () => reject(signal.reason)),
          );
        }
        return job.payload;
      },
    });
    const wf = defineWorkflow("parent", {
      handler: async ({ input }: { input: string }, ctx) => {
        try {
          return await ctx.invokeJob("child", slow, input, {
            delayMs: input === "later" ? 60_000 : 0,
            maxAttempts: 1,
          });
        } catch (error) {
          return (error as Error).message;
        }
      },
    });
    const table = tableName();
    const s = makeSkiplane({
      jobs: [slow],
      workflows: [wf],
      tableName: table,
      leaseMs: 300,
    });
    const childOf = async (id: string) =>
      waitFor(async () => {
        const run = await s.workflows.get(id);
        return run?.status === "waiting" ? run.steps[0]?.childId : null;
      });

    // Cancelled while queued.
    const cancelled = await s.workflows.start(wf, "later");
    const pool = s.work({ workflows: ["parent"], concurrency: 4 });
    const cancelledChild = await childOf(cancelled.id);
    expect(await s.cancel(cancelledChild)).toBe(true);
    expect(
      (await s.workflows.waitForResult(cancelled.id, { timeoutMs: 5000 }))
        .output,
    ).toMatch(/was cancelled/);

    // Finished by a worker that doesn't resolve parents (pre-2.7): swept.
    const old = await s.workflows.start(wf, "later");
    const oldChild = await childOf(old.id);
    await testPool.query(
      `UPDATE "${table}" SET status = 'completed', output = '"legacy"' WHERE id = $1`,
      [oldChild],
    );
    expect(
      (await s.workflows.waitForResult(old.id, { timeoutMs: 5000 })).output,
    ).toBe("legacy");

    // Claimed by a worker that died: reaped out of attempts.
    const reaped = await s.workflows.start(wf, "hang");
    const reapedChild = await childOf(reaped.id);
    await waitFor(async () => (await row(table, reapedChild)) !== undefined);
    const dead = makeSkiplane({ jobs: [slow], tableName: table, leaseMs: 300 });
    const crashed = dead.work({ kinds: ["slow"] });
    await waitFor(
      async () => (await row(table, reapedChild)).status === "processing",
    );
    // Simulate a crash: the dead worker stops renewing without settling.
    await testPool.query(
      `UPDATE "${table}" SET locked_by = gen_random_uuid() WHERE id = $1`,
      [reapedChild],
    );
    void crashed.stop();
    // Any worker running the kind reaps it; out of attempts, it fails.
    s.work({ kinds: ["slow"] });
    expect(
      (await s.workflows.waitForResult(reaped.id, { timeoutMs: 5000 })).output,
    ).toMatch(/StalledJobError/);
    await pool.stop();
  }, 15_000);

  it("cancelling the parent cancels its queued child jobs", async () => {
    const later = defineJob("later", { handler: async () => 1 });
    const wf = defineWorkflow("p", {
      handler: async (_run, ctx) =>
        ctx.invokeJob("child", later, undefined, { delayMs: 60_000 }),
    });
    const s = makeSkiplane({ jobs: [later], workflows: [wf] });
    const { id } = await s.workflows.start(wf, undefined);
    s.work({ workflows: ["p"] });
    const childId = await waitFor(async () => {
      const run = await s.workflows.get(id);
      return run?.status === "waiting" ? run.steps[0]?.childId : null;
    });
    expect(await s.workflows.cancel(id)).toBe(true);
    expect((await s.getJob(childId))?.status).toBe("cancelled");
    expect((await s.workflows.get(id))?.status).toBe("cancelled");
  });

  it("needs schema version 7, checked when first used", async () => {
    const j = defineJob("j", { handler: async () => 1 });
    const wf = defineWorkflow("w", {
      handler: async (_run, ctx) => ctx.invokeJob("j", j, undefined),
    });
    const table = tableName();
    await makeSkiplane({ jobs: [j], tableName: table }).runMigrations();
    await testPool.query(
      `ALTER TABLE "${table}" DROP COLUMN output, DROP COLUMN parent_workflow_id,
         DROP COLUMN parent_step_key`,
    );
    await testPool.query(`DELETE FROM "${table}_migrations" WHERE id = 7`);
    const s = makeSkiplane({
      jobs: [j],
      workflows: [wf],
      tableName: table,
      autoMigrate: false,
    });
    // Workflows alone still run on version 6.
    await s.verifyMigrations();
    const failed = new Promise<unknown>((resolve) =>
      s.once("workflowFailed", ({ error }) => resolve(error)),
    );
    await s.workflows.start(wf, undefined, { maxAttempts: 1 });
    s.work();
    expect(await failed).toBeInstanceOf(SchemaNotMigratedError);
  });
});

describe("ctx.race", () => {
  it("returns the first branch, checkpoints it, and cancels the losers' waits", async () => {
    const wf = defineWorkflow("approval", {
      handler: async (_run, ctx) => {
        const result = await ctx.race("decision", {
          approved: (c) =>
            c.waitForSignal<{ by: string }>("approve", "approve"),
          timeout: (c) => c.sleep("deadline", { delayMs: 300 }),
        });
        expectTypeOf(result).toEqualTypeOf<
          | { winner: "approved"; value: { by: string } }
          // biome-ignore lint/suspicious/noConfusingVoidType: ctx.sleep resolves void
          | { winner: "timeout"; value: void }
        >();
        await ctx.sleep("after", { delayMs: 400 });
        return result.winner === "approved" ? result.value.by : "timed out";
      },
    });
    const table = tableName();
    const s = makeSkiplane({ workflows: [wf], tableName: table });
    s.work({ concurrency: 2 });

    const approved = await s.workflows.start(wf, undefined);
    await waitFor(
      async () => (await s.workflows.get(approved.id))?.status === "waiting",
    );
    await s.workflows.signal(approved.id, "approve", { by: "ann" });
    const timedOut = await s.workflows.start(wf, undefined);

    const a = await s.workflows.waitForResult(approved.id, { timeoutMs: 5000 });
    expect(a.output).toBe("ann");
    const ran = await steps(table, approved.id);
    expect(ran.slice(0, 2)).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ step_key: "approve", status: "completed" }),
        expect.objectContaining({ step_key: "deadline", status: "cancelled" }),
      ]),
    );
    expect(ran.slice(2)).toEqual([
      expect.objectContaining({
        step_key: "decision",
        kind: "race",
        status: "completed",
      }),
      expect.objectContaining({ step_key: "after", status: "completed" }),
    ]);
    // The cancelled deadline (300 ms) fell inside the 400 ms sleep: no extra
    // turn for it. Turns: park, signal, after-sleep.
    expect(a.turns).toBe(3);

    const t = await s.workflows.waitForResult(timedOut.id, {
      timeoutMs: 5000,
    });
    expect(t.output).toBe("timed out");
    expect(t.steps.find((st) => st.key === "approve")?.status).toBe(
      "cancelled",
    );
    // A signal after the race is not consumed by the cancelled wait.
    const late = await s.workflows.signal(timedOut.id, "approve", {});
    expect(late.delivered).toBe(false);
  });

  it("replays the checkpointed winner without re-running branches", async () => {
    let runs = 0;
    const wf = defineWorkflow("stable", {
      handler: async (_run, ctx) => {
        const r = await ctx.race("pick", {
          fast: async (c) => {
            runs += 1;
            return c.step("fast-step", () => "fast");
          },
          slow: (c) => c.sleep("slow-sleep", { delayMs: 50 }),
        });
        // By the next turn the slow branch would be done too.
        await ctx.sleep("later", { delayMs: 100 });
        return r;
      },
    });
    const s = makeSkiplane({ workflows: [wf] });
    const { id } = await s.workflows.start(wf, undefined);
    s.work();
    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.output).toEqual({ winner: "fast", value: "fast" });
    expect(run.turns).toBe(2);
    expect(runs).toBe(1);
  });

  it("cancels a losing child job and checkpoints a failing winner", async () => {
    const later = defineJob("later", { handler: async () => "job" });
    const broken = defineJob("broken", {
      maxAttempts: 1,
      handler: async (): Promise<string> => {
        throw new Error("boom");
      },
    });
    const wf = defineWorkflow("children", {
      handler: async (_run, ctx) => {
        const first = await ctx.race("slow-job", {
          job: (c) =>
            c.invokeJob("queued", later, undefined, { delayMs: 60_000 }),
          timeout: async (c) => {
            await c.sleep("t", { delayMs: 20 });
            return "timeout";
          },
        });
        let second: string;
        try {
          await ctx.race("failing", {
            job: (c) => c.invokeJob("broken", broken, undefined),
            never: (c) => c.waitForSignal("never", "never"),
          });
          second = "no";
        } catch (error) {
          second = (error as Error).message;
        }
        return { first: first.value, second };
      },
    });
    const s = makeSkiplane({ jobs: [later, broken], workflows: [wf] });
    const { id } = await s.workflows.start(wf, undefined);
    s.work({ concurrency: 2 });
    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.output).toEqual({
      first: "timeout",
      second: expect.stringMatching(/Step "failing" failed: .*boom/),
    });
    const queued = run.steps.find((st) => st.key === "queued");
    expect(queued?.status).toBe("cancelled");
    expect((await s.getJob(queued?.childId as string))?.status).toBe(
      "cancelled",
    );
    expect(run.steps.find((st) => st.key === "never")?.status).toBe(
      "cancelled",
    );
  });

  it("cancels a wait a losing branch registers after the race was decided", async () => {
    const wf = defineWorkflow("late-loser", {
      handler: async (_run, ctx) => {
        const r = await ctx.race("r", {
          quick: async () => "quick",
          slow: async (c) => {
            await c.step("work", async () => {
              await wait(50);
              return 1;
            });
            return c.waitForSignal("never", "never");
          },
        });
        await ctx.sleep("s", { delayMs: 100 });
        return r.winner;
      },
    });
    const table = tableName();
    const s = makeSkiplane({ workflows: [wf], tableName: table });
    const { id } = await s.workflows.start(wf, undefined);
    s.work();
    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.output).toBe("quick");
    // The slow branch's step had started; it finished, then stopped there.
    expect(run.steps.find((st) => st.key === "work")?.status).toBe("completed");
    expect(run.steps.find((st) => st.key === "never")).toBeUndefined();
  });
});

describe("workflow schedules", () => {
  it("starts a workflow on each tick, skipping overlaps", async () => {
    const report = defineWorkflow("report", {
      schema: shape<{ scope: string }>(),
      handler: async ({ input }, ctx) => {
        await ctx.waitForSignal("done", "done");
        return input.scope;
      },
    });
    const table = tableName();
    const s = makeSkiplane({
      workflows: [report],
      tableName: table,
      schedules: [
        {
          name: "nightly",
          workflow: report,
          input: { scope: "all" },
          cron: "* * * * * *",
          overlap: "skip",
        },
      ],
    });
    if (Math.random() > 2) {
      makeSkiplane({
        workflows: [report],
        schedules: [
          {
            name: "x",
            workflow: report,
            // @ts-expect-error: wrong input
            input: { scope: 1 },
            cron: "* * * * *",
          },
        ],
      });
    }
    const ticks: { target: string; jobId: string | null }[] = [];
    s.on("scheduleTicked", (run) => ticks.push(run));
    s.work();
    await waitFor(() => ticks.length >= 2, 5000);
    const started = ticks.filter((t) => t.jobId !== null);
    expect(started).toHaveLength(1);
    expect(ticks.every((t) => t.target === "workflow")).toBe(true);
    const id = started[0]?.jobId as string;
    expect((await s.workflows.get(id))?.input).toEqual({ scope: "all" });

    const [info] = await s.listSchedules();
    expect(info).toMatchObject({
      name: "nightly",
      target: "workflow",
      kind: "report",
    });
    expect(await s.triggerSchedule("nightly")).toEqual({
      id,
      deduplicated: true,
    });
    await s.workflows.signal(id, "done");
    expect(
      (await s.workflows.waitForResult(id, { timeoutMs: 5000 })).output,
    ).toBe("all");
  });
});
