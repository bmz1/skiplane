import { describe, expect, expectTypeOf, it } from "vitest";

import {
  DuplicateStepKeyError,
  defineJob,
  defineWorkflow,
  fail,
  type StandardSchemaV1,
  WorkflowNotFoundError,
  WorkflowStepError,
} from "../src/index.js";
import { makeSkiplane, tableName, wait, waitFor } from "./helpers.js";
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

const IsoDate: StandardSchemaV1<unknown, Date> = {
  "~standard": {
    version: 1,
    vendor: "test",
    validate: (value) =>
      typeof value === "string"
        ? { value: new Date(value) }
        : { issues: [{ message: "expected an ISO string" }] },
  },
};

describe("workflows", () => {
  it("runs steps once, checkpoints them, and returns the output", async () => {
    const calls: string[] = [];
    const order = defineWorkflow("order", {
      schema: shape<{ sku: string; qty: number }>(),
      handler: async ({ input }, ctx) => {
        const reserved = await ctx.step("reserve", () => {
          calls.push("reserve");
          return { reservation: `${input.sku}x${input.qty}` };
        });
        await ctx.sleep("pause", { delayMs: 30 });
        const charged = await ctx.step("charge", () => {
          calls.push("charge");
          return 42;
        });
        return { ...reserved, charged };
      },
    });
    const s = makeSkiplane({ workflows: [order] });
    const events: string[] = [];
    s.on("workflowStarted", () => events.push("started"));
    s.on("workflowSuspended", () => events.push("suspended"));
    s.on("workflowStepCompleted", ({ stepKey }) => events.push(stepKey));
    s.on("workflowCompleted", () => events.push("completed"));

    const { id, deduplicated } = await s.workflows.start(order, {
      sku: "A",
      qty: 2,
    });
    expect(deduplicated).toBe(false);
    s.work({ concurrency: 2 });
    const done = await s.workflows.waitForResult(id, { timeoutMs: 5000 });

    expect(done.status).toBe("completed");
    expect(done.output).toEqual({ reservation: "Ax2", charged: 42 });
    expect(done.turns).toBe(2);
    expect(calls).toEqual(["reserve", "charge"]);
    expect(done.steps.map((st) => [st.key, st.kind, st.status])).toEqual([
      ["reserve", "step", "completed"],
      ["pause", "sleep", "completed"],
      ["charge", "step", "completed"],
    ]);
    expect(events).toEqual([
      "started",
      "reserve",
      "suspended",
      "charge",
      "completed",
    ]);
  });

  it("types start, get and the run output from the definition", async () => {
    const wf = defineWorkflow("typed", {
      schema: shape<{ n: number }>(),
      handler: async ({ input }) => input.n * 2,
    });
    const s = makeSkiplane({ workflows: [wf] });
    if (Math.random() > 2) {
      // @ts-expect-error: wrong input
      await s.workflows.start(wf, { n: "x" });
      // @ts-expect-error: unknown workflow
      await s.workflows.start("nope", {});
    }
    const { id } = await s.workflows.start("typed", { n: 4 });
    s.work();
    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expectTypeOf(run.output).toEqualTypeOf<number | null>();
    expect(run.output).toBe(8);
  });

  it("returns stored JSON on the first run too, and decodes with a step schema", async () => {
    const seen: unknown[] = [];
    const wf = defineWorkflow("dates", {
      handler: async (_run, ctx) => {
        const raw = await ctx.step("raw", () => new Date(0));
        const decoded = await ctx.step("decoded", () => new Date(0), {
          schema: IsoDate,
        });
        seen.push(typeof raw, decoded instanceof Date);
        await ctx.sleep("tick", { delayMs: 1 });
      },
    });
    const s = makeSkiplane({ workflows: [wf] });
    const { id } = await s.workflows.start(wf, undefined);
    s.work();
    await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    // Same values on the first turn and the replay.
    expect(seen).toEqual(["string", true, "string", true]);
  });

  it("retries a step inline and gives up with WorkflowStepError for a saga to compensate", async () => {
    let flaky = 0;
    const compensated: string[] = [];
    const wf = defineWorkflow("saga", {
      defaultStepOptions: { maxAttempts: 3, backoff: () => 5 },
      handler: async (_run, ctx) => {
        const ok = await ctx.step("flaky", (step) => {
          flaky += 1;
          if (step.attempt < 3) throw new Error(`boom ${step.attempt}`);
          return step.idempotencyKey;
        });
        await ctx.step("book", () => "booked");
        try {
          await ctx.step("pay", () => {
            throw new Error("card declined");
          });
        } catch (error) {
          expect(error).toBeInstanceOf(WorkflowStepError);
          expect((error as WorkflowStepError).stepKey).toBe("pay");
          expect((error as WorkflowStepError).attempts).toBe(3);
          await ctx.step("unbook", () => {
            compensated.push("unbook");
          });
          return { ok, refunded: true };
        }
        return { ok, refunded: false };
      },
    });
    const s = makeSkiplane({ workflows: [wf] });
    const { id } = await s.workflows.start(wf, undefined);
    s.work();
    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.status).toBe("completed");
    expect(run.output).toEqual({ ok: `${id}:flaky`, refunded: true });
    expect(flaky).toBe(3);
    expect(compensated).toEqual(["unbook"]);
    const pay = run.steps.find((st) => st.key === "pay");
    expect(pay).toMatchObject({ status: "failed", attempts: 3 });
    expect(pay?.error).toContain("card declined");
  });

  it("parks long step retries instead of holding the slot", async () => {
    let attempts = 0;
    const wf = defineWorkflow("parked", {
      inlineRetryMs: 0,
      handler: async (_run, ctx) =>
        ctx.step(
          "slow-retry",
          () => {
            attempts += 1;
            if (attempts === 1) throw new Error("not yet");
            return "ok";
          },
          { maxAttempts: 2, backoff: () => 50 },
        ),
    });
    const s = makeSkiplane({ workflows: [wf] });
    const suspended: string[][] = [];
    s.on("workflowSuspended", ({ waitingOn }) => suspended.push(waitingOn));
    const { id } = await s.workflows.start(wf, undefined);
    s.work();
    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.output).toBe("ok");
    expect(run.turns).toBe(2);
    expect(suspended).toEqual([["slow-retry"]]);
  });

  it("fail() in a step fails it without retries", async () => {
    let calls = 0;
    const wf = defineWorkflow("no-retry", {
      handler: async (_run, ctx) =>
        ctx.step("once", () => {
          calls += 1;
          return fail("bad input");
        }),
    });
    const s = makeSkiplane({ workflows: [wf] });
    const { id } = await s.workflows.start(wf, undefined, { maxAttempts: 1 });
    s.work();
    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.status).toBe("failed");
    expect(calls).toBe(1);
    expect(run.lastError).toContain('Step "once" failed: bad input');
  });

  it("rejects a reused step key in one run", async () => {
    const wf = defineWorkflow("dupe-key", {
      handler: async (_run, ctx) => {
        await ctx.step("a", () => 1);
        await ctx.step("a", () => 2);
      },
    });
    const s = makeSkiplane({ workflows: [wf] });
    const failed: unknown[] = [];
    s.on("workflowFailed", ({ error }) => failed.push(error));
    const { id } = await s.workflows.start(wf, undefined, { maxAttempts: 1 });
    s.work();
    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.status).toBe("failed");
    expect(failed[0]).toBeInstanceOf(DuplicateStepKeyError);
  });

  it("frees the worker slot while sleeping", async () => {
    const sleeper = defineWorkflow("sleeper", {
      handler: async (_run, ctx) => {
        await ctx.sleep("nap", { delayMs: 300 });
        return "rested";
      },
    });
    const quick = defineWorkflow("quick", { handler: () => "fast" });
    const s = makeSkiplane({ workflows: [sleeper, quick] });
    const a = await s.workflows.start(sleeper, undefined);
    s.work({ concurrency: 1 });
    await waitFor(
      async () => (await s.workflows.get(a.id))?.status === "waiting",
    );
    const b = await s.workflows.start(quick, undefined);
    const fast = await s.workflows.waitForResult(b.id, { timeoutMs: 5000 });
    expect(fast.output).toBe("fast");
    expect((await s.workflows.get(a.id))?.status).toBe("waiting");
    const slow = await s.workflows.waitForResult(a.id, { timeoutMs: 5000 });
    expect(slow.output).toBe("rested");
  });

  it("buffers early signals, consumes them in order, dedupes and times out", async () => {
    const wf = defineWorkflow("approvals", {
      handler: async (_run, ctx) => {
        const first = await ctx.waitForSignal<{ by: string }>(
          "first",
          "approve",
        );
        const second = await ctx.waitForSignal<{ by: string }>(
          "second",
          "approve",
        );
        const third = await ctx.waitForSignal("third", "approve", {
          timeoutMs: 50,
        });
        return { first: first.by, second: second.by, third };
      },
    });
    const s = makeSkiplane({ workflows: [wf] });
    const { id } = await s.workflows.start(wf, undefined);

    // Before any worker runs: buffered.
    expect(
      await s.workflows.signal(
        id,
        "approve",
        { by: "ann" },
        { dedupeKey: "1" },
      ),
    ).toEqual({ delivered: true, deduplicated: false, woke: false });
    expect(
      await s.workflows.signal(
        id,
        "approve",
        { by: "ann" },
        { dedupeKey: "1" },
      ),
    ).toMatchObject({ delivered: true, deduplicated: true });

    s.work();
    await waitFor(async () => {
      const run = await s.workflows.get(id);
      return run?.steps.some((st) => st.key === "second") &&
        run.status === "waiting"
        ? run
        : null;
    });
    const sent = await s.workflows.signal(id, "approve", { by: "bob" });
    expect(sent).toMatchObject({ delivered: true, woke: true });

    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.output).toEqual({
      first: "ann",
      second: "bob",
      third: { received: false, timedOut: true },
    });
    expect(await s.workflows.signal(id, "approve", {})).toMatchObject({
      delivered: false,
    });
    await expect(
      s.workflows.signal(crypto.randomUUID(), "approve", {}),
    ).rejects.toBeInstanceOf(WorkflowNotFoundError);
  });

  it("never loses a signal that races the suspend", async () => {
    const wf = defineWorkflow("race", {
      handler: async (_run, ctx) => {
        await ctx.step("before", () => null);
        return ctx.waitForSignal<number>("go", "go");
      },
    });
    const s = makeSkiplane({ workflows: [wf] });
    s.work({ concurrency: 10 });
    const ids = await Promise.all(
      Array.from({ length: 40 }, async (_, i) => {
        const { id } = await s.workflows.start(wf, undefined);
        await wait(i % 7);
        await s.workflows.signal(id, "go", i);
        return id;
      }),
    );
    const runs = await Promise.all(
      ids.map((id) => s.workflows.waitForResult(id, { timeoutMs: 10_000 })),
    );
    expect(runs.map((r) => r.output)).toEqual(ids.map((_, i) => i));
  });

  it("starts and signals inside the caller's transaction", async () => {
    const wf = defineWorkflow("tx", {
      handler: async (_run, ctx) => ctx.waitForSignal("s", "s"),
    });
    const s = makeSkiplane({ workflows: [wf] });
    await s.runMigrations();
    const client = await testPool.connect();
    let id: string;
    try {
      await client.query("BEGIN");
      ({ id } = await s.workflows.start(wf, undefined, { client }));
      await client.query("ROLLBACK");
      expect(await s.workflows.get(id)).toBeNull();

      ({ id } = await s.workflows.start(wf, undefined));
      await client.query("BEGIN");
      await s.workflows.signal(id, "s", "rolled back", { client });
      await client.query("ROLLBACK");
      await client.query("BEGIN");
      await s.workflows.signal(id, "s", "kept", { client });
      await client.query("COMMIT");
    } finally {
      client.release();
    }
    s.work();
    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.output).toBe("kept");
  });

  it("dedupes starts by key while active and by caller id forever", async () => {
    const wf = defineWorkflow("dedupe", {
      handler: async (_run, ctx) => ctx.waitForSignal("s", "s"),
    });
    const s = makeSkiplane({ workflows: [wf] });
    const a = await s.workflows.start(wf, undefined, { dedupeKey: "k" });
    const b = await s.workflows.start(wf, undefined, { dedupeKey: "k" });
    expect(b).toEqual({ id: a.id, deduplicated: true });

    const id = crypto.randomUUID();
    expect(await s.workflows.start(wf, undefined, { id })).toEqual({
      id,
      deduplicated: false,
    });
    await s.workflows.cancel(id);
    expect(await s.workflows.start(wf, undefined, { id })).toEqual({
      id,
      deduplicated: true,
    });
  });

  it("resumes after a crash without re-running finished steps", async () => {
    const table = tableName();
    const calls: string[] = [];
    let hang = true;
    const wf = defineWorkflow("crashy", {
      handler: async (_run, ctx) => {
        await ctx.step("one", () => {
          calls.push("one");
        });
        await ctx.step("two", async () => {
          calls.push("two");
          if (hang) {
            hang = false;
            await new Promise(() => {}); // the process "dies" here
          }
        });
        return "done";
      },
    });
    const crashed = makeSkiplane({
      workflows: [wf],
      tableName: table,
      leaseMs: 150,
    });
    const { id } = await crashed.workflows.start(wf, undefined);
    const w = crashed.work();
    await waitFor(() => calls.includes("two"));
    await w.stop({ timeoutMs: 0 });

    const healthy = makeSkiplane({
      workflows: [wf],
      tableName: table,
      leaseMs: 150,
    });
    const stalled: boolean[] = [];
    healthy.on("workflowStalled", ({ willRetry }) => stalled.push(willRetry));
    healthy.work();
    const run = await healthy.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.output).toBe("done");
    expect(calls).toEqual(["one", "two", "two"]);
    expect(stalled).toEqual([true]);
  });

  it("fans out child workflows and propagates child failure", async () => {
    const child = defineWorkflow("child", {
      schema: shape<{ n: number }>(),
      handler: async ({ input }, ctx) => {
        await ctx.sleep("wait", { delayMs: 10 * input.n });
        if (input.n === 99) throw new Error("child broke");
        return input.n * 10;
      },
    });
    const parent = defineWorkflow("parent", {
      handler: async (_run, ctx) => {
        const values = await ctx.all([
          ctx.invokeWorkflow("c1", child, { n: 1 }),
          ctx.invokeWorkflow("c2", child, { n: 2 }),
          ctx.invokeWorkflow("c3", child, { n: 3 }),
        ]);
        let error: string | null = null;
        try {
          await ctx.invokeWorkflow("bad", child, { n: 99 }, { maxAttempts: 1 });
        } catch (e) {
          expect(e).toBeInstanceOf(WorkflowStepError);
          error = (e as Error).message;
        }
        return { values, error };
      },
    });
    const table = tableName();
    const s = makeSkiplane({ workflows: [parent, child], tableName: table });
    const { id } = await s.workflows.start(parent, undefined);
    s.work({ concurrency: 4 });
    const run = await s.workflows.waitForResult(id, { timeoutMs: 10_000 });
    expect(run.status).toBe("completed");
    expect(run.output).toEqual({
      values: [10, 20, 30],
      error: expect.stringContaining("child broke"),
    });
    const children = await testPool.query(
      `SELECT parent_id, parent_step_key, status FROM "${table}_workflows" WHERE parent_id = $1 ORDER BY parent_step_key`,
      [id],
    );
    expect(children.rows.map((r) => [r.parent_step_key, r.status])).toEqual([
      ["bad", "failed"],
      ["c1", "completed"],
      ["c2", "completed"],
      ["c3", "completed"],
    ]);
  });

  it("cancels queued, waiting and running workflows, cascading to children", async () => {
    const child = defineWorkflow("cchild", {
      handler: async (_run, ctx) => ctx.waitForSignal("never", "never"),
    });
    const parent = defineWorkflow("cparent", {
      handler: async (_run, ctx) => ctx.invokeWorkflow("kid", child, undefined),
    });
    const busy = defineWorkflow("busy", {
      handler: async (_run, ctx) =>
        ctx.step("spin", async ({ signal }) => {
          await new Promise((_, reject) =>
            signal.addEventListener("abort", () => reject(signal.reason)),
          );
        }),
    });
    const s = makeSkiplane({ workflows: [parent, child, busy], leaseMs: 300 });
    const cancelled: string[] = [];
    s.on("workflowCancelled", ({ workflow }) => cancelled.push(workflow.name));

    const queued = await s.workflows.start(parent, undefined, {
      delayMs: 60_000,
    });
    expect(await s.workflows.cancel(queued.id)).toBe(true);
    expect((await s.workflows.get(queued.id))?.status).toBe("cancelled");
    expect(await s.workflows.cancel(queued.id)).toBe(false);

    const tree = await s.workflows.start(parent, undefined);
    const running = await s.workflows.start(busy, undefined);
    s.work({ concurrency: 4 });
    const kidId = await waitFor(async () => {
      const run = await s.workflows.get(tree.id);
      const kid = run?.steps.find((st) => st.key === "kid")?.childId;
      return kid && (await s.workflows.get(kid))?.status === "waiting"
        ? kid
        : null;
    });
    await waitFor(
      async () => (await s.workflows.get(running.id))?.status === "running",
    );

    expect(await s.workflows.cancel(tree.id)).toBe(true);
    expect((await s.workflows.get(tree.id))?.status).toBe("cancelled");
    expect((await s.workflows.get(kidId))?.status).toBe("cancelled");

    expect(await s.workflows.cancel(running.id)).toBe(true);
    const busyRun = await s.workflows.waitForResult(running.id, {
      timeoutMs: 5000,
    });
    expect(busyRun.status).toBe("cancelled");
    expect(cancelled).toContain("busy");
  });

  it("commits ctx.transaction writes exactly once with the checkpoint", async () => {
    const table = tableName();
    const ledger = `${table}_ledger`;
    await testPool.query(`CREATE TABLE "${ledger}" (id text primary key)`);
    let turn = 0;
    const wf = defineWorkflow("ledger", {
      handler: async ({ id }, ctx) => {
        turn += 1;
        await ctx.transaction("write", async (client) => {
          await client.query(`INSERT INTO "${ledger}" VALUES ($1)`, [id]);
          return "written";
        });
        // A later failure re-runs the turn; the write must not repeat.
        if (turn === 1) throw new Error("crash after commit");
        let rolledBack = 0;
        try {
          await ctx.transaction(
            "rolls-back",
            async (client) => {
              await client.query(`INSERT INTO "${ledger}" VALUES ('x')`);
              rolledBack += 1;
              throw new Error("abort tx");
            },
            { maxAttempts: 1 },
          );
        } catch {}
        return rolledBack;
      },
    });
    const s = makeSkiplane({ workflows: [wf], tableName: table });
    const { id } = await s.workflows.start(wf, undefined);
    s.work();
    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.output).toBe(1);
    const { rows } = await testPool.query(`SELECT id FROM "${ledger}"`);
    expect(rows).toEqual([{ id }]);
    await testPool.query(`DROP TABLE "${ledger}"`);
  });

  it("fails after maxAttempts consecutive failed turns", async () => {
    let turns = 0;
    const wf = defineWorkflow("always-throws", {
      maxAttempts: 3,
      handler: () => {
        turns += 1;
        throw new Error("nope");
      },
    });
    const s = makeSkiplane({ workflows: [wf] });
    const retries: boolean[] = [];
    s.on("workflowFailed", ({ willRetry }) => retries.push(willRetry));
    const { id } = await s.workflows.start(wf, undefined);
    s.work();
    const run = await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    expect(run.status).toBe("failed");
    expect(turns).toBe(3);
    expect(retries).toEqual([true, true, false]);
  });

  it("shares a worker with jobs, prunes and reports metrics", async () => {
    const ran: string[] = [];
    const job = defineJob("j", {
      handler: async () => {
        ran.push("job");
      },
    });
    const wf = defineWorkflow("w", { handler: () => "w" });
    const s = makeSkiplane({ jobs: [job], workflows: [wf] });
    expect(() => s.work({ workflows: [] })).toThrow(/at least one/);
    await s.enqueue(job, undefined);
    const { id } = await s.workflows.start(wf, undefined);
    s.work();
    await s.workflows.waitForResult(id, { timeoutMs: 5000 });
    await waitFor(() => ran.length === 1);

    const metrics = await s.workflows.metrics();
    expect(metrics.statusCounts.completed).toBe(1);
    expect(await s.workflows.prune({ olderThanMs: 0 })).toBe(1);
    expect(await s.workflows.get(id)).toBeNull();
  });

  it("leaves jobs-only apps at schema version 3", async () => {
    const job = defineJob("plain", { handler: async () => {} });
    const s = makeSkiplane({ jobs: [job], autoMigrate: false });
    expect((await s.migrationStatus()).requiredVersion).toBe(3);
    const wf = defineWorkflow("needs5", { handler: () => null });
    const w = makeSkiplane({ workflows: [wf], autoMigrate: false });
    expect((await w.migrationStatus()).requiredVersion).toBe(5);
  });

  it("rejects mixing up jobs and workflows", () => {
    const job = defineJob("x", { handler: async () => {} });
    const wf = defineWorkflow("x", { handler: () => null });
    // biome-ignore lint/suspicious/noExplicitAny: deliberately wrong at runtime
    expect(() => makeSkiplane({ jobs: [wf as any] })).toThrow(/is a workflow/);
    // biome-ignore lint/suspicious/noExplicitAny: deliberately wrong at runtime
    expect(() => makeSkiplane({ workflows: [job as any] })).toThrow(
      /not a workflow/,
    );
  });
});
