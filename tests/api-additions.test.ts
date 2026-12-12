import { describe, expect, expectTypeOf, it } from "vitest";

import {
  DuplicateJobError,
  defineJob,
  type EnqueueResult,
  type Job,
  Skiplane,
  type StandardSchemaV1,
} from "../src/index.js";
import { makeSkiplane, row, tableName, wait, waitFor } from "./helpers.js";
import { testPool } from "./setup.js";

const Email: StandardSchemaV1<{ to: string }, { to: string }> = {
  "~standard": {
    version: 1,
    vendor: "test",
    validate: (v) =>
      typeof (v as { to?: unknown })?.to === "string" &&
      (v as { to: string }).to.includes("@")
        ? { value: v as { to: string } }
        : { issues: [{ message: "invalid email", path: ["to"] }] },
  },
};

describe("contracts and .handle()", () => {
  it("types a contract like its definition, and only handled kinds as workable", () => {
    const sendEmail = defineJob("email", { schema: Email, maxAttempts: 3 });
    const report = defineJob<"report", { accountId: string }>("report");
    // @ts-expect-error a contract has no handler
    void sendEmail.handler;

    const sendEmailJob = sendEmail.handle(async (job, { signal }) => {
      expectTypeOf(job.payload).toEqualTypeOf<{ to: string }>();
      expectTypeOf(job.kind).toEqualTypeOf<"email">();
      expectTypeOf(signal).toEqualTypeOf<AbortSignal>();
    });
    expect(sendEmailJob.maxAttempts).toBe(3);
    // @ts-expect-error a definition can't be handled twice
    void sendEmailJob.handle;

    const producer = new Skiplane({
      pool: testPool,
      jobs: [sendEmail, report],
    });
    expectTypeOf(producer.enqueue).toBeCallableWith(sendEmail, { to: "a@b.c" });
    expectTypeOf(producer.enqueue).toBeCallableWith("report", {
      accountId: "x",
    });
    // @ts-expect-error wrong payload
    void producer.enqueue(sendEmail, { nope: 1 }).catch(() => {});
    // @ts-expect-error nothing to run on a producer
    expect(() => producer.work({ kinds: ["email"] })).toThrow(/no handler/);

    const consumer = new Skiplane({
      pool: testPool,
      jobs: [sendEmailJob, report],
    });
    // The contract a producer imports enqueues on the consumer too.
    expectTypeOf(consumer.enqueue).toBeCallableWith(sendEmail, {
      to: "a@b.c",
    });
    expectTypeOf(consumer.work).toBeCallableWith({ kinds: ["email"] });
    // @ts-expect-error report has no handler here
    expect(() => consumer.work({ kinds: ["report"] })).toThrow(/no handler/);
  });

  it("enqueues with a contract and runs with its .handle() result", async () => {
    const sendEmail = defineJob("email", { schema: Email });
    const seen: string[] = [];
    const sendEmailJob = sendEmail.handle(async (job) => {
      seen.push(job.payload.to);
    });
    const table = tableName();
    const producer = makeSkiplane({ tableName: table, jobs: [sendEmail] });
    const consumer = makeSkiplane({ tableName: table, jobs: [sendEmailJob] });

    await producer.enqueue(sendEmail, { to: "a@b.c" });
    await consumer.enqueue(sendEmail, { to: "b@b.c" });
    await consumer.enqueue(sendEmailJob, { to: "c@b.c" });
    await expect(producer.enqueue(sendEmail, { to: "nope" })).rejects.toThrow(
      /invalid email/,
    );

    expect(() => producer.work()).toThrow(/none of the registered jobs/);
    consumer.work();
    await waitFor(() => seen.length === 3);
    expect(seen.sort()).toEqual(["a@b.c", "b@b.c", "c@b.c"]);
  });

  it("rejects a different contract with the same name", async () => {
    const a = defineJob("same", { schema: Email });
    const b = defineJob("same", { schema: Email });
    const s = makeSkiplane({ jobs: [a.handle(async () => {})] });
    await expect(s.enqueue(b, { to: "a@b.c" })).rejects.toThrow(
      /not registered/,
    );
    expect(() => defineJob("x").handle(1 as never)).toThrow(/function/);
  });

  it("defaults work() to the handled kinds only", async () => {
    const handled = defineJob<"handled", null>("handled").handle(
      async () => {},
    );
    const contractOnly = defineJob<"later", null>("later");
    const s = makeSkiplane({ jobs: [handled, contractOnly] });
    const a = await s.enqueue(handled, null);
    const b = await s.enqueue("later", null);
    s.work();
    await waitFor(async () => (await s.getJob(a.id))?.status === "completed");
    await wait(100);
    expect((await s.getJob(b.id))?.status).toBe("queued");
  });
});

describe("requeue", () => {
  it("requeues failed jobs; retry(id) is a deprecated alias", async () => {
    const boom = defineJob("boom", {
      maxAttempts: 1,
      handler: async () => {
        throw new Error("x");
      },
    });
    const s = makeSkiplane({ jobs: [boom] });
    const job = await s.enqueue(boom, undefined);
    const worker = s.work();
    await waitFor(async () => (await s.getJob(job.id))?.status === "failed");
    await worker.stop();

    expect(await s.requeue(job.id, { delayMs: 60_000 })).toBe(true);
    expect(await s.requeue(job.id)).toBe(false);
    await s.cancel(job.id);
    expect(await s.retry(job.id, { delayMs: 60_000 })).toBe(true);
    expect((await s.getJob(job.id))?.status).toBe("queued");
    await expect(
      s.requeue(job.id, { runAt: new Date(), delayMs: 1 }),
    ).rejects.toThrow(/either runAt or delayMs/);
  });
});

describe("enqueueBatch", () => {
  const sendEmail = defineJob("email", {
    schema: Email,
    handler: async () => {},
  });
  const report = defineJob("report", {
    priority: 5,
    handler: async (_job: Job<{ accountId: string }>) => {},
  });

  it("types each item by its kind", () => {
    const s = new Skiplane({ pool: testPool, jobs: [sendEmail, report] });
    expectTypeOf(s.enqueueBatch).returns.resolves.toEqualTypeOf<
      EnqueueResult[]
    >();
    void s
      .enqueueBatch([
        { job: sendEmail, payload: { to: "a@b.c" }, dedupeKey: "a" },
        { job: "report", payload: { accountId: "x" }, priority: 1 },
      ])
      .catch(() => {});
    void s
      // @ts-expect-error payload of the other kind
      .enqueueBatch([{ job: "report", payload: { to: "a@b.c" } }])
      .catch(() => {});
    void s
      // @ts-expect-error unknown kind
      .enqueueBatch([{ job: "nope", payload: {} }])
      .catch(() => {});
  });

  it("inserts mixed kinds with per-item options in one statement", async () => {
    const s = makeSkiplane({ jobs: [sendEmail, report] });
    await s.runMigrations();
    const statements: string[] = [];
    const query = testPool.query.bind(testPool);
    const spy = (testPool as { query: unknown }).query;
    (testPool as { query: unknown }).query = (...args: unknown[]) => {
      if (typeof args[0] === "string" && args[0].includes("INSERT INTO"))
        statements.push(args[0]);
      return (query as (...a: unknown[]) => unknown)(...args);
    };
    let results: EnqueueResult[];
    try {
      results = await s.enqueueBatch([
        { job: sendEmail, payload: { to: "a@b.c" }, priority: 9 },
        { job: "report", payload: { accountId: "x" }, delayMs: 60_000 },
        {
          job: report,
          payload: { accountId: "y" },
          runAt: new Date(Date.now() + 3_600_000),
          maxAttempts: 2,
        },
      ]);
    } finally {
      (testPool as { query: unknown }).query = spy;
    }
    expect(statements).toHaveLength(1);
    expect(results.map((r) => r.deduplicated)).toEqual([false, false, false]);
    const [email, delayed, scheduled] = await Promise.all(
      results.map((r) => s.getJob(r.id)),
    );
    expect([email?.kind, email?.priority]).toEqual(["email", 9]);
    expect([delayed?.kind, delayed?.priority]).toEqual(["report", 5]);
    expect(delayed?.availableAt.getTime()).toBeGreaterThan(Date.now() + 50_000);
    expect(scheduled?.maxAttempts).toBe(2);
    expect(scheduled?.availableAt.getTime()).toBeGreaterThan(
      Date.now() + 3_500_000,
    );
  });

  it("dedupes per item, against active jobs and within the batch", async () => {
    const s = makeSkiplane({ jobs: [sendEmail, report] });
    const existing = await s.enqueue(
      sendEmail,
      { to: "a@b.c" },
      { dedupeKey: "k1" },
    );
    const results = await s.enqueueBatch([
      { job: sendEmail, payload: { to: "a@b.c" }, dedupeKey: "k1" },
      { job: sendEmail, payload: { to: "b@b.c" }, dedupeKey: "k2" },
      { job: sendEmail, payload: { to: "c@b.c" }, dedupeKey: "k2" },
      // Same key, other kind: not a duplicate.
      { job: "report", payload: { accountId: "x" }, dedupeKey: "k1" },
      { job: sendEmail, payload: { to: "d@b.c" } },
    ]);
    expect(results[0]).toEqual({ id: existing.id, deduplicated: true });
    expect(results[1]?.deduplicated).toBe(false);
    expect(results[2]).toEqual({ id: results[1]?.id, deduplicated: true });
    expect(results[3]?.deduplicated).toBe(false);
    expect(results[4]?.deduplicated).toBe(false);
    expect((await s.metrics()).statusCounts.queued).toBe(4);
  });

  it("validates every payload before inserting any", async () => {
    const s = makeSkiplane({ jobs: [sendEmail] });
    await expect(
      s.enqueueBatch([
        { job: sendEmail, payload: { to: "a@b.c" } },
        { job: sendEmail, payload: { to: "nope" } },
      ]),
    ).rejects.toThrow(/invalid email/);
    expect(await s.enqueueBatch([])).toEqual([]);
    expect((await s.metrics()).statusCounts.queued).toBe(0);
  });

  it("joins the caller's transaction", async () => {
    const s = makeSkiplane({ jobs: [sendEmail] });
    await s.runMigrations();
    const client = await testPool.connect();
    try {
      await client.query("BEGIN");
      const [result] = await s.enqueueBatch(
        [{ job: sendEmail, payload: { to: "a@b.c" } }],
        { client },
      );
      await client.query("ROLLBACK");
      expect(await s.getJob(result?.id ?? "")).toBeNull();
    } finally {
      client.release();
    }
  });

  it("gives up if the conflicting job keeps disappearing", async () => {
    const s = makeSkiplane({ jobs: [sendEmail] });
    await s.runMigrations();
    const store = (
      s as unknown as {
        store: { insert: unknown; findActiveByDedupeKeys: unknown };
      }
    ).store;
    store.insert = async () => ({ ids: ["x"], inserted: new Set() });
    store.findActiveByDedupeKeys = async () => new Map();
    await expect(
      s.enqueueBatch([
        { job: sendEmail, payload: { to: "a@b.c" }, dedupeKey: "k" },
      ]),
    ).rejects.toThrow(DuplicateJobError);
  });
});

describe("retention", () => {
  it("prunes each status by its window while a worker runs", async () => {
    const boom = defineJob("boom", {
      maxAttempts: 1,
      handler: async () => {
        throw new Error("x");
      },
    });
    const ok = defineJob("ok", { handler: async () => {} });
    const table = tableName();
    const setup = makeSkiplane({ tableName: table, jobs: [ok, boom] });
    const done = await setup.enqueue(ok, undefined);
    const failed = await setup.enqueue(boom, undefined);
    const cancelled = await setup.enqueue(ok, undefined, { delayMs: 60_000 });
    await setup.cancel(cancelled.id);
    const w = setup.work();
    await waitFor(
      async () => (await setup.getJob(failed.id))?.status === "failed",
    );
    await waitFor(
      async () => (await setup.getJob(done.id))?.status === "completed",
    );
    await w.stop();

    const s = makeSkiplane({
      tableName: table,
      jobs: [ok, boom],
      retention: { completedMs: 0, cancelledMs: 3_600_000, intervalMs: 1_000 },
    });
    // Nothing is pruned without a running worker.
    await wait(50);
    expect(await row(table, done.id)).toBeDefined();

    s.work({ kinds: ["ok"] });
    await waitFor(async () => !(await row(table, done.id)));
    expect((await row(table, failed.id))?.status).toBe("failed"); // no failedMs
    expect((await row(table, cancelled.id))?.status).toBe("cancelled"); // too recent
  });

  it("validates its options", () => {
    expect(() =>
      makeSkiplane({ jobs: [], retention: { completedMs: Number.NaN } }),
    ).toThrow(RangeError);
  });
});
