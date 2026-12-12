import { Schema } from "effect";
import { Pool } from "pg";
import { describe, expect, expectTypeOf, it, vi } from "vitest";

import {
  DuplicateJobError,
  defineJob,
  exponentialBackoff,
  fail,
  type InputOf,
  type Job,
  JobFailedError,
  JobTimeoutError,
  LeaseLostError,
  PayloadValidationError,
  retry,
  Skiplane,
  StalledJobError,
  type StandardSchemaV1,
} from "../src/index.js";
import { Notifier } from "../src/internal/notifier.js";
import { makeSkiplane, row, tableName, wait, waitFor } from "./helpers.js";
import { testConnectionString, testPool } from "./setup.js";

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

const noop = defineJob("noop", { handler: async () => {} });

describe("types", () => {
  it("types jobFailed's payload as decoded only when payloadDecoded is true", () => {
    const email = defineJob("email", {
      schema: Email,
      handler: async () => {},
    });
    const s = makeSkiplane({ jobs: [email] });
    s.on("jobFailed", (event) => {
      if (event.payloadDecoded) {
        expectTypeOf(event.job.payload).toEqualTypeOf<{ to: string }>();
      } else {
        expectTypeOf(event.job.payload).toEqualTypeOf<unknown>();
        expectTypeOf(event.job.kind).toEqualTypeOf<"email">();
      }
    });
    s.on("jobStalled", ({ job }) => {
      expectTypeOf(job.payload).toEqualTypeOf<unknown>();
      expectTypeOf(job.kind).toEqualTypeOf<"email">();
    });
  });

  it("infers payloads from schemas and handler annotations", () => {
    const email = defineJob("email", {
      schema: Email,
      handler: async (job) => {
        expectTypeOf(job.payload).toEqualTypeOf<{ to: string }>();
        expectTypeOf(job.kind).toEqualTypeOf<"email">();
      },
    });
    const report = defineJob("report", {
      handler: async (_job: Job<{ accountId: string }>) => {},
    });
    const s = new Skiplane({ pool: testPool, jobs: [email, report] });

    expectTypeOf(s.enqueue).toBeCallableWith(email, { to: "a@b.c" });
    expectTypeOf(s.enqueue).toBeCallableWith("report", { accountId: "x" });
    // @ts-expect-error wrong payload for kind
    void s.enqueue("report", { to: "a@b.c" }).catch(() => {});
    // @ts-expect-error unknown kind
    void s.enqueue("nope", {}).catch(() => {});
    // @ts-expect-error definition not registered
    void s.enqueue(noop, undefined).catch(() => {});
    // @ts-expect-error unknown kind for a worker
    expect(() => s.work({ kinds: ["nope"] })).toThrow(/Unknown job kind/);

    s.on("jobCompleted", ({ job }) => {
      if (job.kind === "report")
        expectTypeOf(job.payload).toEqualTypeOf<{ accountId: string }>();
    });
  });

  it("uses the schema output type for handlers and the input type for enqueue", () => {
    const reminder = defineJob("reminder", {
      schema: Schema.toStandardSchemaV1(
        Schema.Struct({ at: Schema.DateFromString }),
      ),
      handler: async (job) => {
        expectTypeOf(job.payload.at).toEqualTypeOf<Date>();
      },
    });
    expectTypeOf<InputOf<typeof reminder>>().toEqualTypeOf<{
      readonly at: string;
    }>();
    const s = new Skiplane({ pool: testPool, jobs: [reminder] });
    expectTypeOf(s.enqueue).toBeCallableWith(reminder, { at: "2026-01-01" });
    // @ts-expect-error the handler type (Date) is not the input type (string)
    void s.enqueue(reminder, { at: new Date() }).catch(() => {});
  });
});

describe("enqueue + work", () => {
  it("routes each kind to its handler", async () => {
    const seen: string[] = [];
    const a = defineJob("a", {
      handler: async (job: Job<{ n: number }>) =>
        void seen.push(`a${job.payload.n}`),
    });
    const b = defineJob("b", {
      handler: async (job: Job<{ n: number }>) =>
        void seen.push(`b${job.payload.n}`),
    });
    const s = makeSkiplane({ jobs: [a, b] });
    s.work({ concurrency: 2 });
    await s.enqueue(a, { n: 1 });
    await s.enqueue("b", { n: 2 });
    await waitFor(() => seen.length === 2);
    expect(seen.sort()).toEqual(["a1", "b2"]);
  });

  it("only claims the kinds a worker was given", async () => {
    const ran: string[] = [];
    const a = defineJob("a", { handler: async () => void ran.push("a") });
    const b = defineJob("b", { handler: async () => void ran.push("b") });
    const table = tableName();
    const s = makeSkiplane({ jobs: [a, b], tableName: table });
    s.work({ kinds: ["a"] });
    const { id } = await s.enqueue(b, undefined);
    await s.enqueue(a, undefined);
    await waitFor(() => ran.length === 1);
    await wait(100);
    expect(ran).toEqual(["a"]);
    expect((await row(table, id)).status).toBe("queued");
  });

  it("runs higher priority first, then FIFO", async () => {
    const order: string[] = [];
    const job = defineJob("p", {
      handler: async (j: Job<string>) => void order.push(j.payload),
    });
    const s = makeSkiplane({ jobs: [job] });
    await s.enqueue(job, "low-1");
    await s.enqueue(job, "low-2");
    await s.enqueue(job, "high", { priority: 10 });
    await s.enqueue(job, "neg", { priority: -1 });
    s.work({ concurrency: 1 });
    await waitFor(() => order.length === 4);
    expect(order).toEqual(["high", "low-1", "low-2", "neg"]);
  });

  it("uses a definition's default priority", async () => {
    const order: string[] = [];
    const slow = defineJob("slow", {
      handler: async () => void order.push("slow"),
    });
    const urgent = defineJob("urgent", {
      priority: 5,
      handler: async () => void order.push("urgent"),
    });
    const s = makeSkiplane({ jobs: [slow, urgent] });
    await s.enqueue(slow, undefined);
    await s.enqueue(urgent, undefined);
    s.work();
    await waitFor(() => order.length === 2);
    expect(order).toEqual(["urgent", "slow"]);
  });

  it("claims across kinds in global priority order, up to the limit", async () => {
    const a = defineJob("a", { handler: async () => {} });
    const b = defineJob("b", { handler: async () => {} });
    const s = makeSkiplane({ jobs: [a, b] });
    await s.enqueue(a, undefined, { priority: 1 });
    await s.enqueue(b, undefined, { priority: 3 });
    await s.enqueue(a, undefined, { priority: 2 });
    await s.enqueue(b, undefined, { priority: 0 });
    const store = (
      s as unknown as {
        store: {
          claim: (
            k: string[],
            n: number,
            l: number,
          ) => Promise<{ kind: string; priority: number }[]>;
        };
      }
    ).store;
    const claimed = await store.claim(["a", "b"], 3, 30_000);
    expect(claimed.map((r) => [r.kind, r.priority])).toEqual([
      ["b", 3],
      ["a", 2],
      ["a", 1],
    ]);
    const metrics = await s.metrics();
    expect(metrics.statusCounts).toMatchObject({ queued: 1, processing: 3 });
  });

  it("batches claims across concurrency slots", async () => {
    let active = 0;
    let peak = 0;
    const job = defineJob("c", {
      handler: async () => {
        peak = Math.max(peak, ++active);
        await wait(50);
        active--;
      },
    });
    const s = makeSkiplane({ jobs: [job] });
    await s.enqueueMany(
      job,
      Array.from({ length: 8 }, () => undefined),
    );
    const claim = vi.spyOn(
      (s as unknown as { store: { claim: (...a: unknown[]) => unknown } })
        .store,
      "claim",
    );
    const worker = s.work({ concurrency: 4 });
    await waitFor(async () => (await s.metrics()).statusCounts.completed === 8);
    expect(peak).toBe(4);
    expect(claim.mock.calls[0]?.[1]).toBe(4); // LIMIT = free slots
    expect(worker.activeJobs).toBe(0);
  });

  it("enqueueMany inserts in one statement and validates every payload", async () => {
    const job = defineJob("m", { schema: Email, handler: async () => {} });
    const s = makeSkiplane({ jobs: [job] });
    const ids = await s.enqueueMany(job, [{ to: "a@x" }, { to: "b@x" }]);
    expect(ids).toHaveLength(2);
    expect((await s.metrics()).statusCounts.queued).toBe(2);
    await expect(
      s.enqueueMany(job, [{ to: "c@x" }, { to: "bad" }]),
    ).rejects.toBeInstanceOf(PayloadValidationError);
    expect((await s.metrics()).statusCounts.queued).toBe(2);
    expect(await s.enqueueMany(job, [])).toEqual([]);
  });

  it("delays by delayMs and runAt", async () => {
    const s = makeSkiplane({ jobs: [noop] });
    const a = await s.enqueue(noop, undefined, { delayMs: 60_000 });
    const b = await s.enqueue(noop, undefined, {
      runAt: new Date(Date.now() + 60_000),
    });
    const now = await s.enqueue(noop, undefined);
    s.work();
    await waitFor(async () => (await s.getJob(now.id))?.status === "completed");
    expect((await s.getJob(a.id))?.status).toBe("queued");
    expect((await s.getJob(b.id))?.status).toBe("queued");
    await expect(
      s.enqueue(noop, undefined, { runAt: new Date(), delayMs: 1 }),
    ).rejects.toThrow(/either runAt or delayMs/);
  });

  it("rejects unregistered definitions at runtime", async () => {
    const s = makeSkiplane({ jobs: [noop] });
    const impostor = defineJob("noop", { handler: async () => {} });
    await expect(s.enqueue(impostor as typeof noop, undefined)).rejects.toThrow(
      /not registered/,
    );
    expect(() => makeSkiplane({ jobs: [noop, noop] })).toThrow(
      /Duplicate job name/,
    );
  });
});

describe("dedupe", () => {
  it("returns the active job instead of inserting", async () => {
    const s = makeSkiplane({ jobs: [noop] });
    const first = await s.enqueue(noop, undefined, { dedupeKey: "user:1" });
    const second = await s.enqueue(noop, undefined, { dedupeKey: "user:1" });
    const other = await s.enqueue(noop, undefined, { dedupeKey: "user:2" });
    expect(first.deduplicated).toBe(false);
    expect(second).toEqual({ id: first.id, deduplicated: true });
    expect(other.id).not.toBe(first.id);
  });

  it("allows the same key again once the job finished", async () => {
    const s = makeSkiplane({ jobs: [noop] });
    const first = await s.enqueue(noop, undefined, { dedupeKey: "k" });
    s.work();
    await waitFor(
      async () => (await s.getJob(first.id))?.status === "completed",
    );
    const again = await s.enqueue(noop, undefined, { dedupeKey: "k" });
    expect(again.deduplicated).toBe(false);
    expect(again.id).not.toBe(first.id);
  });

  it("gives up if the conflicting job keeps disappearing", async () => {
    const s = makeSkiplane({ jobs: [noop] });
    await s.runMigrations();
    const store = (
      s as unknown as {
        store: { insertKind: unknown; findActiveByDedupeKey: unknown };
      }
    ).store;
    store.insertKind = async () => [];
    store.findActiveByDedupeKey = async () => null;
    await expect(
      s.enqueue(noop, undefined, { dedupeKey: "k" }),
    ).rejects.toBeInstanceOf(DuplicateJobError);
    await expect(s.enqueue(noop, undefined)).rejects.toBeInstanceOf(
      DuplicateJobError,
    );
  });
});

describe("handler results", () => {
  it("rejects non-finite retry delays before they reach a settlement batch", () => {
    expect(() => retry({ delayMs: NaN })).toThrow(RangeError);
    expect(() => retry({ delayMs: Infinity })).toThrow(RangeError);
  });

  it("retry() reschedules without consuming an attempt", async () => {
    let calls = 0;
    const job = defineJob("r", {
      maxAttempts: 1,
      handler: async () =>
        ++calls < 3 ? retry({ delayMs: 5, reason: "429" }) : undefined,
    });
    const s = makeSkiplane({ jobs: [job] });
    const retried: (string | null)[] = [];
    s.on("jobRetried", ({ reason }) => retried.push(reason));
    const { id } = await s.enqueue(job, undefined);
    s.work();
    const done = await waitFor(async () => {
      const j = await s.getJob(id);
      return j?.status === "completed" && j;
    });
    expect(calls).toBe(3);
    expect(done.attempts).toBe(1);
    expect(retried).toEqual(["429", "429"]);
  });

  it("retry({ countAttempt: true }) fails once attempts are exhausted", async () => {
    const job = defineJob("r2", {
      maxAttempts: 2,
      handler: async () => retry({ countAttempt: true }),
    });
    const s = makeSkiplane({ jobs: [job] });
    const { id } = await s.enqueue(job, undefined);
    s.work();
    const j = await waitFor(async () => {
      const x = await s.getJob(id);
      return x?.status === "failed" && x;
    });
    expect(j.attempts).toBe(2);
    expect(j.lastError).toMatch(
      /JobFailedError: Retried after the last attempt/,
    );
  });

  it("fail() fails permanently with remaining attempts", async () => {
    let calls = 0;
    const job = defineJob("f", {
      maxAttempts: 5,
      handler: async () => {
        calls += 1;
        return fail("bad account");
      },
    });
    const s = makeSkiplane({ jobs: [job] });
    const failures: unknown[] = [];
    s.on("jobFailed", ({ error, willRetry }) =>
      failures.push([error, willRetry]),
    );
    const { id } = await s.enqueue(job, undefined);
    s.work();
    await waitFor(async () => (await s.getJob(id))?.status === "failed");
    expect(calls).toBe(1);
    const [[error, willRetry]] = failures as [[unknown, boolean]];
    expect(error).toBeInstanceOf(JobFailedError);
    expect(willRetry).toBe(false);
  });

  it("thrown errors back off and fail after maxAttempts", async () => {
    const backoff = vi.fn(() => 5);
    const job = defineJob("t", {
      maxAttempts: 3,
      backoff,
      handler: async () => {
        throw new Error("boom");
      },
    });
    const s = makeSkiplane({ jobs: [job] });
    const events: boolean[] = [];
    s.on("jobFailed", ({ willRetry }) => events.push(willRetry));
    const { id } = await s.enqueue(job, undefined);
    s.work();
    const j = await waitFor(async () => {
      const x = await s.getJob(id);
      return x?.status === "failed" && x;
    });
    expect(j.attempts).toBe(3);
    expect(j.lastError).toMatch(/boom/);
    expect(events).toEqual([true, true, false]);
    expect(backoff.mock.calls).toEqual([[1], [2]]);
  });

  it("a plain object with type 'retry' is not a result", async () => {
    const job = defineJob("x", {
      handler: async () => ({ type: "retry" }) as never,
    });
    const s = makeSkiplane({ jobs: [job] });
    const { id } = await s.enqueue(job, undefined);
    s.work();
    await waitFor(async () => (await s.getJob(id))?.status === "completed");
  });
});

describe("timeouts and shutdown", () => {
  it("aborts the signal with JobTimeoutError and records it", async () => {
    const job = defineJob("slow", {
      timeoutMs: 30,
      maxAttempts: 1,
      handler: async (_j, { signal }) => {
        await new Promise((_, reject) =>
          signal.addEventListener("abort", () => reject(new Error("aborted"))),
        );
      },
    });
    const s = makeSkiplane({ jobs: [job] });
    const errors: unknown[] = [];
    s.on("jobFailed", ({ error }) => errors.push(error));
    const { id } = await s.enqueue(job, undefined);
    s.work();
    const j = await waitFor(async () => {
      const x = await s.getJob(id);
      return x?.status === "failed" && x;
    });
    expect(errors[0]).toBeInstanceOf(JobTimeoutError);
    expect(j.lastError).toMatch(/timed out after 30ms/);
  });

  it("stop() aborts handlers and re-queues them without consuming an attempt", async () => {
    let started = false;
    const job = defineJob("long", {
      maxAttempts: 1,
      handler: async (_j, { signal }) => {
        started = true;
        await new Promise((_, reject) =>
          signal.addEventListener("abort", () => reject(signal.reason)),
        );
      },
    });
    const s = makeSkiplane({ jobs: [job] });
    const { id } = await s.enqueue(job, undefined);
    const worker = s.work();
    await waitFor(() => started);
    await worker.stop();
    const j = await s.getJob(id);
    expect(j?.status).toBe("queued");
    expect(j?.attempts).toBe(0);
    expect(j?.lastError).toBe("Interrupted by worker shutdown");
  });

  it("handlers that ignore the signal finish normally on stop()", async () => {
    const job = defineJob("stubborn", {
      handler: async () => void (await wait(80)),
    });
    const s = makeSkiplane({ jobs: [job] });
    const { id } = await s.enqueue(job, undefined);
    const worker = s.work();
    await waitFor(() => worker.activeJobs === 1);
    await worker.stop();
    expect((await s.getJob(id))?.status).toBe("completed");
  });

  it("supports AbortSignal and await using", async () => {
    const s = makeSkiplane({ jobs: [noop] });
    const ac = new AbortController();
    const worker = s.work({ signal: ac.signal });
    ac.abort();
    await worker.stop();
    {
      await using w = s.work();
      expect(w.activeJobs).toBe(0);
    }
    const pre = new AbortController();
    pre.abort();
    await s.work({ signal: pre.signal }).stop();
  });
});

describe("leases", () => {
  async function abandon(s: Skiplane<readonly [typeof noop]>, leaseMs: number) {
    const store = (
      s as unknown as {
        store: {
          claim: (k: string[], n: number, l: number) => Promise<unknown[]>;
        };
      }
    ).store;
    return store.claim(["noop"], 1, leaseMs);
  }

  it("re-queues jobs whose worker died (reaper)", async () => {
    const s = makeSkiplane({ jobs: [noop], leaseMs: 100 });
    const stalled: boolean[] = [];
    s.on("jobStalled", ({ willRetry }) => stalled.push(willRetry));
    const { id } = await s.enqueue(noop, undefined);
    await abandon(s, 100);
    s.work();
    const j = await waitFor(async () => {
      const x = await s.getJob(id);
      return x?.status === "completed" && x;
    });
    expect(j.attempts).toBe(2);
    expect(stalled).toEqual([true]);
  });

  it("fails stalled jobs that are out of attempts", async () => {
    const s = makeSkiplane({ jobs: [noop], leaseMs: 100 });
    const failed: unknown[] = [];
    s.on("jobFailed", ({ error }) => failed.push(error));
    const { id } = await s.enqueue(noop, undefined, { maxAttempts: 1 });
    await abandon(s, 100);
    s.work();
    const j = await waitFor(async () => {
      const x = await s.getJob(id);
      return x?.status === "failed" && x;
    });
    expect(j.lastError).toMatch(/StalledJobError/);
    expect(failed[0]).toBeInstanceOf(StalledJobError);
  });

  it("heartbeats keep long jobs owned", async () => {
    let runs = 0;
    const job = defineJob("hb", {
      handler: async () => {
        runs += 1;
        // Several leases long, so only heartbeats keep the job owned.
        await wait(1_200);
      },
    });
    // 120 ms leases expired during event-loop stalls on loaded CI runners
    // (coverage on), letting the other worker re-claim the job.
    const s = makeSkiplane({ jobs: [job], leaseMs: 300 });
    const { id } = await s.enqueue(job, undefined);
    s.work({ concurrency: 2 });
    s.work({ concurrency: 2 });
    await waitFor(async () => (await s.getJob(id))?.status === "completed");
    expect(runs).toBe(1);
  });

  it("fences writes and aborts the handler when the lease is lost", async () => {
    const table = tableName();
    let reason: unknown;
    const job = defineJob("stolen", {
      handler: async (j, { signal }) => {
        await testPool.query(
          `UPDATE "${table}" SET locked_by = gen_random_uuid() WHERE id = $1`,
          [j.id],
        );
        await waitFor(() => signal.aborted);
        reason = signal.reason;
      },
    });
    const s = makeSkiplane({ jobs: [job], tableName: table, leaseMs: 120 });
    const errors: unknown[] = [];
    s.on("error", ({ error }) => errors.push(error));
    const { id } = await s.enqueue(job, undefined);
    s.work();
    await waitFor(() => errors.length > 0);
    expect(reason).toBeInstanceOf(LeaseLostError);
    expect(errors[0]).toBeInstanceOf(LeaseLostError);
    expect((await row(table, id)).status).toBe("processing");
  });
});

describe("leases (heartbeat failure)", () => {
  it("aborts the handler once its lease expires locally because renewals keep failing", async () => {
    let reason: unknown;
    const job = defineJob("partitioned", {
      handler: async (_j, { signal }) => {
        await waitFor(() => signal.aborted, 2000);
        reason = signal.reason;
      },
    });
    const s = makeSkiplane({ jobs: [job], leaseMs: 150 });
    const store = (
      s as unknown as {
        store: { extendLeases: (...a: unknown[]) => Promise<Set<string>> };
      }
    ).store;
    store.extendLeases = () => Promise.reject(new Error("ECONNRESET"));
    await s.enqueue(job, undefined);
    s.work();
    await waitFor(() => reason, 2000);
    expect(reason).toBeInstanceOf(LeaseLostError);
    expect(String((reason as Error).message)).toMatch(
      /heartbeats could not be renewed/,
    );
  });
});

describe("batched outcomes", () => {
  type Store = {
    claim: (
      k: string[],
      n: number,
      l: number,
    ) => Promise<{ id: string; locked_by: string }[]>;
    complete: (
      lease: { id: string; token: string },
      remove: boolean,
    ) => Promise<boolean>;
    fail: (lease: { id: string; token: string }, e: string) => Promise<boolean>;
    reschedule: (
      lease: { id: string; token: string },
      o: { delayMs: number; lastError: string | null; countAttempt: boolean },
    ) => Promise<boolean>;
  };
  const storeOf = (s: unknown) => (s as { store: Store }).store;

  it("writes mixed outcomes from one tick in one statement, fenced per lease", async () => {
    const table = tableName();
    const s = makeSkiplane({ jobs: [noop], tableName: table });
    const ids: string[] = [];
    for (let i = 0; i < 5; i++) {
      ids.push((await s.enqueue(noop, undefined)).id);
    }
    const store = storeOf(s);
    const rows = await store.claim(["noop"], 5, 30_000);
    const lease = (id: string) => {
      const r = rows.find((x) => x.id === id) as {
        id: string;
        locked_by: string;
      };
      return { id, token: r.locked_by };
    };
    const [a, b, c, d, e] = ids as [string, string, string, string, string];
    await testPool.query(
      `UPDATE "${table}" SET locked_by = gen_random_uuid() WHERE id = $1`,
      [e],
    );
    const spy = vi.spyOn(
      (s as unknown as { pool: { query: (...a: unknown[]) => unknown } }).pool,
      "query",
    );
    const results = await Promise.all([
      store.complete(
        { id: a, token: "00000000-0000-0000-0000-000000000000" },
        false,
      ),
      store.complete(lease(a), false),
      store.complete(lease(b), true),
      store.fail(lease(c), "boom"),
      store.reschedule(lease(d), {
        delayMs: 60_000,
        lastError: "later",
        countAttempt: false,
      }),
      store.complete({ id: e, token: lease(e).token }, false),
    ]);
    expect(spy).toHaveBeenCalledTimes(1);
    spy.mockRestore();
    expect(results).toEqual([false, true, true, true, true, false]);

    const ra = await row(table, a);
    expect(ra.status).toBe("completed");
    expect(ra.finished_at).not.toBeNull();
    expect(ra.locked_by).toBeNull();
    const rb = await testPool.query(`SELECT 1 FROM "${table}" WHERE id = $1`, [
      b,
    ]);
    expect(rb.rowCount).toBe(0);
    const rc = await row(table, c);
    expect([rc.status, rc.last_error]).toEqual(["failed", "boom"]);
    const rd = await row(table, d);
    expect([rd.status, rd.attempts, rd.last_error]).toEqual([
      "queued",
      0,
      "later",
    ]);
    expect(new Date(rd.available_at).getTime()).toBeGreaterThan(
      Date.now() + 30_000,
    );
    expect((await row(table, e)).status).toBe("processing");
  });

  it("keeps every outcome correct when many jobs finish at once", async () => {
    const table = tableName();
    const job = defineJob("mixed", {
      maxAttempts: 1,
      handler: async (j: Job<{ mode: string }>) => {
        await wait(5);
        if (j.payload.mode === "fail") return fail("nope");
        if (j.payload.mode === "throw") throw new Error("thrown");
        if (j.payload.mode === "retry") return retry({ delayMs: 60_000 });
      },
    });
    const s = makeSkiplane({ jobs: [job], tableName: table });
    const modes = ["ok", "fail", "throw", "retry"];
    await s.enqueueMany(
      job,
      Array.from({ length: 200 }, (_, i) => ({ mode: modes[i % 4] as string })),
    );
    s.work({ concurrency: 50 });
    await waitFor(async () => {
      const m = await s.metrics();
      return m.statusCounts.processing === 0 && m.statusCounts.queued === 50;
    }, 10_000);
    const m = await s.metrics();
    expect(m.statusCounts).toMatchObject({
      completed: 50,
      failed: 100,
      queued: 50,
    });
  });
});

describe("LISTEN/NOTIFY", () => {
  it("wakes idle workers immediately", async () => {
    const done: number[] = [];
    const job = defineJob("fast", {
      handler: async () => void done.push(Date.now()),
    });
    const s = makeSkiplane({ jobs: [job], pollIntervalMs: 60_000 });
    await s.runMigrations();
    s.work();
    await (
      s as unknown as { notifier: { ready(): Promise<void> } }
    ).notifier.ready();
    await wait(50); // let the worker go idle
    const t0 = Date.now();
    await s.enqueue(job, undefined);
    await waitFor(() => done.length, 2000);
    expect((done[0] ?? Number.POSITIVE_INFINITY) - t0).toBeLessThan(500);
  });

  it("delivers the notification only when the enqueuing transaction commits", async () => {
    const done: string[] = [];
    const job = defineJob("tx", {
      handler: async (j: Job<number>) => void done.push(String(j.payload)),
    });
    const s = makeSkiplane({ jobs: [job], pollIntervalMs: 60_000 });
    await s.runMigrations();
    s.work();
    await (
      s as unknown as { notifier: { ready(): Promise<void> } }
    ).notifier.ready();
    await wait(50);

    const client = await testPool.connect();
    try {
      await client.query("BEGIN");
      const rolledBack = await s.enqueue(job, 1, { client });
      await client.query("ROLLBACK");
      await client.query("BEGIN");
      await s.enqueue(job, 2, { client });
      await wait(100);
      expect(done).toEqual([]);
      await client.query("COMMIT");
      await waitFor(() => done.length, 2000);
      expect(done).toEqual(["2"]);
      expect(await s.getJob(rolledBack.id)).toBeNull();
    } finally {
      client.release();
    }
  });

  it("reconnects after the LISTEN connection is killed", async () => {
    const done: number[] = [];
    const job = defineJob("rc", {
      handler: async () => void done.push(Date.now()),
    });
    const s = makeSkiplane({ jobs: [job], pollIntervalMs: 60_000 });
    const notifier = (
      s as unknown as {
        notifier: { ready(): Promise<void>; reconnectDelayMs: number };
      }
    ).notifier;
    notifier.reconnectDelayMs = 50;
    const errors: unknown[] = [];
    s.on("error", ({ error }) => errors.push(error));
    await s.runMigrations();
    s.work();
    await notifier.ready();
    await wait(50);

    const { channel } = (s as unknown as { store: { channel: string } }).store;
    const killed = await testPool.query(
      "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query = $1",
      [`LISTEN "${channel}"`],
    );
    expect(killed.rowCount).toBe(1);
    await waitFor(() => errors.length > 0);
    await wait(200); // reconnect
    await notifier.ready();
    const t0 = Date.now();
    await s.enqueue(job, undefined);
    await waitFor(() => done.length, 2000);
    expect((done[0] ?? Number.POSITIVE_INFINITY) - t0).toBeLessThan(500);
  });

  it("falls back to polling without listen", async () => {
    const s = makeSkiplane({ jobs: [noop], listen: false });
    const { id } = await s.enqueue(noop, undefined);
    s.work();
    await waitFor(async () => (await s.getJob(id))?.status === "completed");
  });
});

describe("schema", () => {
  it("validates on enqueue and fails undecodable stored payloads without retrying", async () => {
    let ran = false;
    const job = defineJob("email", {
      schema: Email,
      handler: async () => {
        ran = true;
      },
    });
    const table = tableName();
    const s = makeSkiplane({ jobs: [job], tableName: table });
    await expect(s.enqueue(job, { to: "nope" })).rejects.toThrow(
      "to: invalid email",
    );
    const { id } = await s.enqueue(job, { to: "a@b.c" });
    await testPool.query(
      `UPDATE "${table}" SET payload = '{"to":1}' WHERE id = $1`,
      [id],
    );
    const failed: { payloadDecoded: boolean; payload: unknown }[] = [];
    s.on("jobFailed", (event) => {
      failed.push({
        payloadDecoded: event.payloadDecoded,
        payload: event.job.payload,
      });
    });
    s.work();
    const r = await waitFor(async () => {
      const x = await row(table, id);
      return x.status === "failed" && x;
    });
    expect(ran).toBe(false);
    expect(r.attempts).toBe(1);
    await waitFor(() => failed.length === 1);
    expect(failed).toEqual([{ payloadDecoded: false, payload: { to: 1 } }]);
  });

  it("decodes Effect Schema v4 payloads for handlers and getJob", async () => {
    const got: Date[] = [];
    const reminder = defineJob("reminder", {
      schema: Schema.toStandardSchemaV1(
        Schema.Struct({ at: Schema.DateFromString }),
      ),
      handler: async (job) => void got.push(job.payload.at),
    });
    const s = makeSkiplane({ jobs: [reminder] });
    const { id } = await s.enqueue(reminder, {
      at: "2026-12-24T18:00:00.000Z",
    });
    const stored = await s.getJob(id);
    expect(stored?.kind === "reminder" && stored.payload.at).toBeInstanceOf(
      Date,
    );
    s.work();
    await waitFor(() => got.length);
    expect(got[0]?.toISOString()).toBe("2026-12-24T18:00:00.000Z");
  });
});

describe("admin", () => {
  it("cancel, requeue, prune, metrics", async () => {
    const boom = defineJob("boom", {
      maxAttempts: 1,
      handler: async () => {
        throw new Error("x");
      },
    });
    const s = makeSkiplane({ jobs: [noop, boom] });

    const cancelled = await s.enqueue(noop, undefined, { delayMs: 60_000 });
    expect(await s.cancel(cancelled.id)).toBe(true);
    expect(await s.cancel(cancelled.id)).toBe(false);

    const failed = await s.enqueue(boom, undefined);
    const ok = await s.enqueue(noop, undefined);
    const worker = s.work();
    await waitFor(async () => (await s.getJob(failed.id))?.status === "failed");
    await waitFor(async () => (await s.getJob(ok.id))?.status === "completed");
    await worker.stop();

    let m = await s.metrics();
    expect(m.statusCounts).toEqual({
      queued: 0,
      processing: 0,
      completed: 1,
      failed: 1,
      cancelled: 1,
    });
    expect((await s.metrics("boom")).statusCounts.failed).toBe(1);
    expect(m.stalled).toBe(0);

    expect(await s.requeue(failed.id, { delayMs: 60_000 })).toBe(true);
    expect(await s.requeue(ok.id)).toBe(false);
    const requeued = await s.getJob(failed.id);
    expect([requeued?.status, requeued?.attempts]).toEqual(["queued", 0]);

    expect(await s.prune({ olderThanMs: 60_000 })).toBe(0);
    expect(await s.prune({ olderThanMs: 0, batchSize: 1 })).toBe(2); // completed + cancelled
    m = await s.metrics();
    expect(m.statusCounts).toMatchObject({
      queued: 1,
      completed: 0,
      cancelled: 0,
    });
    expect(m.oldestQueuedAt).toBeInstanceOf(Date);
  });

  it("removeOnComplete deletes the row", async () => {
    const job = defineJob("ephemeral", {
      removeOnComplete: true,
      handler: async () => {},
    });
    const s = makeSkiplane({ jobs: [job] });
    const completed: string[] = [];
    s.on("jobCompleted", ({ job }) => completed.push(job.id));
    const { id } = await s.enqueue(job, undefined);
    s.work();
    await waitFor(() => completed.length);
    expect(await s.getJob(id)).toBeNull();
  });
});

describe("resilience", () => {
  it("keeps polling through DB errors without an error listener", async () => {
    const s = makeSkiplane({ jobs: [noop] });
    await s.runMigrations();
    const store = (
      s as unknown as {
        store: { claim: (...a: unknown[]) => Promise<unknown> };
      }
    ).store;
    const original = store.claim.bind(store);
    let calls = 0;
    store.claim = (...a) =>
      calls++ === 0 ? Promise.reject(new Error("ECONNRESET")) : original(...a);
    s.work();
    const { id } = await s.enqueue(noop, undefined);
    await waitFor(async () => (await s.getJob(id))?.status === "completed");
  });

  it("listener exceptions never change job state", async () => {
    let runs = 0;
    const job = defineJob("l", { handler: async () => void runs++ });
    const s = makeSkiplane({ jobs: [job] });
    const errors: unknown[] = [];
    const throwing = () => {
      throw new Error("listener bug");
    };
    s.on("jobCompleted", throwing).on("error", ({ error }) =>
      errors.push(error),
    );
    s.once("jobStarted", throwing);
    const { id } = await s.enqueue(job, undefined);
    s.work();
    await waitFor(() => errors.length === 2);
    await wait(50);
    s.off("jobCompleted", throwing);
    expect(runs).toBe(1);
    expect((await s.getJob(id))?.status).toBe("completed");
  });

  it("retries persistence failures via the lease (at-least-once)", async () => {
    let runs = 0;
    const job = defineJob("p", { handler: async () => void runs++ });
    const s = makeSkiplane({ jobs: [job], leaseMs: 100 });
    await s.runMigrations();
    const store = (
      s as unknown as {
        store: { complete: (...a: unknown[]) => Promise<boolean> };
      }
    ).store;
    const original = store.complete.bind(store);
    let calls = 0;
    store.complete = (...a) =>
      calls++ === 0 ? Promise.reject(new Error("db down")) : original(...a);
    const { id } = await s.enqueue(job, undefined);
    s.work();
    await waitFor(async () => (await s.getJob(id))?.status === "completed");
    expect(runs).toBe(2);
  });
});

describe("helpers", () => {
  it("exponentialBackoff", () => {
    const fixed = exponentialBackoff({
      baseMs: 100,
      maxMs: 1_000,
      jitter: false,
    });
    expect([1, 2, 3, 4, 5].map(fixed)).toEqual([100, 200, 400, 800, 1000]);
    const jittered = exponentialBackoff();
    for (let i = 0; i < 50; i++) {
      const d = jittered(3);
      expect(d).toBeGreaterThanOrEqual(2000);
      expect(d).toBeLessThanOrEqual(4000);
    }
  });

  it("validates construction", () => {
    expect(() => defineJob("", { handler: async () => {} })).toThrow(
      /non-empty/,
    );
    const env = { ...process.env };
    delete process.env.POSTGRES_URL;
    delete process.env.DATABASE_URL;
    try {
      expect(() => new Skiplane({ jobs: [noop] })).toThrow(/connection string/);
    } finally {
      process.env = env;
    }
    expect(() => makeSkiplane({ jobs: [noop], tableName: "bad-name" })).toThrow(
      /Invalid SQL identifier/,
    );
    expect(() => makeSkiplane({ jobs: [noop] }).work({ kinds: [] })).toThrow(
      /at least one/,
    );
  });

  it("owns and ends a pool built from a connection string, idempotently and with error forwarding", async () => {
    const s = new Skiplane({
      jobs: [noop],
      connectionString: process.env.POSTGRES_URL,
      tableName: tableName(),
    });
    const errors: unknown[] = [];
    s.on("error", ({ error }) => errors.push(error));
    const pool = (
      s as unknown as {
        pool: { ended: boolean; emit: (e: string, err: Error) => void };
      }
    ).pool;
    pool.emit("error", new Error("idle disconnect"));
    expect(errors).toHaveLength(1);
    await s.runMigrations();
    await s.close();
    await s.close();
    expect(pool.ended).toBe(true);
  });

  it("rejects every operation after close(), and never starts a worker", async () => {
    let ran = 0;
    const job = defineJob("after_close", {
      handler: async () => {
        ran += 1;
      },
    });
    const s = makeSkiplane({ jobs: [job] });
    await s.runMigrations();
    await s.close();
    expect(() => s.work()).toThrow("Cannot call work() after close().");
    await expect(s.enqueue(job, undefined)).rejects.toThrow(/after close/);
    await expect(s.enqueueMany(job, [])).rejects.toThrow(/after close/);
    await expect(s.getJob(crypto.randomUUID())).rejects.toThrow(/after close/);
    await expect(s.cancel(crypto.randomUUID())).rejects.toThrow(/after close/);
    await expect(s.retry(crypto.randomUUID())).rejects.toThrow(/after close/);
    await expect(s.prune({ olderThanMs: 0 })).rejects.toThrow(/after close/);
    await expect(s.metrics()).rejects.toThrow(/after close/);
    await expect(s.runMigrations()).rejects.toThrow(/after close/);
    await s.close();
    expect(ran).toBe(0);
  });

  it("rejects non-finite numeric options", () => {
    expect(() => makeSkiplane({ jobs: [noop], leaseMs: Number.NaN })).toThrow(
      RangeError,
    );
    expect(() =>
      makeSkiplane({ jobs: [noop], pollIntervalMs: Number.POSITIVE_INFINITY }),
    ).toThrow(RangeError);
    expect(() =>
      makeSkiplane({ jobs: [noop], defaultMaxAttempts: Number.NaN }),
    ).toThrow(RangeError);
  });
});

describe("regression edge cases", () => {
  it("runs delayed jobs once delayMs elapses", async () => {
    let ranAt = 0;
    const job = defineJob("delayed", {
      handler: async () => {
        ranAt = Date.now();
      },
    });
    const s = makeSkiplane({ jobs: [job], pollIntervalMs: 15 });
    const t0 = Date.now();
    await s.enqueue(job, undefined, { delayMs: 60 });
    s.work();
    await waitFor(() => ranAt > 0);
    expect(ranAt - t0).toBeGreaterThanOrEqual(45);
  });

  it("processes jobs exactly once across competing workers (SKIP LOCKED)", async () => {
    const counts = new Map<number, number>();
    const job = defineJob("race", {
      handler: async (j: Job<number>) => {
        counts.set(j.payload, (counts.get(j.payload) ?? 0) + 1);
        await wait(5);
      },
    });
    const table = tableName();
    const s1 = makeSkiplane({ jobs: [job], tableName: table });
    const s2 = makeSkiplane({ jobs: [job], tableName: table });
    await s1.runMigrations();
    const payloads = Array.from({ length: 30 }, (_, i) => i);
    await s1.enqueueMany(job, payloads);
    s1.work({ concurrency: 4 });
    s2.work({ concurrency: 4 });
    await waitFor(() => counts.size === 30);
    await wait(50);
    for (const i of payloads) {
      expect(counts.get(i)).toBe(1);
    }
  });

  it("retry(id) throws DuplicateJobError on dedupeKey conflict and clears lastError on success", async () => {
    const boom = defineJob("boom", {
      maxAttempts: 1,
      handler: async () => {
        throw new Error("boom");
      },
    });
    const s = makeSkiplane({ jobs: [boom] });
    const first = await s.enqueue(boom, undefined, { dedupeKey: "k" });
    const w = s.work();
    await waitFor(async () => (await s.getJob(first.id))?.status === "failed");
    await w.stop();

    const active = await s.enqueue(boom, undefined, {
      dedupeKey: "k",
      delayMs: 60_000,
    });
    await expect(s.retry(first.id)).rejects.toBeInstanceOf(DuplicateJobError);
    await expect(
      s.retry(first.id, { runAt: new Date(), delayMs: 1 }),
    ).rejects.toThrow(/either runAt or delayMs/);

    await s.cancel(active.id);
    expect(await s.retry(first.id, { delayMs: 60_000 })).toBe(true);
    const retried = await s.getJob(first.id);
    expect(retried?.status).toBe("queued");
    expect(retried?.lastError).toBeNull();
    expect(retried?.startedAt).toBeNull();
  });

  it("stop({ timeoutMs }) stops waiting for a hung handler and lets another worker reclaim it", async () => {
    let attempts = 0;
    const hung = defineJob("hung", {
      handler: async () => {
        attempts += 1;
        if (attempts === 1) {
          await wait(1_000); // ignores signal
        }
      },
    });
    const s = makeSkiplane({ jobs: [hung], leaseMs: 120 });
    const { id } = await s.enqueue(hung, undefined);
    const w1 = s.work();
    await waitFor(() => attempts === 1);
    const t0 = Date.now();
    await w1.stop({ timeoutMs: 40 });
    expect(Date.now() - t0).toBeLessThan(300);

    const w2 = s.work();
    await waitFor(async () => (await s.getJob(id))?.status === "completed");
    await w2.stop();
    expect(attempts).toBe(2);
  });

  it("hands back rows claimed while stop() fired without running handlers, and notifies another worker", async () => {
    let s1Ran = 0;
    let s2Ran = 0;
    const job1 = defineJob("handoff", {
      handler: async () => {
        s1Ran += 1;
      },
    });
    const job2 = defineJob("handoff", {
      handler: async () => {
        s2Ran += 1;
      },
    });
    const table = tableName();
    const s1 = makeSkiplane({
      jobs: [job1],
      tableName: table,
      pollIntervalMs: 60_000,
    });
    const s2 = makeSkiplane({
      jobs: [job2],
      tableName: table,
      pollIntervalMs: 60_000,
    });
    await s1.runMigrations();

    const store = (
      s1 as unknown as {
        store: { claim: (...a: unknown[]) => Promise<unknown[]> };
      }
    ).store;
    const origClaim = store.claim.bind(store);
    let releaseClaim: (() => void) | undefined;
    let claimEntered = false;
    store.claim = async (...args: unknown[]) => {
      const rows = await origClaim(...args);
      if (rows.length > 0 && !claimEntered) {
        claimEntered = true;
        await new Promise<void>((resolve) => {
          releaseClaim = resolve;
        });
      }
      return rows;
    };

    const { id } = await s1.enqueue(job1, undefined);
    const original = await s1.getJob(id);
    const w1 = s1.work();
    await waitFor(() => claimEntered);
    const stopping = w1.stop();

    const w2 = s2.work();
    await (
      s2 as unknown as { notifier: { ready(): Promise<void> } }
    ).notifier.ready();
    await wait(50);

    releaseClaim?.();
    await stopping;

    await waitFor(
      async () => (await s2.getJob(id))?.status === "completed",
      2000,
    );
    expect(s1Ran).toBe(0);
    expect(s2Ran).toBe(1);
    expect(await s2.getJob(id)).toMatchObject({
      attempts: 1,
      availableAt: original?.availableAt,
    });
    await w2.stop();
  });

  it("re-subscribing a worker immediately after stopping keeps LISTEN active", async () => {
    const done: number[] = [];
    const job = defineJob("resub", {
      handler: async () => {
        done.push(Date.now());
      },
    });
    const s = makeSkiplane({ jobs: [job], pollIntervalMs: 60_000 });
    await s.runMigrations();
    const w1 = s.work();
    const stopP = w1.stop();
    const w2 = s.work();
    await stopP;
    await (
      s as unknown as { notifier: { ready(): Promise<void> } }
    ).notifier.ready();
    await wait(50);
    const t0 = Date.now();
    await s.enqueue(job, undefined);
    await waitFor(() => done.length === 1, 2000);
    expect((done[0] ?? Number.POSITIVE_INFINITY) - t0).toBeLessThan(500);
    await w2.stop();
  });

  it("emits decoded payloads when a stalled job exhausts attempts", async () => {
    const reminder = defineJob("stalled_reminder", {
      schema: Schema.toStandardSchemaV1(
        Schema.Struct({ at: Schema.DateFromString }),
      ),
      maxAttempts: 1,
      handler: async () => {},
    });
    const s = makeSkiplane({ jobs: [reminder], leaseMs: 100 });
    await s.runMigrations();
    const failedPayloads: Date[] = [];
    s.on("jobFailed", (event) => {
      if (event.payloadDecoded && event.job.kind === "stalled_reminder") {
        failedPayloads.push(event.job.payload.at);
      }
    });
    const { id } = await s.enqueue(reminder, {
      at: "2026-12-24T18:00:00.000Z",
    });
    const store = (
      s as unknown as {
        store: {
          claim: (k: string[], n: number, l: number) => Promise<unknown[]>;
        };
      }
    ).store;
    await store.claim(["stalled_reminder"], 1, 100);
    s.work();
    await waitFor(async () => (await s.getJob(id))?.status === "failed");
    expect(failedPayloads[0]).toBeInstanceOf(Date);
  });
});

describe("shared tables and connections", () => {
  it("releases a reused LISTEN connection after each subscription", async () => {
    const pool = new Pool({ connectionString: testConnectionString, max: 1 });
    const notifier = new Notifier(pool, ["review_listen"], () => {});
    try {
      for (let i = 0; i < 2; i++) {
        const unsubscribe = notifier.subscribe(
          "review_listen",
          new Set(["noop"]),
          () => {},
        );
        await notifier.ready();
        expect(pool.idleCount).toBe(0);
        unsubscribe();
        await notifier.close();
        expect(pool.idleCount).toBe(1);
      }
    } finally {
      await notifier.close();
      await pool.end();
    }
  });

  it("only returns registered kinds from getJob", async () => {
    const table = tableName();
    const producer = makeSkiplane({ jobs: [noop], tableName: table });
    const reader = makeSkiplane({ jobs: [], tableName: table });
    const { id } = await producer.enqueue(noop, 1);
    expect(await reader.getJob(id)).toBeNull();
  });

  it("skips a retry in progress when pruning", async () => {
    const table = tableName();
    const app = makeSkiplane({ jobs: [noop], tableName: table });
    const { id } = await app.enqueue(noop, null);
    await app.cancel(id);
    const client = await testPool.connect();
    try {
      await client.query("BEGIN");
      await client.query(
        `UPDATE "${table}" SET status='queued', finished_at=NULL WHERE id=$1`,
        [id],
      );
      expect(await app.prune({ olderThanMs: 0 })).toBe(0);
      await client.query("COMMIT");
    } finally {
      await client.query("ROLLBACK");
      client.release();
    }
    expect((await app.getJob(id))?.status).toBe("queued");
  });

  it("uses the last connection for transactional first use, including after rollback", async () => {
    const pool = new Pool({
      connectionString: testConnectionString,
      max: 1,
      connectionTimeoutMillis: 1000,
    });
    const app = makeSkiplane({
      pool,
      jobs: [noop],
      schedules: [{ job: noop, name: "daily", cron: "@daily" }],
    });
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      await app.enqueue(noop, 1, { client });
      await app.triggerSchedule("daily", { client });
      await client.query("ROLLBACK");
      await client.query("BEGIN");
      await app.enqueueMany(noop, [1, 2], { client });
      await app.enqueueBatch([{ job: noop, payload: 3 }], { client });
      expect(await app.triggerSchedule("daily", { client })).toMatchObject({
        deduplicated: false,
      });
      await client.query("COMMIT");
    } finally {
      client.release();
      await pool.end();
    }
  });

  it("aborts expired leases even if the renewal never settles", async () => {
    let signal: AbortSignal | undefined;
    const job = defineJob("blocked", {
      handler: async (_, ctx) => {
        signal = ctx.signal;
        await waitFor(() => ctx.signal.aborted, 1500);
      },
    });
    const app = makeSkiplane({
      jobs: [job],
      leaseMs: 150,
      pollIntervalMs: 5000,
      listen: false,
    });
    const { store } = app as unknown as {
      store: { extendLeases: () => Promise<Set<string>> };
    };
    store.extendLeases = () => new Promise(() => {});
    await app.enqueue(job, null);
    app.work();
    await waitFor(() => signal?.aborted, 1000);
    expect(signal?.reason).toBeInstanceOf(LeaseLostError);
  });

  it("isolates NUL bytes in errors from other jobs in a batch", async () => {
    const bad = defineJob("bad", { handler: () => fail("bad\0error") });
    const app = makeSkiplane({ jobs: [bad, noop] });
    const { id } = await app.enqueue(noop, null);
    const other = await app.enqueue(bad, null);
    app.work({ concurrency: 2 });
    await waitFor(async () => (await app.getJob(id))?.status === "completed");
    expect((await app.getJob(other.id))?.lastError).toContain("bad\\0error");
  });
});
