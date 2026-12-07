import { randomUUID } from "node:crypto";
import { Schema } from "effect";
import { afterEach, describe, expect, it } from "vitest";

import {
  JobQueue,
  type JobQueueOptions,
  type JobQueueSchemaOptions,
  PayloadValidationError,
  StalledJobError,
  type StandardSchemaV1,
} from "../src/index.js";
import { testPool } from "./setup.js";

const tables = new Set<string>();
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function waitFor<T>(fn: () => Promise<T | null | undefined | false> | T | null | undefined | false, timeout = 5000): Promise<T> {
  const start = Date.now();
  for (;;) {
    const v = await fn();
    if (v) return v as T;
    if (Date.now() - start > timeout) throw new Error("waitFor timed out");
    await wait(15);
  }
}

function makeQueue<P = unknown, I = P>(options: JobQueueOptions & JobQueueSchemaOptions<P, I> = {}) {
  const tableName = options.tableName ?? `jobs_${randomUUID().replace(/-/g, "")}`;
  tables.add(tableName);
  tables.add(`${tableName}_migrations`);
  return new JobQueue<P, I>({
    pool: testPool,
    tableName,
    pollIntervalMs: 10,
    retryBackoff: () => 10,
    ...options,
  });
}

afterEach(async () => {
  for (const t of tables) await testPool.query(`DROP TABLE IF EXISTS "${t}"`);
  tables.clear();
});

describe("bug fixes", () => {
  it("can restart after the controller (not the queue) stopped the workers", async () => {
    await using queue = makeQueue();
    const c = queue.start(async () => {});
    await c.stop();
    const c2 = queue.start(async () => {});
    await c2.stop();
  });

  it("can restart after the abort signal stopped the workers", async () => {
    await using queue = makeQueue();
    const ac = new AbortController();
    queue.start(async () => {}, { signal: ac.signal });
    ac.abort();
    await waitFor(async () => {
      try {
        queue.start(async () => {});
        return true;
      } catch {
        return false;
      }
    });
  });

  it("survives transient DB errors when nobody listens to 'error'", async () => {
    await using queue = makeQueue<{ n: number }>();
    await queue.runMigrations();
    const store = (queue as unknown as { store: { claimJob: (...a: unknown[]) => Promise<unknown> } }).store;
    const original = store.claimJob.bind(store);
    let calls = 0;
    store.claimJob = (...a) => (calls++ === 0 ? Promise.reject(new Error("ECONNRESET")) : original(...a));

    queue.start(async () => {});
    const id = await queue.enqueue({ n: 1 });
    await waitFor(async () => (await queue.getJob(id))?.status === "completed");
  });

  it("does not re-run a completed job when a listener throws", async () => {
    await using queue = makeQueue<{ n: number }>();
    let runs = 0;
    const errors: unknown[] = [];
    queue.on("jobCompleted", () => {
      throw new Error("listener bug");
    });
    queue.on("error", ({ error }) => errors.push(error));
    queue.start(async () => {
      runs++;
    });
    const id = await queue.enqueue({ n: 1 });
    await waitFor(() => errors.length > 0);
    await wait(100);
    expect(runs).toBe(1);
    expect((await queue.getJob(id))?.status).toBe("completed");
    expect((errors[0] as Error).message).toBe("listener bug");
  });

  it("autoMigrate:false accepts migrations applied by another instance/process", async () => {
    const deployer = makeQueue();
    const tableName = (deployer as unknown as { config: { tableName: string } }).config.tableName;
    await deployer.runMigrations();

    await using app = makeQueue<{ n: number }>({ tableName, autoMigrate: false });
    const id = await app.enqueue({ n: 1 });
    expect((await app.getJob(id))?.status).toBe("queued");
  });

  it("autoMigrate:false still rejects when only some migrations were applied", async () => {
    const deployer = makeQueue();
    const tableName = (deployer as unknown as { config: { tableName: string } }).config.tableName;
    await deployer.runMigrations();
    await testPool.query(`DELETE FROM "${tableName}_migrations" WHERE id = 2`);

    await using app = makeQueue({ tableName, autoMigrate: false });
    await expect(app.enqueue({})).rejects.toThrow(/Migrations have not been run/);
  });
});

describe("leases / crash recovery", () => {
  async function claimAndAbandon(queue: JobQueue<unknown>, leaseMs: number) {
    const store = (queue as unknown as { store: { claimJob: (q: string, l: number) => Promise<{ id: string; attempts: number }> } }).store;
    const queueName = (queue as unknown as { config: { queueName: string } }).config.queueName;
    return store.claimJob(queueName, leaseMs); // "worker" that then crashes
  }

  it("re-claims a job whose worker crashed once the lease expires", async () => {
    await using queue = makeQueue({ leaseMs: 100 });
    const id = await queue.enqueue({});
    await claimAndAbandon(queue, 100);
    expect((await queue.getJob(id))?.status).toBe("processing");

    queue.start(async () => {});
    const job = await waitFor(async () => {
      const j = await queue.getJob(id);
      return j?.status === "completed" && j;
    });
    expect(job.attempts).toBe(2);
  });

  it("fails a stalled job permanently once it is out of attempts", async () => {
    await using queue = makeQueue({ leaseMs: 100 });
    const failures: { error: unknown; willRetry: boolean }[] = [];
    queue.on("jobFailed", (e) => failures.push(e));
    const id = await queue.enqueue({}, { maxAttempts: 1 });
    await claimAndAbandon(queue, 100);

    let ran = false;
    queue.start(async () => {
      ran = true;
    });
    const job = await waitFor(async () => {
      const j = await queue.getJob(id);
      return j?.status === "failed" && j;
    });
    expect(ran).toBe(false);
    expect(job.lastError).toMatch(/StalledJobError/);
    expect(failures[0]?.error).toBeInstanceOf(StalledJobError);
    expect(failures[0]?.willRetry).toBe(false);
  });

  it("heartbeats keep long jobs from being stolen", async () => {
    await using queue = makeQueue({ leaseMs: 150 });
    let runs = 0;
    const id = await queue.enqueue({});
    queue.start(
      async () => {
        runs++;
        await wait(600); // 4x the lease
      },
      { concurrency: 3 },
    );
    await waitFor(async () => (await queue.getJob(id))?.status === "completed");
    expect(runs).toBe(1);
  });

  it("discards results and aborts the handler when the lease is lost (fencing)", async () => {
    await using queue = makeQueue({ leaseMs: 150 });
    const errors: unknown[] = [];
    queue.on("error", ({ error }) => errors.push(error));
    const tableName = (queue as unknown as { config: { tableName: string } }).config.tableName;
    const id = await queue.enqueue({});

    let aborted = false;
    queue.start(async (_job, { signal }) => {
      // Simulate another worker stealing the job (e.g. after a GC pause).
      await testPool.query(`UPDATE "${tableName}" SET attempts = attempts + 1 WHERE id = $1`, [id]);
      await waitFor(() => signal.aborted);
      aborted = true;
    });

    await waitFor(() => errors.some((e) => e instanceof StalledJobError));
    expect(aborted).toBe(true);
    expect((await queue.getJob(id))?.status).toBe("processing"); // not overwritten
  });

  it("aborts the handler signal on stop()", async () => {
    await using queue = makeQueue();
    let seen: AbortSignal | undefined;
    await queue.enqueue({});
    queue.start(async (_job, { signal }) => {
      seen = signal;
      await new Promise((r) => signal.addEventListener("abort", r));
    });
    await waitFor(() => seen);
    await queue.stop(); // would hang forever if the signal were not wired
    expect(seen?.aborted).toBe(true);
  });
});

describe("transactional enqueue", () => {
  it("only exposes the job if the caller's transaction commits", async () => {
    await using queue = makeQueue<{ n: number }>();
    await queue.runMigrations();
    const client = await testPool.connect();
    try {
      await client.query("BEGIN");
      const rolledBack = await queue.enqueue({ n: 1 }, { client });
      await client.query("ROLLBACK");

      await client.query("BEGIN");
      const committed = await queue.enqueue({ n: 2 }, { client });
      expect(await queue.getJob(committed)).toBeNull(); // not visible yet
      await client.query("COMMIT");

      expect(await queue.getJob(rolledBack)).toBeNull();
      expect((await queue.getJob(committed))?.payload).toEqual({ n: 2 });
    } finally {
      client.release();
    }
  });
});

describe("schema", () => {
  // A dependency-free Standard Schema, to show the contract.
  const Email: StandardSchemaV1<{ to: string }, { to: string }> = {
    "~standard": {
      version: 1,
      vendor: "test",
      validate: (v) =>
        typeof v === "object" && v !== null && typeof (v as { to: unknown }).to === "string" && (v as { to: string }).to.includes("@")
          ? { value: v as { to: string } }
          : { issues: [{ message: "invalid email", path: ["to"] }] },
    },
  };

  it("rejects invalid payloads at enqueue time", async () => {
    await using queue = makeQueue({ schema: Email });
    await expect(queue.enqueue({ to: "nope" })).rejects.toBeInstanceOf(PayloadValidationError);
    await expect(queue.enqueue({ to: "nope" })).rejects.toThrow("to: invalid email");
  });

  it("fails jobs permanently if the stored payload no longer decodes", async () => {
    await using queue = makeQueue({ schema: Email });
    const tableName = (queue as unknown as { config: { tableName: string } }).config.tableName;
    const id = await queue.enqueue({ to: "a@b.c" });
    await testPool.query(`UPDATE "${tableName}" SET payload = '{"to": 1}' WHERE id = $1`, [id]);

    let ran = false;
    queue.start(async () => {
      ran = true;
    });
    const job = await waitFor(async () => {
      const [row] = (await testPool.query(`SELECT status, attempts, last_error FROM "${tableName}" WHERE id = $1`, [id])).rows;
      return row.status === "failed" && row;
    });
    expect(ran).toBe(false);
    expect(job.attempts).toBe(1);
    expect(job.last_error).toMatch(/invalid email/);
  });

  it("works with Effect Schema v4 and decodes JSON into rich types", async () => {
    const Reminder = Schema.Struct({
      userId: Schema.String,
      at: Schema.DateFromString,
    });
    // Input: { userId: string; at: string }   Output: { userId: string; at: Date }
    await using queue = makeQueue({ schema: Schema.toStandardSchemaV1(Reminder) });

    const received: Date[] = [];
    queue.start(async (job) => {
      received.push(job.payload.at); // typed as Date
    });
    const id = await queue.enqueue({ userId: "u1", at: "2026-12-24T18:00:00.000Z" });
    await waitFor(() => received.length);
    expect((await queue.getJob(id))?.payload.at).toBeInstanceOf(Date);
    expect(received[0]).toBeInstanceOf(Date);
    expect(received[0]?.toISOString()).toBe("2026-12-24T18:00:00.000Z");
  });
});
