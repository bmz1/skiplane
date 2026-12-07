import { setTimeout as sleep } from "node:timers/promises";

import { defineJob, fail, type Job, retry, Skiplane } from "../../src/index.js";

const connectionString =
  process.env.POSTGRES_URL ??
  process.env.DATABASE_URL ??
  "postgres://postgres:postgres@localhost:5432/skiplane";

// Without a schema, the payload type comes from the handler annotation.
// See the README for Zod / Effect Schema examples.
const greet = defineJob("greet", {
  maxAttempts: 3,
  timeoutMs: 5_000,
  handler: async (job: Job<{ name: string }>, { signal }) => {
    if (job.payload.name === "") {
      return fail("name is required"); // permanent, skips remaining attempts
    }
    if (job.attempts === 1 && Math.random() < 0.3) {
      return retry({ delayMs: 200, reason: "simulated 429" }); // no attempt used
    }
    await sleep(100, undefined, { signal });
    console.log(`[worker] hello, ${job.payload.name}!`);
  },
});

const cleanup = defineJob("cleanup", {
  priority: -1,
  handler: async (job: Job<{ olderThanDays: number }>) => {
    console.log(`[worker] cleanup older than ${job.payload.olderThanDays}d`);
  },
});

await using skiplane = new Skiplane({
  connectionString,
  tableName: "example_jobs",
  jobs: [greet, cleanup],
});

skiplane
  .on("jobCompleted", ({ job, durationMs }) =>
    console.log(
      `[event] ${job.kind} ${job.id} done in ${durationMs.toFixed(0)}ms`,
    ),
  )
  .on("jobRetried", ({ job, reason }) =>
    console.log(`[event] ${job.kind} retried: ${reason}`),
  )
  .on("jobFailed", ({ job, willRetry, error }) =>
    console.warn(
      `[event] ${job.kind} failed${willRetry ? " (retrying)" : ""}:`,
      String(error),
    ),
  )
  .on("error", ({ error }) => console.error("[event] worker error", error));

await skiplane.runMigrations();

// Typed by kind: `skiplane.enqueue("greet", { nme: "x" })` does not compile.
await skiplane.enqueueMany(greet, [
  { name: "Ada" },
  { name: "Grace" },
  { name: "" },
]);
await skiplane.enqueue("cleanup", { olderThanDays: 7 }, { dedupeKey: "daily" });
await skiplane.enqueue("cleanup", { olderThanDays: 7 }, { dedupeKey: "daily" }); // no-op

const drained = async () => {
  const { queued, processing } = (await skiplane.metrics()).statusCounts;
  return queued + processing === 0;
};

{
  await using _worker = skiplane.work({ concurrency: 4 });
  while (!(await drained())) {
    await sleep(50);
  }
} // worker stopped here

console.log("[main] metrics", (await skiplane.metrics()).statusCounts);
console.log(
  "[main] pruned",
  await skiplane.prune({ olderThanMs: 0, statuses: ["completed", "failed"] }),
);
