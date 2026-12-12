// Skiplane benchmark harness.
//
//   POSTGRES_URL=... npx tsx bench/run.ts <scenario> [--flag value ...]
//
// Scenarios:
//   enqueue  single enqueue() at N in flight, then enqueueMany() batches
//   drain    prefill a backlog, start worker processes, measure jobs/s
//   latency  steady producer at --rate jobs/s, report pickup latency percentiles
//   idle     idle workers, report statements/s hitting Postgres
//
// --src points at the `src` directory to benchmark (default: this checkout),
// so the same harness can compare two checkouts. Output is one JSON line.
import { type ChildProcess, fork } from "node:child_process";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { Pool } from "pg";
import { benchTelemetry } from "./otel.js";

const { positionals, values } = parseArgs({
  allowPositionals: true,
  options: {
    src: { type: "string", default: resolve(import.meta.dirname, "../src") },
    label: { type: "string", default: "" },
    procs: { type: "string", default: "2" },
    concurrency: { type: "string", default: "50" },
    "pool-size": { type: "string", default: "10" },
    kinds: { type: "string", default: "1" },
    "workers-per-proc": { type: "string", default: "1" },
    jobs: { type: "string", default: "50000" },
    backlog: { type: "string", default: "0" },
    "handler-ms": { type: "string", default: "0" },
    rate: { type: "string", default: "500" },
    seconds: { type: "string", default: "10" },
    "in-flight": { type: "string", default: "32" },
    "poll-ms": { type: "string" },
    listen: { type: "string", default: "true" },
    options: { type: "string", default: "{}" },
  },
});

const scenario = positionals[0] ?? "drain";
const connectionString =
  process.env.POSTGRES_URL ??
  "postgres://postgres:postgres@localhost:5432/skiplane";
const src = resolve(values.src);
const num = (k: keyof typeof values) => Number(values[k]);
const kinds = Array.from({ length: num("kinds") }, (_, i) => `bench.k${i}`);
const table = `bench_${process.pid}_${Date.now().toString(36)}`;
const extraOptions = JSON.parse(values.options as string) as Record<
  string,
  unknown
>;

const admin = new Pool({ connectionString, max: 4 });
const { Skiplane, defineJob } = await import(
  pathToFileURL(`${src}/index.ts`).href
);
const producerPool = new Pool({ connectionString, max: 20 });
const producer = new Skiplane({
  pool: producerPool,
  tableName: table,
  jobs: kinds.map((k) => defineJob(k, { handler: () => {} })),
  ...(await benchTelemetry(src)),
  ...extraOptions,
});
await producer.runMigrations();

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const t = `"${table}"`;

async function count(status: string): Promise<number> {
  // Backlog rows are dated a day ahead; they never count as runnable work.
  const r = await admin.query(
    `SELECT count(*)::int AS n FROM ${t} WHERE status = $1`,
    [status],
  );
  return r.rows[0].n;
}

async function fill(n: number, kindList = kinds): Promise<void> {
  const batch = 5_000;
  for (let i = 0; i < n; i += batch) {
    const size = Math.min(batch, n - i);
    const kind = kindList[(i / batch) % kindList.length] as string;
    await producer.enqueueMany(
      kind,
      Array.from({ length: size }, (_, j) => ({ n: i + j })),
    );
  }
}

async function startWorkers(): Promise<ChildProcess[]> {
  const perProc = num("workers-per-proc");
  const workers =
    perProc === 1
      ? [kinds]
      : Array.from({ length: perProc }, (_, i) => [
          kinds[i % kinds.length] as string,
        ]);
  const args = {
    src,
    connectionString,
    table,
    kinds,
    workers,
    concurrency: num("concurrency"),
    poolSize: num("pool-size"),
    handlerMs: num("handler-ms"),
    pollIntervalMs: values["poll-ms"] ? Number(values["poll-ms"]) : undefined,
    listen: values.listen === "true",
    options: extraOptions,
  };
  const children = Array.from({ length: num("procs") }, () =>
    fork(resolve(import.meta.dirname, "worker.ts"), [JSON.stringify(args)], {
      execArgv: ["--import", "tsx"],
      stdio: ["ignore", "inherit", "inherit", "ipc"],
    }),
  );
  const errors = new Map<string, number>();
  await Promise.all(
    children.map(
      (c) =>
        new Promise<void>((res, rej) => {
          c.on("message", (m: { type: string; message?: string }) => {
            if (m.type === "ready") res();
            if (m.type === "error") {
              errors.set(m.message ?? "", (errors.get(m.message ?? "") ?? 0) + 1);
            }
          });
          c.on("exit", (code) => code && rej(new Error(`worker exit ${code}`)));
        }),
    ),
  );
  process.on("exit", () => {
    for (const [m, n] of errors) console.error(`worker error x${n}: ${m}`);
  });
  for (const c of children) c.send({ type: "start" });
  await Promise.all(
    children.map(
      (c) =>
        new Promise<void>((res) =>
          c.on("message", (m: { type: string }) => m.type === "started" && res()),
        ),
    ),
  );
  return children;
}

async function stopWorkers(children: ChildProcess[]): Promise<void> {
  await Promise.all(
    children.map(
      (c) =>
        new Promise<void>((res) => {
          c.on("exit", () => res());
          c.send({ type: "stop" });
        }),
    ),
  );
}

async function resetStatements(): Promise<void> {
  await admin.query("SELECT pg_stat_statements_reset()");
}

async function topStatements(limit = 6) {
  const r = await admin.query(
    `SELECT calls::int, round(total_exec_time)::int AS total_ms,
            round(mean_exec_time::numeric, 3)::float AS mean_ms,
            regexp_replace(left(query, 70), '\\s+', ' ', 'g') AS query
     FROM pg_stat_statements
     WHERE query NOT ILIKE '%pg_stat_statements%' AND query ILIKE '%bench_%'
       AND query NOT ILIKE '%count(*)::int AS n%'
     ORDER BY total_exec_time DESC LIMIT $1`,
    [limit],
  );
  return r.rows;
}

async function statementCalls(): Promise<number> {
  // Everything the queue sent (job table, LISTEN, migrations checks), not our probes.
  const r = await admin.query(
    `SELECT coalesce(sum(calls), 0)::int AS n FROM pg_stat_statements
     WHERE query NOT ILIKE '%pg_stat_statements%'
       AND query NOT ILIKE '%count(*)::int AS n%'`,
  );
  return r.rows[0].n;
}

function pct(sorted: number[], p: number): number {
  if (sorted.length === 0) return Number.NaN;
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))] as number;
}

async function latencies(): Promise<Record<string, number>> {
  const r = await admin.query(
    `SELECT extract(epoch FROM (started_at - created_at)) * 1000 AS pickup
     FROM ${t} WHERE started_at IS NOT NULL`,
  );
  const xs = r.rows.map((row) => Number(row.pickup)).sort((a, b) => a - b);
  const round = (x: number) => Math.round(x * 10) / 10;
  return {
    n: xs.length,
    p50: round(pct(xs, 50)),
    p90: round(pct(xs, 90)),
    p99: round(pct(xs, 99)),
    max: round(xs.at(-1) ?? Number.NaN),
  };
}

async function waitCompleted(total: number, hasBacklog: boolean): Promise<number> {
  const start = performance.now();
  // Only the measured jobs have priority >= 0; backlog rows (priority -1)
  // keep the queue deep and are never waited for.
  for (;;) {
    const r = await admin.query(
      `SELECT count(*)::int AS n FROM ${t} WHERE status = 'completed'${hasBacklog ? " AND priority >= 0" : ""}`,
    );
    if (r.rows[0].n >= total) return performance.now() - start;
    await sleep(20);
  }
}

async function waitDone(total: number, timeoutMs = 600_000): Promise<number> {
  const start = performance.now();
  for (;;) {
    const r = await admin.query(
      `SELECT count(*)::int AS n FROM ${t}
       WHERE status <> 'completed' AND available_at < NOW() + interval '1 hour'`,
    );
    if (r.rows[0].n === 0) {
      const done = await count("completed");
      if (done >= total) return performance.now() - start;
    }
    if (performance.now() - start > timeoutMs) throw new Error("timeout");
    await sleep(20);
  }
}

const result: Record<string, unknown> = {
  scenario,
  label: values.label,
  procs: num("procs"),
  concurrency: num("concurrency"),
  kinds: kinds.length,
};

try {
  if (scenario === "enqueue") {
    const seconds = num("seconds");
    const inFlight = num("in-flight");
    let n = 0;
    const deadline = performance.now() + seconds * 1000;
    await Promise.all(
      Array.from({ length: inFlight }, async () => {
        while (performance.now() < deadline) {
          await producer.enqueue(kinds[n % kinds.length], { n });
          n += 1;
        }
      }),
    );
    result.enqueuePerSec = Math.round(n / seconds);
    const batches = 40;
    const batchSize = 1_000;
    const start = performance.now();
    for (let i = 0; i < batches; i++) {
      await producer.enqueueMany(
        kinds[i % kinds.length],
        Array.from({ length: batchSize }, (_, j) => ({ j })),
      );
    }
    result.enqueueManyPerSec = Math.round(
      (batches * batchSize) / ((performance.now() - start) / 1000),
    );
  } else if (scenario === "drain") {
    const total = num("jobs");
    const backlog = num("backlog");
    if (backlog > 0) {
      // Extra runnable rows queued *behind* the measured jobs (lower priority):
      // the measured jobs drain first, but every claim must still find them
      // ahead of a deep queue. Measures claim cost vs queue depth.
      await admin.query(
        `INSERT INTO ${t} (id, kind, payload, status, priority, attempts, max_attempts, available_at)
         SELECT gen_random_uuid(), 'bench.k' || (g % $2), '{}', 'queued', -1, 0, 5, NOW()
         FROM generate_series(1, $1) g`,
        [backlog, kinds.length],
      );
    }
    await fill(total);
    await admin.query(`VACUUM ANALYZE ${t}`);
    await resetStatements();
    const children = await startWorkers();
    const ms = await waitCompleted(total, backlog > 0);
    result.jobs = total;
    result.backlog = backlog;
    result.seconds = Math.round(ms) / 1000;
    result.jobsPerSec = Math.round(total / (ms / 1000));
    result.top = await topStatements();
    await stopWorkers(children);
  } else if (scenario === "latency") {
    const rate = num("rate");
    const seconds = num("seconds");
    const children = await startWorkers();
    await sleep(1_000);
    await resetStatements();
    const total = rate * seconds;
    const start = performance.now();
    const pending: Promise<unknown>[] = [];
    const enqueueMs: number[] = [];
    for (let i = 0; i < total; i++) {
      const due = start + (i * 1000) / rate;
      const wait = due - performance.now();
      if (wait > 1) await sleep(wait);
      const sent = performance.now();
      pending.push(
        producer
          .enqueue(kinds[i % kinds.length], { i })
          .then(() => enqueueMs.push(performance.now() - sent)),
      );
    }
    await Promise.all(pending);
    await waitDone(total);
    result.rate = rate;
    result.handlerMs = num("handler-ms");
    result.pickupMs = await latencies();
    // Round trip of enqueue() itself; pickup is measured from the INSERT's
    // transaction start, so commit latency shows up in both.
    enqueueMs.sort((a, b) => a - b);
    result.enqueueMs = {
      p50: Math.round(pct(enqueueMs, 50) * 10) / 10,
      p99: Math.round(pct(enqueueMs, 99) * 10) / 10,
    };
    result.statementsPerJob =
      Math.round(((await statementCalls()) / total) * 100) / 100;
    result.top = await topStatements(8);
    await stopWorkers(children);
  } else if (scenario === "idle") {
    const seconds = num("seconds");
    const children = await startWorkers();
    await sleep(2_000);
    await resetStatements();
    await sleep(seconds * 1000);
    const calls = await statementCalls();
    result.workersPerProc = num("workers-per-proc");
    result.idleStatementsPerSec = Math.round((calls / seconds) * 10) / 10;
    result.top = await topStatements(5);
    await stopWorkers(children);
  } else {
    throw new Error(`Unknown scenario ${scenario}`);
  }
} finally {
  await producer.close();
  await producerPool.end().catch(() => {});
  await admin.query(`DROP TABLE IF EXISTS ${t}`);
  await admin.query(`DROP TABLE IF EXISTS "${table}_migrations"`);
  await admin.end();
}

console.log(JSON.stringify(result));
