<div align="center">

# Skiplane

**Jobs, cron and durable workflows on the Postgres you already run.**

One typed TypeScript library. No server, no Redis, no extensions: just tables
in your database and workers in your process.

[![npm](https://img.shields.io/npm/v/skiplane?color=0b7285)](https://www.npmjs.com/package/skiplane)
[![CI](https://github.com/bmz1/skiplane/actions/workflows/ci.yml/badge.svg)](https://github.com/bmz1/skiplane/actions/workflows/ci.yml)
[![license](https://img.shields.io/npm/l/skiplane?color=495057)](./LICENSE)
![node](https://img.shields.io/badge/node-%E2%89%A522.12-495057)
![postgres](https://img.shields.io/badge/postgres-%E2%89%A513-336791)

</div>

```ts
const sendEmail = defineJob("email.send", {
  schema: z.object({ to: z.email(), template: z.string() }),
  handler: async (job, { signal }) => mailer.send(job.payload, { signal }),
});

const onboarding = defineWorkflow("user.onboarding", {
  schema: z.object({ email: z.email() }),
  handler: async ({ input }, ctx) => {
    await ctx.step("welcome", () => mailer.send({ to: input.email, template: "welcome" }));
    await ctx.sleep("wait-3-days", { delayMs: 3 * 86_400_000 }); // survives deploys and crashes
    await ctx.step("tips", () => mailer.send({ to: input.email, template: "tips" }));
  },
});

const skiplane = new Skiplane({
  pool,
  jobs: [sendEmail],
  workflows: [onboarding],
  schedules: [
    { name: "weekly-digest", job: sendEmail, cron: "0 8 * * MON", payload: { to: "team@example.com", template: "digest" } },
  ],
});

// Both commit or roll back with the rest of your transaction:
await skiplane.enqueue(sendEmail, { to: "ada@example.com", template: "receipt" }, { client: tx });
await skiplane.workflows.start(onboarding, { email: "ada@example.com" }, { client: tx });

skiplane.work({ concurrency: 10 }); // one loop runs jobs, ticks schedules and drives workflows
```

## Why Skiplane

Most apps that need background work end up with a queue, a cron runner and,
sooner or later, a way to run multi-step processes that outlive a request.
That is usually three systems with three sets of semantics, and none of them
can see your database transaction.

Skiplane is **one primitive used three ways**: a row in your Postgres, claimed
with `FOR UPDATE SKIP LOCKED`, held by a heartbeated lease, and written back
with an update fenced by that lease. A job is one such row. A schedule is a row
that enqueues jobs. A workflow is a row whose steps are checkpointed in a
journal table. Because they are all rows in your database:

- **They commit with your data.** Enqueue a job, start a workflow or signal it
  in the same transaction as the write that caused it. Roll back, and it never
  happened. There's no outbox to build and no dual write to get wrong.
- **They're typed end to end.** Define a job or workflow once with any
  [Standard Schema](https://standardschema.dev) (Zod, Valibot, ArkType, Effect
  Schema). Enqueue, handlers, signals, events and results are type-checked, and
  bad payloads fail at the call site, not in a worker at 3 a.m.
- **They're operable.** Plain tables you can query, back up and migrate with
  your own tools (Flyway, Liquibase), a [CLI](#cli) to inspect, retry, cancel
  and signal from a terminal or a runbook, and opt-in
  [OpenTelemetry](#opentelemetry) traces that follow a job from the request
  that enqueued it into its handler.
- **They're cheap to run.** No extra service to deploy. Idle workers issue
  about four statements per second per process, and a 4 vCPU box drains about
  25,000 jobs per second ([benchmarks](./bench/README.md)).

### Pick the smallest tool that fits

| You need… | Use | Guarantee |
| --- | --- | --- |
| "Do this later, and retry if it fails." | [**Job**](#jobs) | At-least-once, with leases, backoff, priorities, dedupe keys and timeouts. |
| "Do this every Monday at 08:00, Budapest time." | [**Schedule**](#cron-schedules) | Each tick is enqueued once across all processes, with no leader election. |
| "Do these steps in order, over minutes or weeks, and pick up where you left off after a crash." | [**Workflow**](#durable-workflows) | A step whose result is checkpointed never runs again. Durable sleeps, signals and child workflows. |

### Jobs or workflows?

- **Use a job** for one unit of work that can safely run again from the
  start: sending an email, resizing an image, calling a webhook. A retry runs
  the whole handler again.
- **Use a workflow** when the work has several steps that must not repeat once
  they've succeeded, or when it waits on a sleep, a signal or a child
  workflow. Each `ctx.step` is checkpointed, and a waiting workflow doesn't
  hold a worker slot.
- **Rule of thumb:** if retrying the whole thing is harmless, use a job. If a
  retry would charge a card twice or redo hours of work, use a workflow.

Most work should be jobs. Reach for a workflow when you would otherwise
hand-roll a state machine out of several jobs and a status column.

**Cron and workflows.** A schedule can start a workflow as well as enqueue a
job: give it `workflow` and `input` instead of `job` and `payload`. See
[Cron schedules](#cron-schedules).

**Jobs inside workflows.** A workflow can run a job as one of its steps with
`ctx.invokeJob`: the job runs on whichever worker pool handles its kind, with
its own retries and timeout, and its typed `output` comes back to the
workflow. That keeps fast, single-purpose work in jobs and the orchestration
in the workflow.

### When Skiplane is the wrong choice

- **You aren't on Node.js and Postgres.** Skiplane is a TypeScript library, not
  a service with SDKs for other languages.
- **You want a hosted UI, push delivery to serverless functions, or a managed
  control plane.** Look at Inngest, Trigger.dev or Hatchet.
- **You're orchestrating many teams' services across databases or regions.**
  Temporal is built for that, and is worth its operational cost there.
- **The queue itself is your bottleneck at hundreds of thousands of jobs per
  second.** Postgres queues trade peak throughput for transactional
  simplicity. Use a log or a message broker.

### Other Postgres-native options

They're all good choices; which one fits depends on what you value most.

| | Choose it when |
| --- | --- |
| [pg-boss](https://github.com/timgit/pg-boss) | You want the most established Postgres job queue for Node, with a broad feature set and a dashboard. |
| [graphile-worker](https://github.com/graphile/worker) | You want a fast, minimal queue that you can also enqueue into from SQL and triggers. |
| [DBOS](https://github.com/dbos-inc/dbos-transact-ts) | You want durable workflows first, with queues around them, and an optional commercial control plane. |
| [Absurd](https://github.com/earendil-works/absurd) | You want durable tasks implemented in Postgres stored procedures, shared by SDKs in several languages. |
| **Skiplane** | You want jobs, cron and workflows from one small library, typed end to end, committing inside your own transactions. |

### Scope

Skiplane stays a library. These are **out of scope on purpose**, so that the
core stays small enough to read in an afternoon:

- a server, an HTTP API, or push delivery to serverless functions;
- a web dashboard in the core package (the tables are plain SQL; a separate
  package may come later);
- storage other than Postgres, and Postgres extensions;
- SDKs for other languages;
- a general-purpose pub/sub or event bus;
- deterministic replay of whole functions, Temporal style. Steps are memoized
  by key, and plain code between steps simply runs again.

<br>

<details>
<summary><b>Contents</b></summary>

- [Install](#install)
- [Quick start](#quick-start)
- [Jobs or workflows?](#jobs-or-workflows)
- [Jobs](#jobs)
- [Cron schedules](#cron-schedules)
- [Durable workflows](#durable-workflows)
- [Recipes](#recipes)
- [Effect](#effect)
- [OpenTelemetry](#opentelemetry)
- [CLI](#cli)
- [How it works](#how-it-works)
- [API reference](#api-reference)
- [Production checklist](#production-checklist)
- [Upgrading from 1.x](#upgrading-from-1x)
- [FAQ](#faq)
- [Contributing](#contributing)

</details>

## Install

```bash
npm install skiplane
```

Requires **Node.js 22.12+** and **PostgreSQL 13+**. Skiplane is ESM-only; from
CommonJS, load it with `await import("skiplane")`.

## Quick start

```ts
import { defineJob, fail, type Job, retry, Skiplane } from "skiplane";
import { Pool } from "pg";
import * as z from "zod";

// 1. Define jobs. The schema gives you both the enqueue type and the handler type.
const sendWelcomeEmail = defineJob("email.welcome", {
  schema: z.object({ userId: z.string(), email: z.email() }),
  maxAttempts: 5,
  timeoutMs: 30_000,
  handler: async (job, { signal }) => {
    const res = await fetch("https://mail.example.com/send", {
      method: "POST",
      body: JSON.stringify(job.payload),
      signal, // aborted on shutdown, timeout or lost lease
    });
    if (res.status === 429) return retry({ delayMs: 60_000, reason: "rate limited" });
    if (res.status === 422) return fail("mail provider rejected the address");
    if (!res.ok) throw new Error(`mail provider returned ${res.status}`); // retried with backoff
  },
});

// No schema? Annotate the handler's job parameter instead.
const generateReport = defineJob("report.generate", {
  priority: -10, // runs after everything else
  handler: async (job: Job<{ accountId: string; month: string }>) => {
    /* ... */
  },
});

// 2. Register them.
const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const skiplane = new Skiplane({ pool, jobs: [sendWelcomeEmail, generateReport] });

// 3. Enqueue, by definition or by name. Both are type-checked.
await skiplane.enqueue(sendWelcomeEmail, { userId: "u_1", email: "ada@example.com" });
await skiplane.enqueue("report.generate", { accountId: "acc_1", month: "2026-11" }, { delayMs: 3_600_000 });

// 4. Run workers (usually in a separate process).
const worker = skiplane.work({ concurrency: 10 });

process.on("SIGTERM", async () => {
  await worker.stop(); // aborts handlers, waits for them, re-queues anything interrupted
  await skiplane.close();
});
```

The table and indexes are created on first use (`autoMigrate: true`). A
runnable version is in [`examples/basic`](./examples/basic) (`npm run example:basic`).

## Jobs

### Defining jobs

A **job definition** pairs a unique name (its `kind`) with a handler and
defaults. Every job row stores its `kind`, so one table holds every job type,
and each worker claims only the kinds it was asked to run.

```ts
defineJob("kind.name", {
  schema,            // optional Standard Schema: input type for enqueue, output type for the handler
  handler,           // (job, { signal }) => void | retry(...) | fail(...)
  maxAttempts: 5,    // default: SkiplaneOptions.defaultMaxAttempts
  backoff,           // (attempt) => ms; default: exponential with jitter, 1s → 60s
  timeoutMs,         // aborts ctx.signal with a JobTimeoutError
  priority: 0,       // higher runs first; can be overridden per enqueue
  removeOnComplete,  // delete the row on success instead of keeping it as `completed`
});
```

Leave out `handler` to get a **contract**: the name, schema and options,
without the handler or its dependencies. Producers (a web app that only
enqueues) import the contract; the worker attaches the handler with
`.handle(fn)`. Both are typed the same, and either can be passed to `enqueue`
on either instance.

```ts
// jobs/contracts.ts: safe to import anywhere
export const sendEmail = defineJob("email.send", { schema: Email, maxAttempts: 5 });
export const buildReport = defineJob<"report.build", { accountId: string }>("report.build"); // no schema: pass the payload type

// web: enqueue only
const producer = new Skiplane({ pool, jobs: [sendEmail, buildReport] });
await producer.enqueue(sendEmail, { to: "a@b.c" });

// worker/index.ts: only the worker imports handler code
const sendEmailJob = sendEmail.handle(async (job, { signal }) => mailer.send(job.payload, { signal }));
const consumer = new Skiplane({ pool, jobs: [sendEmailJob, buildReport] });
consumer.work(); // runs the kinds with a handler; `kinds: ["report.build"]` is a type error
```

### Handler outcomes

A handler tells Skiplane what happened through how it finishes:

| Handler…                            | Job becomes                         | Attempt used? |
| ----------------------------------- | ----------------------------------- | :-----------: |
| resolves                            | `completed` (deleted with `removeOnComplete`) | – |
| returns `retry({ delayMs, reason })` | `queued` after `delayMs`            | no (opt in with `countAttempt: true`) |
| returns `fail(reason)`              | `failed`, remaining attempts skipped | – |
| throws                              | `queued` after `backoff(attempt)`; `failed` once `maxAttempts` is reached | yes |
| throws after `worker.stop()` aborted it | `queued`, available immediately  | no |
| exceeds `timeoutMs` (cooperative via `signal`) | handled like a throw of `JobTimeoutError` once the handler rejects | yes |
| receives a payload that fails its schema | `failed` (it can never succeed) | – |

`retry()` is for **back-pressure**: rate limits, a dependency that isn't
ready, or polling an external state. Because it doesn't use an attempt, it
can't push a healthy job into `failed`.

### Job lifecycle

```mermaid
stateDiagram-v2
    direction LR
    [*] --> queued: enqueue
    queued --> processing: claim (SKIP LOCKED)
    queued --> cancelled: cancel()
    processing --> completed: resolve
    processing --> queued: retry() · throw (attempts left) · shutdown · lease expired
    processing --> failed: fail() · throw or lease expired (no attempts left) · invalid payload
    failed --> queued: requeue(id)
    cancelled --> queued: requeue(id)
    completed --> [*]: prune()
    failed --> [*]: prune()
    cancelled --> [*]: prune()
```

### Workers

`skiplane.work()` starts a worker: **one** poll loop feeding `concurrency`
slots. Each wake-up claims up to the number of free slots in a single
statement. Workers sleep until a `NOTIFY` arrives, a slot frees up, or
`pollIntervalMs` passes.

```ts
// Run everything:
skiplane.work({ concurrency: 20 });

// Or split by kind, for example to isolate slow work:
skiplane.work({ kinds: ["email.welcome"], concurrency: 50 });
skiplane.work({ kinds: ["report.generate"], concurrency: 2 });
```

Workers are `AsyncDisposable`, and they also accept an `AbortSignal`:

```ts
{
  await using worker = skiplane.work({ concurrency: 4 });
  // ...
} // stopped gracefully here

skiplane.work({ signal: AbortSignal.timeout(60_000) }); // run for one minute
```

### Schemas

Any [Standard Schema](https://standardschema.dev) works, with no adapter
needed. Payloads are validated at `enqueue` (a `PayloadValidationError` is
thrown at the call site). The **input** is stored as JSONB, and workers and
`getJob` decode it with the same schema, so transforms work:

```ts
const remind = defineJob("reminder", {
  schema: z.object({ at: z.iso.datetime().transform((s) => new Date(s)) }),
  handler: async (job) => schedule(job.payload.at), // Date
});
await skiplane.enqueue(remind, { at: "2026-12-24T18:00:00Z" }); // string
```

> [!NOTE]
> The schema's *input* must be JSON-serializable, because that is what gets
> stored. With the [Effect integration](#effect) you enqueue the decoded type
> instead (for example a real `Date`), because it encodes through
> `Schema.toCodecJson`.

## Cron schedules

A schedule enqueues a job, or starts a workflow, on a cron pattern. Declare
schedules next to your jobs. Any running worker, in any process,
enqueues each tick exactly once: no leader, no extra process, and it works
behind PgBouncer.

```ts
const skiplane = new Skiplane({
  pool,
  jobs: [buildReport, cleanup],
  schedules: [
    {
      name: "nightly-report",            // unique key in the schedules table
      job: buildReport,
      payload: { scope: "all" },         // typed and validated by the job's schema
      cron: "0 3 * * *",
      timezone: "Europe/Budapest",       // IANA zone, default "UTC"
    },
    { name: "cleanup", job: cleanup, cron: "*/15 * * * *", catchUp: "none", overlap: "skip" },
  ],
});
skiplane.work({ concurrency: 4 }); // also ticks the schedules
```

- **Patterns** have 5 fields, or 6 with leading seconds, plus `@daily`,
  `L`, `W` and `#`. They're parsed by [croner](https://github.com/Hexagon/croner).
  Bad patterns and time zones throw in the constructor.
- **DST:** a time that doesn't exist (spring forward) runs at the next valid
  instant, and a repeated hour (fall back) runs once.
- **`catchUp`** decides what happens to ticks missed while nothing was
  running. `"latest"` (the default) runs the most recent one. `"none"` skips
  them: a tick seen more than a minute late counts as missed. `"all"`
  backfills every one, oldest first.
- **`overlap: "skip"`** drops a tick while the previous run is still queued
  or processing. It uses the active-only dedupe index, with the key
  `skiplane:schedule:<name>`.
- A job's `availableAt` is its tick, so a handler can tell which slot it is
  running for. Every tick emits `scheduleTicked` with
  `{ schedule, kind, scheduledFor, jobId }`, where `jobId` is `null` when
  `overlap` skipped it.
- **Deploys:** a changed `cron` or `timezone` restarts the schedule from the
  next tick after now. Changing anything else keeps its position, so a
  deploy neither skips nor repeats ticks. Schedules removed from code stay in
  the table but are never ticked. `listSchedules()` marks them
  `declared: false`, and `removeSchedule(name)` deletes them.
- At runtime you can call `pauseSchedule(name)`, `resumeSchedule(name)`
  (which skips ticks missed while paused) and `triggerSchedule(name)` (which
  runs now without moving the schedule). These apply to every process, and
  a pause survives redeploys.

**Starting workflows.** Give a schedule `workflow` (and `input`) instead of
`job` (and `payload`) to start a [durable workflow](#durable-workflows) on each
tick. `overlap: "skip"` then skips a tick while the previous run is still
queued, running or waiting.

```ts
schedules: [{ name: "nightly-report", workflow: nightlyReport, cron: "0 3 * * *", overlap: "skip" }],
```

`scheduleTicked` and `listSchedules()` report the schedule's `target` as
`"job"` or `"workflow"`.

Schedules live in `<table>_schedules` (migration 4). Only instances that
declare `schedules` require it, so `autoMigrate: false` apps that don't use
them keep working on version 3. Workflow schedules need schema version 7.

## Durable workflows

A workflow is an async function whose steps are checkpointed. When a worker
crashes, a deploy restarts it, or it sleeps for a week, the function runs again
from the top and every finished step returns its stored result instead of
running again. Workflows live in their own tables next to your jobs and share
the same workers.

```ts
import { defineWorkflow, Skiplane } from "skiplane";

const onboarding = defineWorkflow("user.onboarding", {
  schema: z.object({ userId: z.string() }),
  handler: async ({ input }, ctx) => {
    const user = await ctx.step("load-user", () => db.users.find(input.userId));

    await ctx.step("welcome-email", ({ idempotencyKey }) =>
      mailer.send({ to: user.email, template: "welcome" }, { idempotencyKey }),
    );

    await ctx.sleep("wait-3-days", { delayMs: 3 * 24 * 60 * 60 * 1000 });

    const answer = await ctx.waitForSignal<{ plan: string }>("pick-plan", "plan.chosen", {
      timeoutMs: 7 * 24 * 60 * 60 * 1000,
    });
    if (!answer.received) {
      await ctx.step("nudge", () => mailer.send({ to: user.email, template: "nudge" }));
      return { plan: "free" };
    }
    return { plan: answer.payload.plan };
  },
});

const skiplane = new Skiplane({ pool, jobs: [sendEmail], workflows: [onboarding] });

const { id } = await skiplane.workflows.start(onboarding, { userId: "u_1" });
await skiplane.workflows.signal(id, "plan.chosen", { plan: "pro" }); // e.g. from a webhook
skiplane.work({ concurrency: 10 }); // runs jobs and workflows
```

**The rules.** Every `ctx` call takes a key that is unique within the run and
means the same work every time; the key is how the stored result is found
again, so reordering code between deploys is safe. Code outside steps re-runs
on every turn, so keep side effects inside steps. Step results are stored as
JSON (at most 256 KB) and you get the stored JSON back on the first run too,
so a `Date` is a string every time unless you pass a step `schema` to decode it.

| `ctx` method | |
| --- | --- |
| `step(key, fn, { maxAttempts?, backoff?, timeoutMs?, schema? })` | Runs `fn({ signal, attempt, idempotencyKey })` once and stores its result. Retries with backoff; short retries (under `inlineRetryMs`, default 1 s) run in place, longer ones park the workflow. Return `fail(reason)` to stop retrying. Once attempts run out it throws `WorkflowStepError`, which you can catch to compensate (a saga). |
| `transaction(key, fn, options?)` | Like `step`, but `fn(client)` runs in a transaction that also writes the checkpoint: writes to this database happen exactly once. |
| `sleep(key, { delayMs } \| { until })` | Durable timer. The workflow is parked and its worker slot freed. |
| `waitForSignal(key, name, { schema?, timeoutMs? }?)` | Waits for `workflows.signal(id, name, payload)`. Signals sent earlier are buffered and consumed in order. With `timeoutMs` it resolves `{ received: false, timedOut: true }` when time runs out. |
| `invokeJob(key, job, payload, { priority?, maxAttempts?, delayMs? }?)` | Enqueues a registered job kind once and waits for it without holding a slot. The job runs on whichever worker runs its kind, with its own retries and timeout, and resolves with what its handler returned (decoded by the kind's `output` schema, else as JSON). A job that fails for good or is cancelled throws `WorkflowStepError`. Needs schema version 7. |
| `invokeWorkflow(key, workflow, input, options?)` | Starts a child workflow once and waits for its output. A failed or cancelled child throws `WorkflowStepError`. |
| `all([...])` | Runs branches concurrently in one turn, e.g. a fan-out of `invokeJob` / `invokeWorkflow` calls. |
| `race(key, { name: (ctx) => … })` | Runs named branches concurrently and resolves `{ winner, value }` with the first to finish. The winner is checkpointed under `key`, so replays return the same branch; waits left in losing branches (sleeps, signal waits, child jobs and workflows) are cancelled. Use each branch's own `ctx`. |

`skiplane.workflows`:

| Method | Returns | |
| --- | --- | --- |
| `start(workflow \| name, input, options?)` | `{ id, deduplicated }` | Options: `id` (your own UUID, started at most once ever), `dedupeKey` (one active run per key), `runAt`, `delayMs`, `priority`, `maxAttempts`, `client` (start inside your transaction). |
| `signal(id, name, payload?, { dedupeKey?, client? }?)` | `{ delivered, deduplicated, woke }` | `dedupeKey` makes webhook redelivery harmless. Throws `WorkflowNotFoundError` for an unknown id; a finished run gets `delivered: false`. |
| `get(id)` | `WorkflowRun \| null` | Status, decoded input and output, `lastError`, and the step journal. |
| `waitForResult(id, { timeoutMs?, pollIntervalMs?, signal? }?)` | `WorkflowRun` | Resolves once it is completed, failed or cancelled. |
| `cancel(id)` | `boolean` | Queued and waiting runs are cancelled at once; a running one at its next heartbeat (`ctx.signal` aborts with `WorkflowCancelledError`). Child workflows are cancelled too. |
| `prune({ olderThanMs, statuses?, name?, batchSize? })` / `metrics(name?)` | | As for jobs. |

Jobs as workflow steps, and timeouts with `race`:

```ts
const chargeCard = defineJob("payments.charge", {
  schema: z.object({ orderId: z.string(), cents: z.number() }),
  output: z.object({ chargeId: z.string() }), // stored, and handed to the workflow
  handler: async (job) => ({ chargeId: await stripe.charge(job.payload) }),
});

const checkout = defineWorkflow("order.checkout", {
  schema: z.object({ orderId: z.string(), cents: z.number() }),
  handler: async ({ input }, ctx) => {
    const { chargeId } = await ctx.invokeJob("charge", chargeCard, input);
    const shipped = await ctx.race("ship-or-refund", {
      shipped: (c) => c.waitForSignal<{ tracking: string }>("shipped", "order.shipped"),
      timeout: (c) => c.sleep("ship-deadline", { delayMs: 2 * 24 * 60 * 60 * 1000 }),
    });
    if (shipped.winner === "timeout") {
      await ctx.step("refund", ({ idempotencyKey }) => stripe.refund(chargeId, { idempotencyKey }));
      return { status: "refunded" };
    }
    return { status: "shipped", tracking: shipped.value.tracking };
  },
});
```

A job's `output` schema validates what its handler returns; the value is
stored on the job (`getJob(id).output`, `jobCompleted`) and needs schema
version 7. Kinds without `output` ignore the return value as before, except
when a workflow invokes them: the parent gets it as JSON. `invokeJob` doesn't
care which process runs the job: a worker pool that runs only that kind (and
declares no workflows) wakes the parent when the job finishes. A job contract
(`defineJob` without a handler) can carry the `output` schema too, so the
orchestrating process can `invokeJob(key, contract, payload)` without
importing the handler; register `contract.handle(fn)` where the job runs.

Workflow options (`defineWorkflow(name, { … })`): `schema`, `output`,
`maxAttempts` (consecutive failed turns before the run fails; progress resets
it), `backoff`, `defaultStepOptions`, `inlineRetryMs`, `turnTimeoutMs`,
`priority`. Restrict a worker with `work({ kinds, workflows })`: passing only
one of them runs only that.

Events: `workflowStarted`, `workflowStepCompleted`, `workflowStepFailed`,
`workflowSuspended` (`{ wakeAt, waitingOn }`), `workflowCompleted`,
`workflowFailed` (`{ willRetry }`), `workflowCancelled`, `workflowStalled`.

**Guarantees.** Each step's result is committed before the workflow moves on,
and every checkpoint write is fenced by the turn's lease, so a worker that lost
its lease can't overwrite a newer one. A step whose function finished but
whose checkpoint didn't commit (a crash in between) runs again: use
`idempotencyKey` with external APIs, or `ctx.transaction` for writes to this
database. Workflows need schema version 5 (`autoMigrate` applies it, or
`npx skiplane migrate`); instances without workflows keep requiring version 3.
Job `output`, `ctx.invokeJob` and schedules that start workflows need version
7: instances that declare a kind with `output` or a workflow schedule require
it at startup, and `ctx.invokeJob` checks it on first use.

**`Promise.race` is not replay-safe**: which promise wins can change between
turns. Use `ctx.race(key, …)`, which records the winner.

## Recipes

<details open>
<summary><b>Transactional enqueue (outbox pattern)</b></summary>

For frequent transactional enqueues, call `await skiplane.runMigrations()`
at startup (or `verifyMigrations()` with `autoMigrate: false`). Otherwise,
first-use schema checks use the supplied client and repeat until the instance
has verified the schema outside a caller-owned transaction. This keeps a
rollback from leaving the instance with stale migration state.

Pass the client of your transaction. The job, and the `NOTIFY` that wakes
workers, become visible only on `COMMIT`. On `ROLLBACK`, nothing happened.

```ts
const client = await pool.connect();
try {
  await client.query("BEGIN");
  const { rows } = await client.query("INSERT INTO users (email) VALUES ($1) RETURNING id", [email]);
  await skiplane.enqueue(sendWelcomeEmail, { userId: rows[0].id, email }, { client });
  await client.query("COMMIT");
} catch (error) {
  await client.query("ROLLBACK");
  throw error;
} finally {
  client.release();
}
```

`client` accepts anything with `pg`'s `query()` signature (a `PoolClient` or a
`Client`). With an ORM, pass the underlying `node-postgres` client of its
transaction.
</details>

<details>
<summary><b>Deduplicate and debounce</b></summary>

While a job with the same `kind` and `dedupeKey` is `queued` or
`processing`, `enqueue` returns that job's id instead of inserting a new one.
Once it finishes, the key is free again.

```ts
// "Reindex this document soon"; many edits collapse into one job.
const { id, deduplicated } = await skiplane.enqueue(
  "search.reindex",
  { docId },
  { dedupeKey: `doc:${docId}`, delayMs: 5_000 },
);
```

The uniqueness is enforced by a partial unique index, so it holds across
processes and inside transactions.
</details>

<details>
<summary><b>Rate-limited APIs</b></summary>

```ts
handler: async (job, { signal }) => {
  const res = await callApi(job.payload, { signal });
  if (res.status === 429) {
    const retryAfter = Number(res.headers.get("retry-after") ?? 30);
    return retry({ delayMs: retryAfter * 1000, reason: "429" }); // attempts untouched
  }
}
```
</details>

<details>
<summary><b>Delays, priorities and batches</b></summary>

```ts
await skiplane.enqueue(job, payload, { runAt: new Date("2027-01-01T00:00:00Z") });
await skiplane.enqueue(job, payload, { delayMs: 15 * 60_000 }); // uses the database clock, so app/DB clock skew doesn't matter
await skiplane.enqueue(job, payload, { priority: 100 });        // jump the line

// One INSERT for any number of jobs of one kind, with shared options:
const ids = await skiplane.enqueueMany(sendWelcomeEmail, users.map((u) => ({ userId: u.id, email: u.email })));

// One INSERT for jobs of any kinds, each with its own options, dedupeKey included:
const results = await skiplane.enqueueBatch([
  { job: sendWelcomeEmail, payload: { userId, email }, dedupeKey: `welcome:${userId}` },
  { job: "report.build", payload: { accountId }, delayMs: 60_000, priority: 10 },
]); // [{ id, deduplicated }, …] in item order
```

Ordering is `priority DESC`, then `available_at`, then `created_at`.
</details>

<details>
<summary><b>Cleanup</b></summary>

Finished jobs stay in the table, which is useful for auditing and debugging,
until you prune them. Pruning deletes in batches to avoid long locks.

```ts
await skiplane.prune({ olderThanMs: 7 * 86_400_000 });                      // completed + cancelled
await skiplane.prune({ olderThanMs: 30 * 86_400_000, statuses: ["failed"] });
```

Or let workers do it: with `retention`, every instance that has a worker
running prunes each status on its own window (by `finishedAt`) every
`intervalMs` (default 5 minutes). A status you leave out is kept forever.

```ts
const DAY = 86_400_000;
new Skiplane({ pool, jobs, retention: { completedMs: 7 * DAY, cancelledMs: 7 * DAY, failedMs: 30 * DAY } });
```

Or skip storage for high-volume jobs with `removeOnComplete: true`.
</details>

<details>
<summary><b>Observability</b></summary>

```ts
skiplane
  .on("jobCompleted", ({ job, durationMs }) => histogram.record(durationMs, { kind: job.kind }))
  .on("jobFailed", ({ job, error, willRetry }) => !willRetry && alert(job, error))
  .on("jobStalled", ({ job }) => log.warn("worker died mid-job", { id: job.id }))
  .on("error", ({ error }) => log.error(error));

setInterval(async () => {
  const m = await skiplane.metrics();
  gauge.set(m.statusCounts.queued);
  gauge.set(m.oldestQueuedAt ? Date.now() - m.oldestQueuedAt.getTime() : 0); // queue lag
}, 15_000);
```
</details>

<details>
<summary><b>Testing</b></summary>

Use a real database (the repository's `docker-compose.yml` starts one) and a
unique table per test file:

```ts
const skiplane = new Skiplane({
  pool,
  jobs: [sendWelcomeEmail],
  tableName: `jobs_${randomUUID().replaceAll("-", "").slice(0, 16)}`,
  pollIntervalMs: 20,
  backoff: () => 0,
});
```

To unit-test a handler, call `definition.handler(job, { signal })` directly.
</details>

<details>
<summary><b>Running migrations yourself (Flyway, Liquibase, deploy step)</b></summary>

Set `autoMigrate: false`. Skiplane then never changes the schema: it checks the
version in `<table>_migrations` and throws `SchemaNotMigratedError` (with
`currentVersion` and `requiredVersion`) if the database is behind. Call
`verifyMigrations()` at boot to fail fast instead of on the first enqueue:

```ts
const skiplane = new Skiplane({ pool, jobs, autoMigrate: false });
await skiplane.verifyMigrations(); // throws SchemaNotMigratedError if behind
```

Then apply migrations whichever way fits your pipeline. The `skiplane` CLI
reads `POSTGRES_URL` / `DATABASE_URL` (or `--database-url`) and takes the same
`--table` / `--migrations-table` as the constructor:

```sh
npx skiplane migrate                 # apply pending migrations (runMigrations())
npx skiplane status                  # current vs required version (--json)
npx skiplane check                   # exit 1 if any migration is pending: a CI or deploy gate
npx skiplane sql --out db/skiplane   # V1__create_jobs_table.sql, … for Flyway/Liquibase
npx skiplane sql --after 2 | psql    # print SQL, one transaction per migration
```

The same SQL is available as `migrationScripts({ tableName?, migrationsTableName?, after? })`.
Each script also records itself in `<table>_migrations`, so the runtime check
and `runMigrations()` agree with whatever tool applied it. Scripts carry no
`BEGIN`/`COMMIT`; Flyway and Liquibase wrap each in a transaction. When you
upgrade Skiplane, regenerate them: new migrations get new version numbers and
existing ones never change.
</details>

## Effect

`skiplane/effect` is a first-class integration for **Effect v4**. `effect` is
an optional peer dependency, and only this subpath imports it. It covers jobs
and workflows; schedules are declared through the Promise API for now.

```ts
import { Context, Effect, Layer, Schema } from "effect";
import * as SkiplaneEffect from "skiplane/effect";

const sendEmail = SkiplaneEffect.defineJob("email.send", {
  schema: Schema.Struct({ to: Schema.String, sendAt: Schema.Date }),
  handler: (job) =>
    Mailer.use((mailer) => mailer.send(job.payload.to, job.payload.sendAt)).pipe(
      Effect.catchTag("RateLimited", () => Effect.succeed(SkiplaneEffect.retry({ delayMs: 10_000 }))),
    ),
});

const jobs = [sendEmail] as const;
class Jobs extends Context.Service<Jobs, SkiplaneEffect.SkiplaneService<typeof jobs>>()("app/Jobs") {}

const JobsLive = SkiplaneEffect.layer(Jobs, { jobs, pool });   // Layer<Jobs, never, Mailer>
const WorkerLive = SkiplaneEffect.workerLayer(Jobs, { concurrency: 10 });

const signup = Effect.gen(function* () {
  const jobs = yield* Jobs;
  yield* jobs.enqueue(sendEmail, { to: "ada@example.com", sendAt: new Date() });
  //     ^ Effect<EnqueueResult, SkiplaneError | SchemaError, never>
});
```

| | Promise API | `skiplane/effect` |
| --- | --- | --- |
| Payload you enqueue | schema **input** (stored as is) | schema **Type**, encoded with `Schema.toCodecJson` (`Date`, `BigInt`, `Option`…) |
| Handler | `async (job, { signal })` | `(job) => Effect<…, E, R>`; `R` flows into the layer's requirements |
| Cancellation | `AbortSignal` | fiber interruption, so finalizers run |
| Typed failures | – | an `E` failure counts as a throw (backoff, retry) |
| Tracing | events, or [`skiplane/otel`](#opentelemetry) | each run is wrapped in a `skiplane.job <name>` span with id, kind and attempt |
| Lifecycle | `close()`, `stop()` | scoped: the layer owns the client, and `work()` is scoped |
| `getJob` | `Job \| null` | `Option<Job>` |

**Effect workflows.** `SkiplaneEffect.defineWorkflow` takes an Effect handler
and gives it an Effect `ctx`. Input, `output`, step values given a `schema`,
and signals given a `schema` go through `Schema.toCodecJson`, so a `Date`
stays a `Date` across replays. When a turn parks on a wait, its fiber is
interrupted: the turn's finalizers run, and `catch*` never sees the
suspension. A step whose attempts run out fails with the tagged
`WorkflowStepFailed`. Run several operations at once with
`Effect.all([...], { concurrency: "unbounded" })`.

```ts
const charge = SkiplaneEffect.defineJob("charge", {
  schema: Schema.Struct({ cents: Schema.Number }),
  output: Schema.Struct({ chargeId: Schema.String, at: Schema.Date }),
  handler: (job) => Payments.use((p) => p.charge(job.payload.cents)),
});

const checkout = SkiplaneEffect.defineWorkflow("checkout", {
  schema: Schema.Struct({ orderId: Schema.String, cents: Schema.Number }),
  handler: ({ input }, ctx) =>
    Effect.gen(function* () {
      const receipt = yield* ctx.invokeJob("charge", charge, { cents: input.cents });
      const decision = yield* ctx.race("ship", {
        shipped: (c) => c.waitForSignal("shipped", "order.shipped"),
        timeout: (c) => c.sleep("deadline", { delayMs: 2 * DAY }),
      });
      if (decision.winner === "timeout") {
        yield* ctx.step("refund", Payments.use((p) => p.refund(receipt.chargeId))).pipe(
          Effect.catchTag("WorkflowStepFailed", () => Alerts.use((a) => a.page("refund failed"))),
        );
      }
      return decision.winner;
    }),
});

const jobs = [charge] as const;
const workflows = [checkout] as const;
class App extends Context.Service<App, SkiplaneEffect.SkiplaneService<typeof jobs, typeof workflows>>()("app/App") {}
const AppLive = SkiplaneEffect.layer(App, { jobs, workflows, pool }); // requires Payments | Alerts

const program = Effect.gen(function* () {
  const app = yield* App;
  const { id } = yield* app.workflows.start(checkout, { orderId: "o_1", cents: 1999 });
  yield* app.workflows.signal(id, "order.shipped", { tracking: "1Z…" });
});
```

## OpenTelemetry

`skiplane/otel` traces enqueues, job attempts, workflow turns and steps, and
records queue metrics. `@opentelemetry/api` (1.7+) is an optional peer
dependency and only this subpath imports it. Bring your own SDK, such as
`@opentelemetry/sdk-node`; with no SDK registered every span and instrument is
a no-op.

```ts
import { NodeSDK } from "@opentelemetry/sdk-node";
import { openTelemetry } from "skiplane/otel";

new NodeSDK({ /* exporters, instrumentations */ }).start(); // before Skiplane records anything

const skiplane = new Skiplane({ pool, jobs, workflows, telemetry: openTelemetry() });
```

The trace context active when you call `enqueue`, `enqueueMany`, `enqueueBatch`,
`triggerSchedule` or `workflows.start` is stored with the job (W3C
`traceparent`, plus `baggage` if your propagator writes it). The worker that
claims the job continues that trace, so one trace reads
`POST /signup → enqueue email.send → process email.send → your fetch/pg spans`,
even when the handler runs on another machine minutes later. Handlers run with
their span active: anything you or an auto-instrumentation creates inside
nests under it.

| Span | Kind | Around |
| --- | --- | --- |
| `enqueue <kind>` | producer | `enqueue`, `enqueueMany` (one span per batch), `enqueueBatch` (one span per kind in the batch), `triggerSchedule` |
| `process <kind>` | consumer | one attempt: decoding, the handler, persisting the outcome. Each retry is a new span with the same parent. |
| `start <workflow>` | producer | `workflows.start`, and `ctx.invokeWorkflow` inside a parent workflow |
| `run <workflow>` | consumer | one turn (replay) of a workflow, until it completes, suspends or fails |
| `step <key>` / `transaction <key>` | internal | one executed attempt of `ctx.step` / `ctx.transaction`. Steps replayed from their checkpoint get no span. |

Spans carry `messaging.*` attributes, `skiplane.job.id`, `skiplane.job.attempt`,
`skiplane.workflow.id`, … and `skiplane.outcome` (`completed`, `retry`,
`failed`, `suspended`, `cancelled`, `interrupted`, `lease_lost`,
`deduplicated`). A thrown error is recorded as an exception and sets the span's
status to error. Payloads, inputs and step outputs are never recorded.

| Metric | Type | Attributes |
| --- | --- | --- |
| `skiplane.job.enqueued` | counter | `skiplane.job.kind` (deduplicated enqueues are not counted) |
| `skiplane.job.duration` | histogram, s | `skiplane.job.kind`, `skiplane.outcome`, `error.type` |
| `skiplane.job.wait` | histogram, s | `skiplane.job.kind`: from runnable to claimed, on the database clock. Your queue lag. |
| `skiplane.job.active` | up-down counter | `skiplane.job.kind`: attempts running in this process |
| `skiplane.workflow.started` | counter | `skiplane.workflow.name` |
| `skiplane.workflow.turn.duration` | histogram, s | `skiplane.workflow.name`, `skiplane.outcome`, `error.type` |
| `skiplane.workflow.turn.active` | up-down counter | `skiplane.workflow.name` |
| `skiplane.workflow.step.duration` | histogram, s | `skiplane.workflow.name`, `skiplane.workflow.step.kind`, `skiplane.outcome` (no step key: keys like `sync:${id}` would explode cardinality) |

`openTelemetry(options)`:

| Option | Default | |
| --- | --- | --- |
| `tracerProvider` | global | |
| `meterProvider` | global, looked up at the first measurement | |
| `propagator` | global | |
| `traces` | `true` | `false` records no spans and stores no trace context. |
| `metrics` | `true` | |
| `links` | `false` | Start each attempt and turn in a new trace that *links* to the enqueue span instead of being its child. Use it when retries over hours or workflows that sleep for days make single traces unwieldy. |

Telemetry needs schema version 6, which adds a nullable `trace_context` column
to the jobs and workflows tables (a catalog-only change: no rewrite, no long
lock). `autoMigrate` applies it; with `autoMigrate: false` run
`npx skiplane migrate` first. Instances without `telemetry` keep requiring
their old version, and without it Skiplane runs exactly the queries it ran
before. Jobs enqueued without a trace context (by cron ticks, by an instance
without telemetry, or before the upgrade) start a new trace when processed.

`telemetry` takes any object implementing `SkiplaneTelemetry` (exported from
`skiplane`), if you want to wire another tracing system to the same hooks.

## CLI

`npx skiplane` manages the schema (see
[Running migrations yourself](#recipes)) and lets you look at and operate on
a live queue from a terminal or a runbook, without writing SQL. It reads
`POSTGRES_URL` / `DATABASE_URL` (or `--database-url`) and takes the same
`--table` / `--migrations-table` as the constructor. Every command takes
`--json`.

```sh
npx skiplane metrics                          # counts, stalled leases and lag per job kind and workflow
npx skiplane jobs --status failed --kind email.send --limit 50
npx skiplane jobs show <id>                   # payload, lease, full last error
npx skiplane workflows --status waiting       # with what each run waits on: signal, sleep, child
npx skiplane workflows show <id>              # input, output, step journal, signals (buffered or consumed), children
npx skiplane schedules                        # next and last tick, paused or not
```

Writes are explicit and go through the same methods as your code, so they
behave identically (dedupe, NOTIFY, child cancellation):

```sh
npx skiplane jobs retry <id>... [--delay 60000]     # retry()
npx skiplane jobs cancel <id>...                    # cancel()
npx skiplane workflows cancel <id>...               # workflows.cancel()
npx skiplane workflows signal <id> plan.chosen --payload '{"plan":"pro"}' [--dedupe-key k]
npx skiplane schedules pause|resume|trigger <name>...
```

Exit codes: `0` success, `1` when a target wasn't found or wasn't in a state
the action applies to (e.g. retrying a job that isn't failed), `2` for bad
arguments.

## How it works

Jobs live in one table, `skiplane_jobs` by default. Schedules and workflows
get their own tables next to it (`<table>_schedules`, `<table>_workflows`,
`<table>_wf_steps`, `<table>_wf_signals`). Migrations create them, but an
instance that doesn't declare schedules or workflows never queries them.

```
id · kind · payload (jsonb) · status · priority · attempts · max_attempts · dedupe_key
available_at · locked_by · locked_until · started_at · finished_at · last_error · …
```

**Claiming.** A worker with *n* free slots runs one statement:
`SELECT … WHERE status = 'queued' AND kind = ANY($kinds) AND available_at <= now()
ORDER BY priority DESC, available_at FOR UPDATE SKIP LOCKED LIMIT n`, then
updates those rows to `processing`. Each claim writes a fresh random `locked_by`
token and a `locked_until` deadline. A partial index on queued rows keeps this
fast however many finished rows the table holds.

**Waking.** `enqueue` calls `pg_notify` in the same statement as the
`INSERT`, so notifications follow transaction semantics. Each `Skiplane`
instance holds one `LISTEN` connection for all its workers and wakes only the
workers that handle that kind. If the connection drops, it reconnects, and
polling covers the gap.

**Leases.** While handlers run, a worker renews every lease it holds in one
`UPDATE` every `leaseMs / 3`. If a process dies, its leases expire, and the
reaper in any surviving worker returns those jobs to `queued` (or `failed` when
they're out of attempts) and emits `jobStalled`.

**Fencing.** Every write a worker makes (complete, retry, fail, renew) is
conditioned on its `locked_by` token. A worker that was paused long enough to
lose its lease (a GC pause, a network partition) can't overwrite the new
owner's result. Its `signal` is aborted with `LeaseLostError`, and the stale
result is discarded.

**Delivery** is therefore **at-least-once**. A job can run more than once (for
example, if the process dies after the side effect but before the commit), so
write idempotent handlers, using `job.id` as the idempotency key where it helps.

**Schedules** are rows in `<table>_schedules`, each holding the next tick
not yet enqueued (`next_run_at`). Workers lock due rows
`FOR UPDATE SKIP LOCKED`, insert their jobs, and advance `next_run_at`, all in
one transaction, so a tick is enqueued once however many processes run. "Due"
is judged by the database clock, and a worker sleeps until the next tick
(re-checking at least every minute).

**Workflows** are claimed, leased, heartbeated and fenced exactly like jobs,
from their own table, by the same worker loop. A turn replays the handler from
the top with the step journal loaded in one query: finished steps return their
stored result, and the first unfinished one runs and commits its checkpoint
under the turn's lease. When the handler reaches a sleep, a signal it hasn't
received yet or an unfinished child, the run is parked as `waiting` with a
wake-up time and the worker slot is freed. A sleep deadline, a signal, or a
child finishing re-queues it, through the same `NOTIFY` connection. A child job started by `ctx.invokeJob` carries its parent's id;
the worker that finishes it resolves the parent's step and wakes the parent in
the same transaction (job row lock first, then the workflow's). Children
finished any other way (reaped after a crash, cancelled, or settled by a
pre-2.7 worker) are picked up by a periodic sweep of waiting job steps. Jobs
without a parent keep the batched settle path, unchanged.

**Migrations** are versioned in `<table>_migrations` and serialized across
processes with an advisory lock. Several replicas can boot at the same time.
With `autoMigrate: false` the schema is only read; see
[Running migrations yourself](#recipes).

## API reference

### `new Skiplane(options)`

| Option | Default | |
| --- | --- | --- |
| `jobs` | `[]` | Job definitions or contracts (`defineJob` without `handler`); names must be unique. |
| `workflows` | `[]` | Workflow definitions; see [Durable workflows](#durable-workflows). |
| `schedules` | `[]` | Cron schedules: `{ name, job, cron, payload?, timezone?, catchUp?, overlap?, priority?, maxAttempts? }`, or `{ name, workflow, input?, cron, … }` to start a workflow. See [Cron schedules](#cron-schedules). |
| `pool` | – | Your `pg.Pool`. Skiplane never ends a pool you pass in. |
| `connectionString` | `$POSTGRES_URL` ?? `$DATABASE_URL` | Used when `pool` is omitted. `close()` ends that pool. |
| `tableName` | `"skiplane_jobs"` | A valid SQL identifier of at most 63 characters. |
| `migrationsTableName` | `` `${tableName}_migrations` `` | |
| `autoMigrate` | `true` | If `false`, Skiplane never changes the schema; calls verify the version and throw `SchemaNotMigratedError`. See [Running migrations yourself](#recipes). |
| `defaultMaxAttempts` | `5` | |
| `backoff` | `exponentialBackoff()` | Retry delay for thrown errors: `(attempt) => ms`. |
| `leaseMs` | `30_000` | Visibility timeout. Renewed every `leaseMs / 3`. |
| `pollIntervalMs` | `1_000` | Fallback wake-up. New jobs are normally picked up through `NOTIFY`. |
| `listen` | `true` | Uses one pool connection while workers run. See the [FAQ](#faq) about PgBouncer. |
| `telemetry` | – | `openTelemetry()` from `skiplane/otel`. Needs schema version 6. See [OpenTelemetry](#opentelemetry). |
| `retention` | off | `{ completedMs?, failedMs?, cancelledMs?, intervalMs? }`: prune finished jobs while a worker runs. See [Cleanup](#recipes). |

### Methods

| Method | Returns | |
| --- | --- | --- |
| `enqueue(job \| name, payload, options?)` | `{ id, deduplicated }` | Options: `runAt`, `delayMs`, `priority`, `maxAttempts`, `dedupeKey`, `client`. |
| `enqueueMany(job \| name, payloads, options?)` | `string[]` | One `INSERT`. Same options except `dedupeKey`. |
| `enqueueBatch(items, { client? }?)` | `{ id, deduplicated }[]` | One `INSERT` across kinds. Each item is `{ job, payload, ...options }` with every `enqueue` option but `client`. |
| `work(options?)` | `Worker` | Runs the registered kinds that have a handler. Options: `kinds`, `workflows`, `concurrency` (default 1, shared by jobs and workflows), `pollIntervalMs`, `signal`. |
| `workflows` | `WorkflowClient` | `start`, `signal`, `get`, `waitForResult`, `cancel`, `prune`, `metrics`. See [Durable workflows](#durable-workflows). |
| `getJob(id)` | `Job \| null` | Returns `null` for missing rows or unregistered kinds. Payload decoded with the kind's schema, `output` for kinds with an `output` schema and for workflow children. |
| `cancel(id)` | `boolean` | `queued` becomes `cancelled`. A workflow waiting on it with `ctx.invokeJob` gets a `WorkflowStepError`. |
| `requeue(id, { runAt?, delayMs? }?)` | `boolean` | `failed`/`cancelled` becomes `queued`, with attempts reset. `retry(id)` is a deprecated alias, removed in 3.0. |
| `prune({ olderThanMs, statuses?, kind?, batchSize? })` | `number` | Statuses default to `completed` and `cancelled`. |
| `metrics(kind?)` | `QueueMetrics` | Counts by status, `stalled`, `oldestQueuedAt`. One query. |
| `listSchedules()` | `ScheduleInfo[]` | Every row in the schedules table, with `nextRunAt`, `lastRunAt`, `paused` and `declared`. |
| `pauseSchedule(name)` / `resumeSchedule(name)` | `boolean` | Applies to all processes. Resuming continues from the next tick after now. |
| `triggerSchedule(name, { client? }?)` | `{ id, deduplicated } \| null` | Enqueues a run (or starts the workflow) now. It respects `overlap` and doesn't move the schedule. |
| `removeSchedule(name)` | `boolean` | Deletes the row. A schedule that is still declared comes back when its instance next starts. |
| `on / once / off(event, listener)` | `this` | See events below. |
| `runMigrations()` | `void` | Idempotent. |
| `migrationStatus()` | `MigrationStatus` | `{ currentVersion, requiredVersion, pending, upToDate }`. Read-only. |
| `verifyMigrations()` | `void` | Throws `SchemaNotMigratedError` if the schema is behind. Read-only. |
| `close()` | `void` | Stops workers, the `LISTEN` connection and an owned pool. Also `await using`. Every other method rejects afterwards. |

`Worker`: `stop({ timeoutMs? }?)`, `activeJobs`, `[Symbol.asyncDispose]`.
Helpers: `retry()`, `fail()`, `exponentialBackoff({ baseMs, maxMs, jitter })`.

### Events

| Event | Payload | When |
| --- | --- | --- |
| `jobStarted` | `{ job }` | The handler is about to run. |
| `jobCompleted` | `{ job, durationMs }` | The handler resolved and the result was stored (`job.output` for kinds with an `output` schema). |
| `jobFailed` | `{ job, error, willRetry, payloadDecoded }` | A throw, a timeout, `fail()`, an invalid payload or a stall with no attempts left. When `payloadDecoded` is `false` (the stored payload failed the schema), `job.payload` is the raw JSON and typed `unknown`. |
| `jobRetried` | `{ job, delayMs, reason }` | A `retry()` result, or a job handed back on shutdown. |
| `scheduleTicked` | `{ schedule, target, kind, scheduledFor, jobId }` | A schedule's tick was enqueued (`target: "job"`) or started a workflow (`target: "workflow"`, `jobId` is the workflow id); `jobId` is `null` when `overlap: "skip"` skipped it. |
| `jobStalled` | `{ job, willRetry }` | The reaper recovered a job whose lease expired. `job` is the stored row, so `job.payload` is undecoded (`unknown`). |
| `error` | `{ error }` | A database error, a lost lease, or a listener that threw. |

Listeners can't break workers: an exception in a listener is routed to
`error` and never changes a job's state, and an `error` event with no listener
is ignored rather than crashing the process.

### Errors

| Class | Meaning |
| --- | --- |
| `PayloadValidationError` | The payload failed the job's schema (`.issues` has the details). |
| `JobTimeoutError` | `timeoutMs` elapsed (the `signal.reason`, also recorded in `lastError`). |
| `LeaseLostError` | Another worker owns the job now; the result was discarded. |
| `StalledJobError` | The job's lease expired before it finished. |
| `JobFailedError` | The handler returned `fail(reason)`. |
| `DuplicateJobError` | An insert conflicted and no active duplicate could be found. |
| `WorkflowStepError` | A workflow step (or child workflow) failed for good (`.stepKey`, `.attempts`). |
| `WorkflowCancelledError` | The `ctx.signal` reason when a running workflow is cancelled. |
| `DuplicateStepKeyError` | Two `ctx` calls in one run used the same key. |
| `WorkflowNotFoundError` | `workflows.signal` to an id that doesn't exist. |
| `StepOutputError` | A step result or signal payload isn't JSON-serializable or exceeds 256 KB. |
| `SchemaNotMigratedError` | `autoMigrate: false` and the schema is behind (`.currentVersion`, `.requiredVersion`). |

## Production checklist

- **Make handlers idempotent.** Delivery is at-least-once.
- **Pass `signal`** to `fetch`, database calls and SDKs so shutdowns and
  timeouts are prompt.
- **Set `timeoutMs`** for anything that calls the network.
- **Handle `SIGTERM`** with `await worker.stop()`. Interrupted jobs are handed
  back without using an attempt.
- **Size the pool:** `concurrency` plus 1 for `LISTEN` plus your app's own
  usage. Handlers that use the same pool share it.
- **Set `retention`** (or schedule `prune()`) if you keep completed jobs.
- **Alert on `jobFailed` with `willRetry: false`, and on queue lag**
  (`metrics().oldestQueuedAt`, or the `skiplane.job.wait` histogram with
  [OpenTelemetry](#opentelemetry)).
- **Keep `leaseMs`** comfortably above your worst event-loop stall; the
  default of 30 s is generous.
- With `autoMigrate: false`, apply migrations (`npx skiplane migrate`, or
  the SQL from `npx skiplane sql`) before starting new versions, and call
  `verifyMigrations()` at boot.

## Upgrading from 1.x

1. **Stop every 1.x worker**, then deploy 2.x (or run `runMigrations()`).
   Migration 3 renames `queue_name` to `kind`; adds `priority`, `dedupe_key`
   and `locked_by`; rebuilds the indexes; and marks jobs left `processing` by
   1.x for immediate recovery.
2. Define a job for each old queue name to drain existing rows:
   `defineJob("default", { handler })`.
3. Translate the API:

| 1.x | 2.x |
| --- | --- |
| `new JobQueue<T>({ queueName })` | `defineJob(name, …)` + `new Skiplane({ jobs })` |
| `queue.enqueue(payload, { queueName, id })` → `string` | `skiplane.enqueue(job, payload, { dedupeKey })` → `{ id, deduplicated }` |
| `queue.start(handler, opts)` → `controller.stop()` | `skiplane.work(opts)` → `worker.stop()` |
| `retryBackoff` | `backoff` (global or per job), jittered by default |
| `getMetrics(queueName)` | `metrics(kind)`, which adds `cancelled` and `stalled` |
| `destroy()` | `close()` |
| events `jobReserved`, `idle` | removed; use `jobStarted` and `metrics()` |
| `pollIntervalMs` 200 | 1000, plus `LISTEN/NOTIFY` |

## FAQ

<details>
<summary><b>Does it work with PgBouncer?</b></summary>

In **session** mode, yes. In **transaction** mode, `LISTEN` doesn't work, so
set `listen: false`. Workers then rely on `pollIntervalMs`, which you may want
to lower. Claims, leases and transactional enqueue all work in either mode.
</details>

<details>
<summary><b>How many jobs per second can it do?</b></summary>

On a 4 vCPU VM with Postgres 16 on the same box, two worker processes drain
about 25,000 no-op jobs per second, pick up new jobs in under a millisecond
at p50, and `enqueueMany()` inserts about 95,000 jobs per second. Single
`enqueue()` calls are bound by commit latency (about 3,800 per second with 32
in flight). The numbers and the harness are in [`bench/`](./bench/README.md);
run it against your own setup, because payload size, handler latency and
your Postgres matter more than anything here.

Each worker wake-up costs one claim statement for up to `concurrency` jobs,
and finished jobs are settled in batches. Keep `concurrency` matched to your
pool size and run more processes to scale out; `SKIP LOCKED` keeps them from
contending.
</details>

<details>
<summary><b>Can I use multiple queues or tables?</b></summary>

Use `kind` and `work({ kinds })` to separate workloads within one table. Use
separate `tableName`s for hard isolation (separate indexes, separate
`NOTIFY` channels, separate retention).
</details>

<details>
<summary><b>How do I see or edit jobs?</b></summary>

From a terminal, `npx skiplane jobs`, `jobs show <id>`, `workflows show <id>`
and `metrics` (see [CLI](#cli)). From code, `getJob`, `cancel`, `requeue`,
`metrics`, `listSchedules()` and `workflows.get(id)` (which includes the step
journal). They're plain tables, so SQL works too. There's no bundled web
dashboard; see [Scope](#scope).
</details>

<details>
<summary><b>Isn't a queue, a scheduler and a workflow engine in one package too much?</b></summary>

It would be if they were three engines. They're one design: jobs and
workflows are claimed, leased, heartbeated and fenced the same way, by the
same worker loop and the same `LISTEN` connection, and a schedule is just a
row that enqueues jobs. You pay for what you declare: an instance without
`schedules` or `workflows` never queries their tables, with
`autoMigrate: false` it doesn't even require them, and the job hot path is the
same code either way. What Skiplane won't grow into is
listed under [Scope](#scope).
</details>

<details>
<summary><b>Why not BullMQ, pg-boss, graphile-worker or DBOS?</b></summary>

They're all good choices; see [Other Postgres-native options](#other-postgres-native-options).
BullMQ is the pick if you already run Redis and want its ecosystem. Skiplane
is for teams that want background work in their own Postgres, committed in
their own transactions, typed from definition to handler, in a codebase small
enough to read in an afternoon.
</details>

## Contributing

```bash
npm install
docker compose up -d db
npm run build && npm run typecheck && npm run lint && npm test
```

Tests run against a real Postgres (`DATABASE_URL`, `POSTGRES_URL`, or
`postgres://postgres:postgres@localhost:5432/skiplane`), each test in its own
table. Compile-time API guarantees are tested with `expectTypeOf` and
`@ts-expect-error`, and `npm run typecheck` checks them.

## License

[MIT](./LICENSE)
