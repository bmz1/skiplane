# Skiplane

A small, typed job queue for Node.js backed by PostgreSQL. Workers claim jobs
with `FOR UPDATE SKIP LOCKED`, wake up instantly through `LISTEN/NOTIFY`, and
recover from crashed workers with leases. There are no extra services to run:
point it at a database you already have.

- **Typed job registry**: `defineJob` once; `enqueue` checks the payload for that
  kind at compile time, and the handler gets the decoded type.
- **Any schema library** via [Standard Schema](https://standardschema.dev): Zod,
  Valibot, ArkType, Effect Schema. Optional, and adds no dependency.
- **Explicit outcomes**: return `retry()` (doesn't use an attempt) or `fail()`
  (permanent); thrown errors back off and retry.
- **At-least-once delivery** with heartbeated leases, a stalled-job reaper and
  fenced writes.
- **Production knobs**: priorities, dedupe keys, batch enqueue, delays on the DB
  clock, per-kind timeouts, transactional enqueue (outbox), cancel/retry/prune
  and metrics.

## Installation

```bash
npm install skiplane
```

Requires Node.js `>= 22.12` and PostgreSQL `>= 13`. ESM only.

## Quick start

```ts
import { defineJob, type Job, retry, Skiplane } from "skiplane";
import * as z from "zod";

const sendEmail = defineJob("email.send", {
  schema: z.object({ to: z.email(), subject: z.string() }),
  maxAttempts: 5,
  timeoutMs: 30_000,
  handler: async (job, { signal }) => {
    const res = await fetch(MAILER_URL, { method: "POST", body: JSON.stringify(job.payload), signal });
    if (res.status === 429) return retry({ delayMs: 10_000, reason: "rate limited" });
    if (!res.ok) throw new Error(`mailer ${res.status}`);
  },
});

const buildReport = defineJob("report.build", {
  priority: -1,
  handler: async (job: Job<{ accountId: string }>) => { /* ... */ },
});

const skiplane = new Skiplane({ connectionString: process.env.DATABASE_URL, jobs: [sendEmail, buildReport] });

await skiplane.enqueue(sendEmail, { to: "a@b.c", subject: "hi" });  // by definition
await skiplane.enqueue("report.build", { accountId: "acc_1" });      // or by name, typed either way

const worker = skiplane.work({ concurrency: 10 });
// ...
await worker.stop();      // or: await using worker = skiplane.work()
await skiplane.close();
```

Run it with `npm run example:basic`; see `examples/basic/index.ts`.

## Defining jobs

```ts
defineJob(name, {
  schema?,           // Standard Schema; enqueue takes its input type, handler gets its output type
  handler,           // (job, { signal }) => void | retry(...) | fail(...)
  maxAttempts?,      // default: SkiplaneOptions.defaultMaxAttempts (5)
  backoff?,          // (attempt) => ms; default: SkiplaneOptions.backoff
  timeoutMs?,        // aborts ctx.signal with JobTimeoutError
  priority?,         // default priority for this kind (higher runs first)
  removeOnComplete?, // delete the row instead of keeping it as `completed`
});
```

Without a `schema`, annotate the handler's `job` parameter (`Job<Payload>`)
and that type is used for `enqueue`.

### Handler outcomes

| Handler does                     | Result |
| -------------------------------- | ------ |
| returns / resolves               | `completed` (or deleted with `removeOnComplete`) |
| `return retry({ delayMs, reason })` | re-queued; **doesn't use an attempt** (`countAttempt: true` to use one) |
| `return fail(reason)`            | `failed` now, remaining attempts skipped |
| throws                           | re-queued after `backoff(attempt)`, `failed` after `maxAttempts` |
| throws because `stop()` aborted it | re-queued immediately, attempt not used |
| payload fails the schema         | `failed` now (it can never succeed) |

`ctx.signal` is aborted on `stop()`, on `timeoutMs`, or when the worker lost
the lease. `signal.reason` tells you which: an `AbortError`,
`JobTimeoutError` or `LeaseLostError`.

### Schemas

```ts
import { Schema } from "effect";

const reminder = defineJob("reminder", {
  schema: Schema.toStandardSchemaV1(Schema.Struct({ userId: Schema.String, at: Schema.DateFromString })),
  handler: async (job) => schedule(job.payload.at),   // at: Date
});
await skiplane.enqueue(reminder, { userId: "u1", at: "2026-12-24T18:00:00Z" }); // at: string
```

Payloads are validated at `enqueue` (a `PayloadValidationError` is thrown at
the call site) and the *input* is stored as JSON, so the schema input must be
JSON-serializable. Workers and `getJob` decode it with the same schema.

## Effect integration (`skiplane/effect`)

Install `effect@^4` alongside skiplane. It's an optional peer dependency, and
only this subpath imports it, so the core package stays dependency-free.

```ts
import { Context, Effect, Layer, Schema } from "effect";
import * as SkiplaneEffect from "skiplane/effect";

const sendEmail = SkiplaneEffect.defineJob("email.send", {
  schema: Schema.Struct({ to: Schema.String, sendAt: Schema.Date }), // any schema; stored via Schema.toCodecJson
  handler: (job) =>
    Mailer.use((m) => m.send(job.payload.to, job.payload.sendAt)).pipe(
      Effect.catchTag("RateLimited", () => Effect.succeed(SkiplaneEffect.retry({ delayMs: 10_000 }))),
    ),
});

const jobs = [sendEmail] as const;
class Jobs extends Context.Service<Jobs, SkiplaneEffect.SkiplaneService<typeof jobs>>()("app/Jobs") {}

const JobsLive = SkiplaneEffect.layer(Jobs, { jobs, pool });        // Layer<Jobs, never, Mailer>
const WorkerLive = SkiplaneEffect.workerLayer(Jobs, { concurrency: 10 });

const program = Effect.gen(function* () {
  const jobs = yield* Jobs;
  yield* jobs.enqueue(sendEmail, { to: "a@b.c", sendAt: new Date() }); // Effect<EnqueueResult, SkiplaneError | SchemaError>
});
```

- **Payloads use the schema's decoded `Type`.** `enqueue` takes a `Date` and
  encodes it to JSON; the handler gets a `Date` back.
- **Handler requirements flow into the layer.** If a handler needs `Mailer`,
  the layer requires `Mailer`.
- **Cancellation is interruption.** `stop()`, `timeoutMs` and a lost lease all
  interrupt the handler's fiber, so finalizers run.
- **Failures and outcomes:** a typed failure counts as a thrown error and
  retries with backoff. Handlers can also return `retry()` or `fail()`.
- **Tracing:** each run is wrapped in a `skiplane.job <name>` span (kind
  `consumer`) with the job id, kind and attempt as attributes.
- **Idiomatic return types:** `getJob` returns an `Option`, and `work()` is
  scoped, so the worker stops when the scope closes. `client` exposes the
  promise API (for example `client.on(...)` for events).

## Options

### `new Skiplane(options)`

| Option               | Default                   | Notes |
| -------------------- | ------------------------- | ----- |
| `jobs`               | (required)                | Job definitions; names must be unique. |
| `connectionString`   | env `POSTGRES_URL` / `DATABASE_URL` | Or pass `pool`. |
| `pool`               |                           | Your `pg.Pool`. Not ended by `close()`. |
| `tableName`          | `skiplane_jobs`           | Valid SQL identifier, at most 63 characters. |
| `migrationsTableName`| `${tableName}_migrations` | |
| `autoMigrate`        | `true`                    | `false`: call `runMigrations()` in your deploy step. |
| `defaultMaxAttempts` | `5`                       | |
| `backoff`            | `exponentialBackoff()`    | 1s base, 60s cap, equal jitter. |
| `leaseMs`            | `30000`                   | Visibility timeout, renewed every `leaseMs/3`. |
| `pollIntervalMs`     | `1000`                    | Fallback when no notification arrives. |
| `listen`             | `true`                    | LISTEN/NOTIFY wake-ups. Disable behind PgBouncer in transaction mode. |

### `enqueue(job, payload, options)` → `{ id, deduplicated }`

| Option      | Notes |
| ----------- | ----- |
| `runAt`     | Absolute `Date`. |
| `delayMs`   | Relative to the database clock (no app/DB clock skew). |
| `priority`  | Overrides the job's default. |
| `maxAttempts` | Overrides the job's default. |
| `dedupeKey` | While a job with the same kind and key is queued or processing, returns its id with `deduplicated: true`. |
| `client`    | A `PoolClient` in your transaction: the job and its NOTIFY exist only if you commit. |

`enqueueMany(job, payloads, options)` inserts many jobs of one kind in a single
statement and returns their ids.

### `work(options)` → `Worker`

| Option           | Default         | Notes |
| ---------------- | --------------- | ----- |
| `kinds`          | all registered  | Only these kinds are claimed, so it's safe to deploy new kinds gradually. |
| `concurrency`    | `1`             | One poller fills this many slots, with batched claims. |
| `pollIntervalMs` | instance option | |
| `signal`         |                 | Aborting it equals `worker.stop()`. |

You can call `work()` more than once, for example a separate worker with
`concurrency: 1` for `["report.build"]`.

## Delivery guarantees

Delivery is **at-least-once**; write idempotent handlers. Each claim writes a
fresh lease token and `locked_until`. Workers renew all their leases in one
statement every `leaseMs/3`. If a worker dies, any worker's reaper re-queues the
job once the lease expires (or fails it if attempts are used up) and emits
`jobStalled`. Every state change is conditioned on the lease token, so a worker
that lost its lease can't overwrite the new owner's result: its `signal` is
aborted and a `LeaseLostError` is emitted on `error`.

## Operations

```ts
await skiplane.getJob(id);                       // typed union by kind, payload decoded
await skiplane.cancel(id);                       // queued → cancelled
await skiplane.retry(id, { delayMs: 0 });        // failed/cancelled → queued, attempts reset
await skiplane.prune({ olderThanMs: 7 * 86_400_000, statuses: ["completed", "cancelled"] });
await skiplane.metrics("email.send");           // counts by status, stalled, oldestQueuedAt
```

## Events

`skiplane.on(event, listener)` (also `once` and `off`). `job` is typed as a union
discriminated by `kind`.

| Event          | Payload                       |
| -------------- | ----------------------------- |
| `jobStarted`   | `{ job }`                     |
| `jobCompleted` | `{ job, durationMs }`         |
| `jobFailed`    | `{ job, error, willRetry }`   |
| `jobRetried`   | `{ job, delayMs, reason }`: `retry()` result or shutdown hand-back |
| `jobStalled`   | `{ job, willRetry }`: reaped after lease expiry |
| `error`        | `{ error }`: DB errors, lost leases, listener exceptions |

Listener exceptions never affect job state, and `error` with no listener never
crashes a worker.

## Migrations

Migrations are tracked in `<tableName>_migrations` and serialized across
processes with an advisory lock. With `autoMigrate: false`, the other methods
check the migrations table, so a separate deploy process can run them.

## Upgrading from 1.x

1. **Stop all 1.x workers**, then run `runMigrations()` (or start 2.x with
   `autoMigrate`). Migration 3 renames `queue_name` to `kind`, adds `priority`,
   `dedupe_key` and `locked_by` plus new indexes, and marks jobs left
   `processing` by 1.x for immediate re-queueing.
2. `new JobQueue<T>({ queueName })` + `queue.start(handler)` becomes
   `defineJob(queueName, { handler })` + `new Skiplane({ jobs })` + `skiplane.work()`.
   Use your old queue names as job names to drain existing rows.
3. API changes:

| 1.x | 2.x |
| --- | --- |
| `queue.enqueue(payload, { queueName, id })` → `string` | `skiplane.enqueue(job, payload, { dedupeKey })` → `{ id, deduplicated }` |
| `queue.start(handler, opts)` / `controller.stop()` | `skiplane.work(opts)` / `worker.stop()` (also `await using`) |
| `retryBackoff` | `backoff` (and per job), jittered by default |
| `queue.getMetrics(queueName)` | `skiplane.metrics(kind)` (adds `cancelled` and `stalled`) |
| `queue.destroy()` | `skiplane.close()` |
| `queue.runMigrations()` | `skiplane.runMigrations()` |
| events `jobReserved`, `idle` | removed (`jobStarted`; use `metrics()` for idleness) |
| `pollIntervalMs` default 200 | default 1000, with LISTEN/NOTIFY for immediate pickup |

## Development

```bash
npm install
docker compose up -d db
npm run build && npm run typecheck && npm run lint && npm test
```

Tests run against a real Postgres (`DATABASE_URL` or `POSTGRES_URL`, defaulting
to `postgres://postgres:postgres@localhost:5432/skiplane`), each in its own
table. `tests/skiplane.test.ts` also contains compile-time type tests checked
by `npm run typecheck`.

## License

MIT © 2024-present. See `LICENSE`.
