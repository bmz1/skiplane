# Skiplane v2 API proposal

Status: proposal. Everything in v1.x on this branch is non-breaking. This doc
covers the changes that would need a major version.

## 1. One queue, many typed job kinds

Today `JobQueue<TPayload>` has one payload type, but `queueName` can be
overridden per job and per worker. That lets you enqueue `Email` onto a queue
whose workers expect `Report`, and the types won't catch it. Most apps end up
with one `JobQueue` instance per job type, each running its own pollers.

Instead, define jobs once and route them by name:

```ts
import { defineJob, Skiplane } from "skiplane";
import * as z from "zod";

const sendEmail = defineJob("email.send", {
  schema: z.object({ to: z.email(), subject: z.string() }),
  maxAttempts: 5,
  backoff: { type: "exponential", baseMs: 1_000, maxMs: 60_000, jitter: true },
  handler: async ({ payload, signal }) => mailer.send(payload, { signal }),
});

const buildReport = defineJob("report.build", {
  schema: z.object({ accountId: z.uuid() }),
  timeoutMs: 5 * 60_000,
  handler: async ({ payload }) => reports.build(payload.accountId),
});

const skiplane = new Skiplane({ pool, jobs: [sendEmail, buildReport] });

await skiplane.enqueue(sendEmail, { to: "a@b.c", subject: "hi" });  // typed via the definition
await skiplane.enqueue("report.build", { accountId });              // typed via the name map
await using worker = skiplane.work({ concurrency: 10 });             // one poller for all kinds
```

- Add a `kind TEXT` column. The claim query filters
  `kind = ANY($registeredKinds)`, so a worker never claims a job it has no
  handler for. That makes rolling deploys that add a new kind safe.
- The registry gives you `skiplane.enqueue<K extends keyof Jobs>(k, Input<Jobs[K]>)`.

## 2. Handler result, not just throw

```ts
handler: async ({ payload }) => {
  if (rateLimited) return retry({ inMs: 30_000 });   // no attempt burned
  if (invalid)     return fail("bad account");        // permanent, no retries
  // returning void means complete
}
```

Today the only signal a handler has is "throw", which always burns an attempt
and always retries. Explicit results make 429s and validation errors cheap.

## 3. Enqueue options that matter in production

| Option             | Why |
| ------------------ | --- |
| `dedupeKey`        | `ON CONFLICT (kind, dedupe_key) WHERE status IN ('queued','processing') DO NOTHING`. Returns the existing id instead of throwing like `id` collisions do today. |
| `priority`         | `ORDER BY priority DESC, available_at`. Needs the index extended. |
| `enqueueMany`      | One `INSERT ... SELECT FROM unnest(...)` round trip. |
| `runAt` / `delayMs`| Accept a delay too, which avoids clock skew between app and DB. |

## 4. Lower latency, fewer polls

- `LISTEN skiplane_<table>` plus `pg_notify` in the enqueue statement (or a
  trigger). Workers wake immediately and fall back to polling. This needs a
  dedicated non-pooled `Client`; document it for PgBouncer users (transaction
  mode breaks LISTEN).
- Claim `LIMIT n` (batch) with one poller per process feeding `concurrency`
  slots, instead of `concurrency` independent pollers each hitting the DB every
  `pollIntervalMs`.

## 5. Retention and ops

- `skiplane.prune({ completedOlderThan: "7d", failedOlderThan: "30d" })`, or
  `removeOnComplete` per job definition. Today the table grows forever.
- `skiplane.retry(id)` / `cancel(id)` and a `cancelled` status.
- `getMetrics` in a single query, plus `processing` jobs with expired leases
  (stalled count).

## 6. Effect integration: an optional adapter, not a core dependency

Measured on this branch (esbuild, minified, gzip):

| Bundle                                              | gzip     |
| --------------------------------------------------- | -------- |
| skiplane core (everything, `pg` external)            | ~3.4 KB  |
| minimal Effect 4.2 program (gen + retry/Schedule + sleep) | ~43 KB |
| Effect Schema struct + `toStandardSchemaV1`         | ~104 KB  |

Rewriting the core in Effect would make it about 13x larger and force every
consumer to take an `effect` dependency. It would also change the public API
style for users who just want `await queue.enqueue()`. The concurrency here is
a small polling loop that Promises plus `AbortSignal` handle fine now that
cancellation is wired through.

What Effect users actually want is already possible: Effect Schema works through
the Standard Schema `schema` option (covered by a test). If there is demand, ship
a thin `skiplane/effect` subpath export with `effect` as an optional
`peerDependency`:

```ts
// sketch: not implemented or type-checked
export class Skiplane extends Context.Service<Skiplane, { enqueue: ...; work: ... }>()("Skiplane") {}
export const layer = (opts) => Layer.scoped(Skiplane, Effect.acquireRelease(make(opts), (q) => Effect.promise(() => q.destroy())));
export const handler = <A, E, R>(f: (job: Job<A>) => Effect.Effect<void, E, R>) =>
  (job, { signal }) => Effect.runPromise(f(job).pipe(Effect.provide(runtime)), { signal });
```

Revisit a full Effect core only if the library grows into a workflow engine
(fan-out, child jobs, durable steps), where structured concurrency and typed
errors start to pay for themselves.
