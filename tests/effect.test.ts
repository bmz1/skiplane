import { Context, Data, Effect, Layer, Option, Schema } from "effect";
import { describe, expect, expectTypeOf, it } from "vitest";

import * as SkiplaneEffect from "../src/effect.js";
import { JobTimeoutError } from "../src/index.js";
import { tableName, wait, waitFor } from "./helpers.js";
import { testPool } from "./setup.js";

// A user-land service the handler depends on.
class Mailer extends Context.Service<
  Mailer,
  { readonly send: (to: string, at: Date) => Effect.Effect<void> }
>()("test/Mailer") {}

class RateLimited extends Data.TaggedError("RateLimited")<{
  retryInMs: number;
}> {}

const Email = Schema.Struct({ to: Schema.String, sendAt: Schema.Date });

function layerFor<const J extends readonly SkiplaneEffect.AnyEffectJob[], I>(
  tag: Context.Key<I, SkiplaneEffect.SkiplaneService<J>>,
  jobs: J,
) {
  return SkiplaneEffect.layer(tag, {
    jobs,
    pool: testPool,
    tableName: tableName(),
    pollIntervalMs: 20,
    backoff: () => 10,
  });
}

describe("skiplane/effect", () => {
  it("types: enqueue takes the decoded type, layer requires the handlers' services", () => {
    const sendEmail = SkiplaneEffect.defineJob("email.send", {
      schema: Email,
      handler: (job) =>
        Mailer.use((m) => m.send(job.payload.to, job.payload.sendAt)),
    });
    expectTypeOf<SkiplaneEffect.PayloadOf<typeof sendEmail>>().toEqualTypeOf<{
      readonly to: string;
      readonly sendAt: Date;
    }>();
    const jobList = [sendEmail] as const;
    class Jobs extends Context.Service<
      Jobs,
      SkiplaneEffect.SkiplaneService<typeof jobList>
    >()("test/Jobs") {}
    const live = layerFor(Jobs, jobList);
    expectTypeOf(live).toEqualTypeOf<Layer.Layer<Jobs, never, Mailer>>();

    const program = Effect.gen(function* () {
      const jobs = yield* Jobs;
      yield* jobs.enqueue(sendEmail, { to: "a@b.c", sendAt: new Date() });
      yield* jobs.enqueue("email.send", { to: "a@b.c", sendAt: new Date() });
      // @ts-expect-error string where the schema's Type is Date
      yield* jobs.enqueue("email.send", { to: "a@b.c", sendAt: "2026-01-01" });
      // @ts-expect-error unknown kind
      yield* jobs.enqueue("nope", {});
    });
    expectTypeOf(program).toEqualTypeOf<
      Effect.Effect<
        void,
        SkiplaneEffect.SkiplaneError | Schema.SchemaError,
        Jobs
      >
    >();

    const checkClientEnqueue = Effect.gen(function* () {
      const jobs = yield* Jobs;
      // The promise client stores payloads as given: it takes encoded JSON.
      yield* Effect.promise(() =>
        jobs.client.enqueue("email.send", {
          to: "a@b.c",
          sendAt: "2026-01-01T00:00:00.000Z",
        }),
      );
      yield* Effect.promise(() =>
        // @ts-expect-error a Date is not JSON; use the service's enqueue
        jobs.client.enqueue("email.send", { to: "a@b.c", sendAt: new Date() }),
      );
    });
    void checkClientEnqueue;

    const checkClientEvents = Effect.gen(function* () {
      const jobs = yield* Jobs;
      jobs.client.on("jobCompleted", ({ job }) => {
        expectTypeOf(job.kind).toEqualTypeOf<"email.send">();
        expectTypeOf(job.payload).toEqualTypeOf<{
          readonly to: string;
          readonly sendAt: Date;
        }>();
      });
    });
    void checkClientEvents;
  });

  it("runs Effect handlers with captured services, encoding Date through JSON", async () => {
    const sent: { to: string; at: Date; span: string }[] = [];
    const sendEmail = SkiplaneEffect.defineJob("email.send", {
      schema: Email,
      handler: (job) =>
        Effect.gen(function* () {
          const mailer = yield* Mailer;
          yield* mailer.send(job.payload.to, job.payload.sendAt);
          const span = yield* Effect.currentSpan.pipe(Effect.orDie);
          const last = sent.at(-1);
          if (last) {
            last.span = span.name;
          }
        }),
    });
    const MailerLive = Layer.succeed(Mailer, {
      send: (to, at) => Effect.sync(() => void sent.push({ to, at, span: "" })),
    });
    const jobList = [sendEmail] as const;
    class Jobs extends Context.Service<
      Jobs,
      SkiplaneEffect.SkiplaneService<typeof jobList>
    >()("test/Jobs") {}
    const live = layerFor(Jobs, jobList);

    const at = new Date("2026-12-24T18:00:00.000Z");
    const stored = await Effect.gen(function* () {
      const jobs = yield* Jobs;
      yield* jobs.work({ concurrency: 2 });
      const { id } = yield* jobs.enqueue(sendEmail, {
        to: "a@b.c",
        sendAt: at,
      });
      yield* Effect.promise(() => waitFor(() => sent[0]?.span));
      // The handler has run, but its completion is persisted afterwards.
      const raw = yield* Effect.promise(() =>
        waitFor(async () => {
          const job = await jobs.client.getJob(id);
          return job?.status === "completed" && job;
        }),
      );
      const decoded = yield* jobs.getJob(id);
      return { raw, decoded };
    }).pipe(
      Effect.scoped,
      Effect.provide(live.pipe(Layer.provide(MailerLive))),
      Effect.runPromise,
    );

    expect(sent[0]).toMatchObject({
      to: "a@b.c",
      span: "skiplane.job email.send",
    });
    expect(sent[0]?.at).toBeInstanceOf(Date);
    expect(sent[0]?.at.toISOString()).toBe(at.toISOString());
    const decoded = Option.getOrThrow(stored.decoded);
    expect(decoded.status).toBe("completed");
    expect(decoded.payload.sendAt).toBeInstanceOf(Date);
  });

  it("typed failures retry; handlers can return retry() / fail()", async () => {
    let calls = 0;
    const flaky = SkiplaneEffect.defineJob("flaky", {
      schema: Schema.Number,
      maxAttempts: 2,
      handler: (job) =>
        Effect.gen(function* () {
          calls++;
          if (job.payload === 1 && calls === 1)
            return yield* new RateLimited({ retryInMs: 5 });
          if (job.payload === 2) return SkiplaneEffect.fail("nope");
          if (job.payload === 3 && job.attempts === 1 && calls < 10)
            return SkiplaneEffect.retry({ delayMs: 5 });
        }).pipe(Effect.catchTag("RateLimited", (e) => Effect.fail(e))),
    });
    const jobList = [flaky] as const;
    class Jobs extends Context.Service<
      Jobs,
      SkiplaneEffect.SkiplaneService<typeof jobList>
    >()("test/Jobs") {}
    const live = layerFor(Jobs, jobList);

    const result = await Effect.gen(function* () {
      const jobs = yield* Jobs;
      const errors: unknown[] = [];
      jobs.client.on("jobFailed", ({ error }) => errors.push(error));
      yield* jobs.work();
      const [a, b, c] = yield* jobs.enqueueMany(flaky, [1, 2, 3]);
      if (!a || !b || !c) {
        throw new Error("Expected 3 enqueued ids");
      }
      const status = (id: string) =>
        jobs.getJob(id).pipe(
          Effect.map(
            Option.match({
              onNone: () => "missing",
              onSome: (j) => `${j.status}/${j.attempts}`,
            }),
          ),
        );
      yield* Effect.promise(() =>
        waitFor(async () => {
          const s = await Effect.runPromise(
            Effect.all([status(a), status(b), status(c)]),
          );
          return (
            s[0] === "completed/2" &&
            s[1] === "failed/1" &&
            s[2] === "completed/1" &&
            s
          );
        }),
      );
      return errors;
    }).pipe(Effect.scoped, Effect.provide(live), Effect.runPromise);

    expect(result[0]).toBeInstanceOf(RateLimited);
  });

  it("interrupts the fiber on timeout and on scope close (finalizers run, no attempt used)", async () => {
    const finalized: string[] = [];
    const slow = SkiplaneEffect.defineJob("slow", {
      schema: Schema.String,
      maxAttempts: 1,
      timeoutMs: 50,
      handler: (job) =>
        Effect.never.pipe(
          Effect.onInterrupt(() =>
            Effect.sync(() => void finalized.push(job.payload)),
          ),
        ),
    });
    const forever = SkiplaneEffect.defineJob("forever", {
      schema: Schema.String,
      handler: (job) =>
        Effect.never.pipe(
          Effect.onInterrupt(() =>
            Effect.sync(() => void finalized.push(job.payload)),
          ),
        ),
    });
    const jobList = [slow, forever] as const;
    class Jobs extends Context.Service<
      Jobs,
      SkiplaneEffect.SkiplaneService<typeof jobList>
    >()("test/Jobs") {}
    const live = layerFor(Jobs, jobList);

    const errors: unknown[] = [];
    const ids = await Effect.gen(function* () {
      const jobs = yield* Jobs;
      jobs.client.on("jobFailed", ({ error }) => errors.push(error));
      const timedOut = yield* jobs.enqueue(slow, "timeout");
      const interrupted = yield* jobs.enqueue(forever, "shutdown");
      yield* Effect.scoped(
        Effect.gen(function* () {
          const worker = yield* jobs.work({ concurrency: 2 });
          yield* Effect.promise(() =>
            waitFor(
              () => finalized.includes("timeout") && worker.activeJobs === 1,
            ),
          );
        }),
      ); // worker scope closes here → "forever" is interrupted
      const t = Option.getOrThrow(yield* jobs.getJob(timedOut.id));
      const i = Option.getOrThrow(yield* jobs.getJob(interrupted.id));
      return { t, i };
    }).pipe(Effect.scoped, Effect.provide(live), Effect.runPromise);

    expect(finalized.sort()).toEqual(["shutdown", "timeout"]);
    expect(errors[0]).toBeInstanceOf(JobTimeoutError);
    expect(ids.t.status).toBe("failed");
    expect([ids.i.status, ids.i.attempts]).toEqual(["queued", 0]);
  });

  it("closes the client with the layer's scope", async () => {
    const jobList = [
      SkiplaneEffect.defineJob("noop", {
        schema: Schema.Void,
        handler: () => Effect.void,
      }),
    ] as const;
    class Jobs extends Context.Service<
      Jobs,
      SkiplaneEffect.SkiplaneService<typeof jobList>
    >()("test/Jobs") {}
    const live = layerFor(Jobs, jobList);
    const worker = await Effect.gen(function* () {
      const jobs = yield* Jobs;
      return yield* jobs.work();
    }).pipe(Effect.scoped, Effect.provide(live), Effect.runPromise);
    await wait(10);
    expect(worker.activeJobs).toBe(0);
    // Running stop() again on a closed worker is a no-op.
    await worker.stop();
  });

  it("workerLayer runs a worker for the layer's lifetime", async () => {
    const done: number[] = [];
    const job = SkiplaneEffect.defineJob("w", {
      schema: Schema.Number,
      handler: (j) => Effect.sync(() => void done.push(j.payload)),
    });
    const jobList = [job] as const;
    class Jobs extends Context.Service<
      Jobs,
      SkiplaneEffect.SkiplaneService<typeof jobList>
    >()("test/Jobs") {}
    const live = layerFor(Jobs, jobList);
    const app = SkiplaneEffect.workerLayer(Jobs, { concurrency: 2 }).pipe(
      Layer.provideMerge(live),
    );
    await Effect.gen(function* () {
      const jobs = yield* Jobs;
      yield* jobs.enqueueMany("w", [1, 2, 3]);
      yield* Effect.promise(() => waitFor(() => done.length === 3));
    }).pipe(Effect.provide(app), Effect.runPromise);
    expect(done.sort()).toEqual([1, 2, 3]);
  });

  it("admin operations", async () => {
    const job = SkiplaneEffect.defineJob("adm", {
      schema: Schema.Number,
      maxAttempts: 1,
      handler: () => Effect.fail("x"),
    });
    const jobList = [job] as const;
    class Jobs extends Context.Service<
      Jobs,
      SkiplaneEffect.SkiplaneService<typeof jobList>
    >()("test/Jobs") {}
    const live = layerFor(Jobs, jobList);
    const out = await Effect.gen(function* () {
      const jobs = yield* Jobs;
      yield* jobs.runMigrations;
      const later = yield* jobs.enqueue(job, 1, { delayMs: 60_000 });
      const cancelled = yield* jobs.cancel(later.id);
      const now = yield* jobs.enqueue(job, 2);
      yield* Effect.scoped(
        Effect.gen(function* () {
          yield* jobs.work();
          yield* Effect.promise(() =>
            waitFor(
              async () =>
                (await jobs.client.getJob(now.id))?.status === "failed",
            ),
          );
        }),
      );
      const retried = yield* jobs.retry(now.id, { delayMs: 60_000 });
      const pruned = yield* jobs.prune({ olderThanMs: 0 });
      const metrics = yield* jobs.metrics("adm");
      const missing = yield* jobs.getJob(
        "00000000-0000-0000-0000-000000000000",
      );
      return { cancelled, retried, pruned, metrics, missing };
    }).pipe(Effect.scoped, Effect.provide(live), Effect.runPromise);
    expect(out).toMatchObject({ cancelled: true, retried: true, pruned: 1 });
    expect(out.metrics.statusCounts.queued).toBe(1);
    expect(Option.isNone(out.missing)).toBe(true);
  });

  it("surfaces errors as typed failures", async () => {
    const job = SkiplaneEffect.defineJob("x", {
      schema: Schema.Struct({ n: Schema.Number }),
      handler: () => Effect.void,
    });
    const other = SkiplaneEffect.defineJob("other", {
      schema: Schema.Number,
      handler: () => Effect.void,
    });
    const jobList = [job] as const;
    class Jobs extends Context.Service<
      Jobs,
      SkiplaneEffect.SkiplaneService<typeof jobList>
    >()("test/Jobs") {}
    const live = layerFor(Jobs, jobList);
    const [unregistered, unregisteredMany, invalid] = await Effect.gen(
      function* () {
        const jobs = yield* Jobs;
        const a = yield* Effect.flip(
          jobs.enqueue(other as unknown as typeof job, { n: 1 }),
        );
        const b = yield* Effect.flip(
          jobs.enqueueMany(other as unknown as typeof job, [{ n: 1 }]),
        );
        const c = yield* Effect.flip(
          jobs.enqueue(job, { n: "1" } as unknown as { n: number }),
        );
        return [a, b, c] as const;
      },
    ).pipe(Effect.scoped, Effect.provide(live), Effect.runPromise);
    expect(unregistered._tag).toBe("SkiplaneError");
    expect(unregistered.message).toMatch(/not registered/);
    expect(unregisteredMany._tag).toBe("SkiplaneError");
    if (unregisteredMany._tag === "SkiplaneError") {
      expect(unregisteredMany.operation).toBe("enqueueMany");
    }
    expect(invalid._tag).toBe("SchemaError");
  });
});
