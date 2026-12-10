import { Context, Data, Effect, Layer, Option, Schema } from "effect";
import { describe, expect, expectTypeOf, it } from "vitest";

import * as SkiplaneEffect from "../src/effect.js";
import { tableName, waitFor } from "./helpers.js";
import { testPool } from "./setup.js";

class Clock extends Context.Service<
  Clock,
  { readonly now: Effect.Effect<Date> }
>()("test/Clock") {}

class Flaky extends Data.TaggedError("Flaky")<{ n: number }> {}

const ClockLive = Layer.succeed(Clock, {
  now: Effect.sync(() => new Date("2026-12-24T18:00:00.000Z")),
});

const Invoice = Schema.Struct({ id: Schema.String, dueAt: Schema.Date });
const Receipt = Schema.Struct({ total: Schema.Number, paidAt: Schema.Date });

function options() {
  return {
    pool: testPool,
    tableName: tableName(),
    pollIntervalMs: 20,
    backoff: () => 10,
  };
}

describe("skiplane/effect workflows", () => {
  it("runs a workflow with services, Date-safe steps, signals, child jobs and workflows", async () => {
    const charge = SkiplaneEffect.defineJob("charge", {
      schema: Schema.Struct({ cents: Schema.Number }),
      output: Receipt,
      handler: (job) =>
        Effect.map(
          Clock.use((c) => c.now),
          (paidAt) => ({
            total: job.payload.cents / 100,
            paidAt,
          }),
        ),
    });
    const notify = SkiplaneEffect.defineWorkflow("notify", {
      schema: Schema.String,
      output: Schema.Date,
      handler: (_run, ctx) =>
        ctx.step(
          "sent",
          Clock.use((c) => c.now),
          { schema: Schema.Date },
        ),
    });
    const pay = SkiplaneEffect.defineWorkflow("pay", {
      schema: Invoice,
      output: Schema.Struct({ receipt: Receipt, approvedAt: Schema.Date }),
      handler: ({ input }, ctx) =>
        Effect.gen(function* () {
          expectTypeOf(input.dueAt).toEqualTypeOf<Date>();
          const due = yield* ctx.step("due", Effect.succeed(input.dueAt), {
            schema: Schema.Date,
          });
          expect(due).toBeInstanceOf(Date);
          const [receipt, notified] = yield* Effect.all(
            [
              ctx.invokeJob("charge", charge, { cents: 1999 }),
              ctx.invokeWorkflow("notify", notify, input.id),
            ],
            { concurrency: "unbounded" },
          );
          expectTypeOf(receipt).toEqualTypeOf<{
            readonly total: number;
            readonly paidAt: Date;
          }>();
          expect(notified).toBeInstanceOf(Date);
          const approval = yield* ctx.waitForSignal("approval", "approve", {
            schema: Schema.Struct({ at: Schema.Date }),
          });
          return { receipt, approvedAt: approval.at };
        }),
    });
    const jobs = [charge] as const;
    const workflows = [pay, notify] as const;
    class App extends Context.Service<
      App,
      SkiplaneEffect.SkiplaneService<typeof jobs, typeof workflows>
    >()("test/App") {}
    const live = SkiplaneEffect.layer(App, { jobs, workflows, ...options() });
    expectTypeOf(live).toEqualTypeOf<Layer.Layer<App, never, Clock>>();

    const run = await Effect.gen(function* () {
      const app = yield* App;
      yield* app.work({ concurrency: 4 });
      if (Math.random() > 2) {
        // @ts-expect-error: dueAt must be a Date
        yield* app.workflows.start(pay, { id: "x", dueAt: "2026" });
      }
      const { id } = yield* app.workflows.start(pay, {
        id: "inv-1",
        dueAt: new Date("2027-01-01T00:00:00.000Z"),
      });
      yield* Effect.promise(() =>
        waitFor(async () => {
          const r = await app.client.workflows.get(id);
          return r?.steps.some((s) => s.key === "approval");
        }),
      );
      yield* app.workflows.signal(
        id,
        "approve",
        { at: new Date("2026-12-25T00:00:00.000Z") },
        { schema: Schema.Struct({ at: Schema.Date }) },
      );
      return yield* app.workflows.waitForResult(id, { timeoutMs: 5000 });
    }).pipe(
      Effect.scoped,
      Effect.provide(live.pipe(Layer.provide(ClockLive))),
      Effect.runPromise,
    );
    expect(run.status).toBe("completed");
    if (run.name !== "pay") throw new Error("expected the pay workflow");
    expect(run.input.dueAt).toBeInstanceOf(Date);
    expect(run.output?.receipt).toEqual({
      total: 19.99,
      paidAt: new Date("2026-12-24T18:00:00.000Z"),
    });
    expect(run.output?.approvedAt).toEqual(
      new Date("2026-12-25T00:00:00.000Z"),
    );
  });

  it("interrupts the fiber when a turn parks: finalizers run, catch* never sees it", async () => {
    let released = 0;
    let caught = 0;
    const wf = SkiplaneEffect.defineWorkflow("parked", {
      schema: Schema.Void,
      handler: (_run, ctx) =>
        Effect.gen(function* () {
          yield* Effect.addFinalizer(() =>
            Effect.sync(() => {
              released += 1;
            }),
          );
          return yield* ctx.sleep("nap", { delayMs: 50 });
        }).pipe(
          Effect.scoped,
          Effect.catchCause(() =>
            Effect.sync(() => {
              caught += 1;
            }),
          ),
          Effect.as("woke"),
        ),
    });
    const workflows = [wf] as const;
    class App extends Context.Service<
      App,
      SkiplaneEffect.SkiplaneService<readonly [], typeof workflows>
    >()("test/App") {}
    const live = SkiplaneEffect.layer(App, {
      jobs: [],
      workflows,
      ...options(),
    });
    const run = await Effect.gen(function* () {
      const app = yield* App;
      yield* app.work();
      const { id } = yield* app.workflows.start(wf, undefined);
      return yield* app.workflows.waitForResult(id, { timeoutMs: 5000 });
    }).pipe(Effect.scoped, Effect.provide(live), Effect.runPromise);
    expect(run.output).toBe("woke");
    expect(run.turns).toBe(2);
    // Turn 1 parked (finalizer ran), turn 2 finished (finalizer ran).
    expect(released).toBe(2);
    expect(caught).toBe(0);
  });

  it("retries typed step failures, then fails with WorkflowStepFailed; races are keyed", async () => {
    let attempts = 0;
    const wf = SkiplaneEffect.defineWorkflow("saga", {
      schema: Schema.Void,
      handler: (_run, ctx) =>
        Effect.gen(function* () {
          const compensated = yield* ctx
            .step(
              "charge",
              Effect.suspend(() => {
                attempts += 1;
                return Effect.fail(new Flaky({ n: attempts }));
              }),
              { maxAttempts: 3 },
            )
            .pipe(
              Effect.as("charged"),
              Effect.catchTag("WorkflowStepFailed", (e) =>
                Effect.succeed(`refunded after ${e.attempts}: ${e.message}`),
              ),
            );
          const decision = yield* ctx.race("decision", {
            approved: (c) => c.waitForSignal("approve", "approve"),
            timeout: (c) =>
              c.sleep("deadline", { delayMs: 30 }).pipe(Effect.as("late")),
          });
          expectTypeOf(decision).toEqualTypeOf<
            | { winner: "approved"; value: unknown }
            | { winner: "timeout"; value: string }
          >();
          return { compensated, decision };
        }),
    });
    const workflows = [wf] as const;
    class App extends Context.Service<
      App,
      SkiplaneEffect.SkiplaneService<readonly [], typeof workflows>
    >()("test/App") {}
    const live = SkiplaneEffect.layer(App, {
      jobs: [],
      workflows,
      ...options(),
    });
    const run = await Effect.gen(function* () {
      const app = yield* App;
      yield* app.work();
      const { id } = yield* app.workflows.start("saga", undefined);
      const done = yield* app.workflows.waitForResult(id, { timeoutMs: 5000 });
      const found = yield* app.workflows.get(id);
      expect(Option.isSome(found)).toBe(true);
      return done;
    }).pipe(Effect.scoped, Effect.provide(live), Effect.runPromise);
    expect(attempts).toBe(3);
    expect(run.output).toEqual({
      compensated: expect.stringMatching(/refunded after 3: .*Flaky/),
      decision: { winner: "timeout", value: "late" },
    });
    expect(run.steps.find((s) => s.key === "approve")?.status).toBe(
      "cancelled",
    );
  });

  it("keeps running sibling steps that yield to the scheduler while another branch waits", async () => {
    const wf = SkiplaneEffect.defineWorkflow("siblings", {
      schema: Schema.Void,
      handler: (_run, ctx) =>
        Effect.all(
          [
            ctx.waitForSignal("wait", "go"),
            Effect.gen(function* () {
              for (let i = 0; i < 10; i++) {
                yield* ctx.step(`s${i}`, Effect.succeed(i));
                yield* Effect.yieldNow;
              }
            }),
          ],
          { concurrency: "unbounded" },
        ),
    });
    const workflows = [wf] as const;
    class App extends Context.Service<
      App,
      SkiplaneEffect.SkiplaneService<readonly [], typeof workflows>
    >()("test/App") {}
    const live = SkiplaneEffect.layer(App, {
      jobs: [],
      workflows,
      ...options(),
    });
    const parked = await Effect.gen(function* () {
      const app = yield* App;
      yield* app.work();
      const { id } = yield* app.workflows.start(wf, undefined);
      return yield* Effect.promise(() =>
        waitFor(async () => {
          const run = await app.client.workflows.get(id);
          return run?.status === "waiting" && run;
        }),
      );
    }).pipe(Effect.scoped, Effect.provide(live), Effect.runPromise);
    // All ten steps ran in the first turn, before it parked on the signal.
    expect(parked.steps).toHaveLength(11);
    expect(parked.turns).toBe(1);
  });
});
