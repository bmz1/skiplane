/**
 * Effect v4 integration: `import * as SkiplaneEffect from "skiplane/effect"`.
 *
 * `effect` is an optional peer dependency. Only this entry point imports it,
 * so the core `skiplane` entry never loads `effect`.
 */
import {
  Cause,
  type Context,
  Data,
  Effect,
  Exit,
  Layer,
  Option,
  Schema,
  type Scope,
} from "effect";

import type { PoolClient } from "pg";

import {
  type AnyJobDefinition,
  defineJob as defineCoreJob,
  isJobResult,
  type JobDefinition,
  type JobOptions,
} from "./define-job.js";
import { defineWorkflow as defineCoreWorkflow } from "./define-workflow.js";
import { WorkflowStepError } from "./errors.js";
import type { MigrationStatus } from "./internal/migration-controller.js";
import type { SignalResult } from "./internal/pg-workflow-store.js";
import { turnEndedSignal } from "./internal/workflow-runner.js";
import {
  type EnqueueOptions,
  type EnqueueResult,
  SKIP_ENQUEUE_VALIDATION,
  Skiplane,
  type SkiplaneOptions,
  type Worker,
  type WorkOptions,
} from "./skiplane.js";
import type {
  FailResult,
  Job,
  JobResult,
  JobStatus,
  QueueMetrics,
} from "./types.js";
import type {
  StartWorkflowOptions,
  StartWorkflowResult,
  WorkflowMetrics,
} from "./workflow-client.js";
import type {
  AnyWorkflowDefinition,
  InvokeJobOptions,
  SignalWaitResult,
  StepContext,
  StepControl,
  StepOptions,
  WorkflowContext,
  WorkflowDefinition,
  WorkflowOptions,
  WorkflowRun,
  WorkflowRunOf,
  WorkflowStatus,
} from "./workflow-types.js";

export { exponentialBackoff, fail, retry } from "./define-job.js";
export type {
  EnqueueOptions,
  EnqueueResult,
  InvokeJobOptions,
  Job,
  JobResult,
  QueueMetrics,
  SignalResult,
  SignalWaitResult,
  StartWorkflowOptions,
  StartWorkflowResult,
  StepContext,
  StepOptions,
  Worker,
  WorkflowMetrics,
  WorkflowOptions,
  WorkflowRun,
  WorkOptions,
};

/** A failed call into Postgres (or an unregistered job), with the original cause. */
export class SkiplaneError extends Data.TaggedError("SkiplaneError")<{
  readonly operation: string;
  readonly cause: unknown;
}> {
  public override get message(): string {
    return `skiplane ${this.operation} failed: ${
      this.cause instanceof Error ? this.cause.message : String(this.cause)
    }`;
  }
}

/**
 * Payload schemas must be context-free. Any schema works: payloads are stored
 * through `Schema.toCodecJson(schema)`, so `Date`, `BigInt`, `Option`, etc.
 * round-trip through JSONB in their canonical JSON form.
 */
// biome-ignore lint/suspicious/noExplicitAny: covariant constraint
export type JobSchema = Schema.Codec<any, any, never, never>;

/** `void` so that handlers can end with `Effect.void` or any `Effect<void>`. */
// biome-ignore lint/suspicious/noConfusingVoidType: see above
export type HandlerSuccess = JobResult | undefined | void;

export interface EffectJobDefinition<
  TName extends string,
  TSchema extends JobSchema,
  E,
  R,
  TOutput = void,
> extends Readonly<JobOptions> {
  readonly _tag: "EffectJobDefinition";
  readonly name: TName;
  readonly schema: TSchema;
  /**
   * Encodes what the handler returns (JSON via `Schema.toCodecJson`): stored
   * on the job and handed, decoded, to a workflow's `ctx.invokeJob`.
   */
  readonly output?: JobSchema;
  readonly handler: (
    job: Job<TSchema["Type"], TName>,
  ) => Effect.Effect<HandlerSuccess | TOutput, E, R>;
  /** Type-only carrier; never set at runtime. */
  readonly "~output"?: TOutput;
}

// biome-ignore lint/suspicious/noExplicitAny: variance escape hatch
export type AnyEffectJob = EffectJobDefinition<any, any, any, any, any>;

/** What `ctx.invokeJob` yields for an Effect job. */
export type JobOutputOf<D> = D extends { readonly "~output"?: infer O }
  ? O
  : never;

/** The decoded payload type: what `enqueue` takes and the handler receives. */
export type PayloadOf<D> = D extends {
  readonly _tag: "EffectJobDefinition";
  readonly schema: infer S extends JobSchema;
}
  ? S["Type"]
  : never;

/** Services the handlers need; the layer requires them. */
export type RequirementsOf<J extends readonly AnyEffectJob[]> =
  RequirementsOfJob<J[number]>;
type RequirementsOfJob<D> = D extends {
  readonly handler: (job: never) => Effect.Effect<unknown, unknown, infer R>;
}
  ? R
  : never;

export type JobOf<D> = D extends AnyEffectJob
  ? Job<PayloadOf<D>, D["name"]>
  : never;

type ByName<J extends readonly AnyEffectJob[], N> = Extract<
  J[number],
  { name: N }
>;

/**
 * Declare a job whose handler is an Effect. Interruption replaces the
 * AbortSignal: `stop()`, `timeoutMs` and lost leases interrupt the fiber, so
 * finalizers run. Each run is wrapped in a `skiplane.job <name>` span.
 *
 * ```ts
 * const sendEmail = SkiplaneEffect.defineJob("email.send", {
 *   schema: Schema.Struct({ to: Schema.String, sendAt: Schema.Date }),
 *   handler: (job) => Mailer.use((m) => m.send(job.payload)),
 * });
 * ```
 */
export function defineJob<
  const TName extends string,
  TSchema extends JobSchema,
  TOutputSchema extends JobSchema,
  E = never,
  R = never,
>(
  name: TName,
  definition: JobOptions & {
    schema: TSchema;
    output: TOutputSchema;
    handler: (
      job: Job<TSchema["Type"], TName>,
    ) => Effect.Effect<HandlerSuccess | TOutputSchema["Type"], E, R>;
  },
): EffectJobDefinition<TName, TSchema, E, R, TOutputSchema["Type"]>;
export function defineJob<
  const TName extends string,
  TSchema extends JobSchema,
  E = never,
  R = never,
>(
  name: TName,
  definition: JobOptions & {
    schema: TSchema;
    output?: undefined;
    handler: (
      job: Job<TSchema["Type"], TName>,
    ) => Effect.Effect<HandlerSuccess, E, R>;
  },
): EffectJobDefinition<TName, TSchema, E, R>;
export function defineJob(
  name: string,
  definition: JobOptions & {
    schema: JobSchema;
    output?: JobSchema;
    handler: (job: Job) => Effect.Effect<unknown, unknown, unknown>;
  },
): AnyEffectJob {
  if (!name) {
    throw new Error("Job name must be a non-empty string.");
  }
  return Object.freeze({ ...definition, name, _tag: "EffectJobDefinition" });
}

// --------------------------------------------------------------- workflows

/** A durable step failed for good: out of attempts, `fail()`, or a failed child. */
export class WorkflowStepFailed extends Data.TaggedError("WorkflowStepFailed")<{
  readonly key: string;
  readonly attempts: number;
  /** The core `WorkflowStepError`. */
  readonly cause: unknown;
}> {
  public override get message(): string {
    return this.cause instanceof Error
      ? this.cause.message
      : `Step "${this.key}" failed`;
  }
}

export interface EffectWorkflowDefinition<
  TName extends string,
  TSchema extends JobSchema,
  TOutput,
  E,
  R,
> extends Readonly<WorkflowOptions> {
  readonly _tag: "EffectWorkflowDefinition";
  readonly name: TName;
  readonly schema: TSchema;
  /** Encodes the result (JSON via `Schema.toCodecJson`), so `Date` etc. survive. */
  readonly output?: JobSchema;
  readonly handler: (
    run: WorkflowRun<TSchema["Type"], TName>,
    ctx: EffectWorkflowContext,
  ) => Effect.Effect<TOutput | FailResult, E, R>;
  /** Type-only carrier; never set at runtime. */
  readonly "~output"?: TOutput;
}

// biome-ignore lint/suspicious/noExplicitAny: variance escape hatch
type AnyArg = any;
export type AnyEffectWorkflow = EffectWorkflowDefinition<
  AnyArg,
  AnyArg,
  AnyArg,
  AnyArg,
  AnyArg
>;

export type WorkflowInputOf<D> = D extends {
  readonly _tag: "EffectWorkflowDefinition";
  readonly schema: infer S extends JobSchema;
}
  ? S["Type"]
  : never;

export type WorkflowOutputOf<D> = D extends {
  readonly _tag: "EffectWorkflowDefinition";
  readonly "~output"?: infer O;
}
  ? O
  : never;

/** Services the workflow handlers need; the layer requires them. */
export type WorkflowRequirementsOf<W extends readonly AnyEffectWorkflow[]> =
  WorkflowRequirementsOfOne<W[number]>;
type WorkflowRequirementsOfOne<D> = D extends {
  readonly handler: (
    run: never,
    ctx: never,
  ) => Effect.Effect<unknown, unknown, infer R>;
}
  ? R
  : never;

type Branches = Record<
  string,
  // biome-ignore lint/suspicious/noExplicitAny: any branch effect
  (ctx: EffectWorkflowContext) => Effect.Effect<any, any, any>
>;

/**
 * The Effect face of `WorkflowContext`. Every operation is keyed exactly as
 * in the core API (see `defineWorkflow` in `skiplane`), and run several at
 * once with `Effect.all(..., { concurrency: "unbounded" })`.
 */
export interface EffectWorkflowContext {
  readonly workflowId: string;

  /**
   * Runs `effect` once and checkpoints its result under `key`. Its typed
   * failures are retried with the step's backoff; once attempts run out the
   * step fails with `WorkflowStepFailed`. With `schema`, the value is
   * encoded to JSON and decoded back (a `Date` stays a `Date`); without
   * one, it comes back as stored JSON. `fail()` / `retry()` work as in jobs.
   */
  step<A, E = never, R = never>(
    key: string,
    effect:
      | Effect.Effect<A, E, R>
      | ((context: StepContext) => Effect.Effect<A, E, R>),
    options?: StepOptions & {
      // biome-ignore lint/suspicious/noExplicitAny: the encoded side is free
      schema?: Schema.Codec<Exclude<A, StepControl>, any, never, never>;
    },
  ): Effect.Effect<
    Exclude<A, StepControl>,
    WorkflowStepFailed | Schema.SchemaError,
    R
  >;

  /** `step` inside a transaction that also writes the checkpoint. */
  transaction<A, E = never, R = never>(
    key: string,
    effect: (
      client: PoolClient,
      context: StepContext,
    ) => Effect.Effect<A, E, R>,
    options?: StepOptions & {
      // biome-ignore lint/suspicious/noExplicitAny: the encoded side is free
      schema?: Schema.Codec<Exclude<A, StepControl>, any, never, never>;
    },
  ): Effect.Effect<
    Exclude<A, StepControl>,
    WorkflowStepFailed | Schema.SchemaError,
    R
  >;

  /** Durable timer: the workflow is parked and its worker slot freed. */
  sleep(
    key: string,
    duration: { delayMs: number } | { until: Date },
  ): Effect.Effect<void>;

  /** Waits for `workflows.signal(id, signalName, payload)`, decoded by `schema`. */
  waitForSignal<S extends JobSchema>(
    key: string,
    signalName: string,
    options: { schema: S; timeoutMs: number },
  ): Effect.Effect<SignalWaitResult<S["Type"]>, Schema.SchemaError>;
  waitForSignal(
    key: string,
    signalName: string,
    options: { timeoutMs: number },
  ): Effect.Effect<SignalWaitResult<unknown>>;
  waitForSignal<S extends JobSchema>(
    key: string,
    signalName: string,
    options: { schema: S },
  ): Effect.Effect<S["Type"], Schema.SchemaError>;
  waitForSignal(key: string, signalName: string): Effect.Effect<unknown>;

  /** Runs an Effect job as a child and yields its (decoded) output. */
  invokeJob<D extends AnyEffectJob>(
    key: string,
    job: D,
    payload: PayloadOf<D>,
    options?: InvokeJobOptions,
  ): Effect.Effect<JobOutputOf<D>, WorkflowStepFailed | Schema.SchemaError>;

  /** Starts an Effect workflow as a child and yields its (decoded) output. */
  invokeWorkflow<D extends AnyEffectWorkflow>(
    key: string,
    workflow: D,
    input: WorkflowInputOf<D>,
    options?: { priority?: number; maxAttempts?: number },
  ): Effect.Effect<
    WorkflowOutputOf<D>,
    WorkflowStepFailed | Schema.SchemaError
  >;

  /**
   * Runs the branches concurrently; the first to finish wins and is
   * checkpointed under `key`. Losing branches are interrupted and their
   * waits cancelled. Each branch gets its own `ctx`.
   */
  race<const T extends Branches>(
    key: string,
    branches: T,
  ): Effect.Effect<
    {
      [K in keyof T & string]: {
        winner: K;
        value: Effect.Success<ReturnType<T[K]>>;
      };
    }[keyof T & string],
    Effect.Error<ReturnType<T[keyof T]>> | WorkflowStepFailed,
    Effect.Services<ReturnType<T[keyof T]>>
  >;
}

/**
 * Declare a durable workflow whose handler is an Effect. Input (`schema`),
 * output (`output`), step values and signals given a schema go through
 * `Schema.toCodecJson`, so `Date`, `BigInt`, `Option`… survive replays.
 * When a turn parks on a wait, its fiber is interrupted: finalizers of that
 * turn run, and `catch*` never sees the suspension.
 *
 * ```ts
 * const onboard = SkiplaneEffect.defineWorkflow("user.onboard", {
 *   schema: Schema.Struct({ userId: Schema.String }),
 *   handler: ({ input }, ctx) =>
 *     Effect.gen(function* () {
 *       const user = yield* ctx.step("load", Users.use((u) => u.get(input.userId)));
 *       yield* ctx.sleep("wait-a-day", { delayMs: DAY });
 *       yield* ctx.step("nudge", Mailer.use((m) => m.nudge(user)));
 *     }),
 * });
 * ```
 */
export function defineWorkflow<
  const TName extends string,
  TSchema extends JobSchema,
  TOutputSchema extends JobSchema,
  E = never,
  R = never,
>(
  name: TName,
  definition: WorkflowOptions & {
    schema: TSchema;
    output: TOutputSchema;
    handler: (
      run: WorkflowRun<TSchema["Type"], TName>,
      ctx: EffectWorkflowContext,
    ) => Effect.Effect<TOutputSchema["Type"] | FailResult, E, R>;
  },
): EffectWorkflowDefinition<TName, TSchema, TOutputSchema["Type"], E, R>;
export function defineWorkflow<
  const TName extends string,
  TSchema extends JobSchema,
  A = void,
  E = never,
  R = never,
>(
  name: TName,
  definition: WorkflowOptions & {
    schema: TSchema;
    output?: undefined;
    handler: (
      run: WorkflowRun<TSchema["Type"], TName>,
      ctx: EffectWorkflowContext,
    ) => Effect.Effect<A, E, R>;
  },
): EffectWorkflowDefinition<TName, TSchema, Exclude<A, FailResult>, E, R>;
export function defineWorkflow(
  name: string,
  definition: WorkflowOptions & {
    schema: JobSchema;
    output?: JobSchema;
    handler: (
      run: WorkflowRun,
      ctx: EffectWorkflowContext,
    ) => Effect.Effect<unknown, unknown, unknown>;
  },
): AnyEffectWorkflow {
  if (!name) {
    throw new Error("Workflow name must be a non-empty string.");
  }
  return Object.freeze({
    ...definition,
    name,
    _tag: "EffectWorkflowDefinition",
  }) as AnyEffectWorkflow;
}

// ------------------------------------------------------------------ client

// The core client stores payloads as given, so it takes the JSON-encoded
// form (`Schema.toCodecJson`), not the schema's `Type`.
type CoreJobOf<D> =
  D extends EffectJobDefinition<
    infer TName,
    infer TSchema,
    infer _E,
    infer _R,
    infer TOutput
  >
    ? JobDefinition<TName, Schema.Json, TSchema["Type"], TOutput>
    : never;

type CoreWorkflowOf<D> =
  D extends EffectWorkflowDefinition<
    infer TName,
    infer TSchema,
    infer TOutput,
    infer _E,
    infer _R
  >
    ? WorkflowDefinition<TName, Schema.Json, TSchema["Type"], TOutput>
    : never;

type WorkflowByName<W extends readonly AnyEffectWorkflow[], N> = Extract<
  W[number],
  { name: N }
>;

/** A run of one of `W`'s workflows, with input and output decoded. */
export type EffectWorkflowRun<D> = WorkflowRunOf<CoreWorkflowOf<D>>;

export interface WorkflowService<W extends readonly AnyEffectWorkflow[]> {
  /** Encodes the input with the workflow's schema and starts it. */
  start<D extends W[number]>(
    workflow: D,
    input: WorkflowInputOf<D>,
    options?: StartWorkflowOptions,
  ): Effect.Effect<StartWorkflowResult, SkiplaneError | Schema.SchemaError>;
  start<N extends W[number]["name"]>(
    name: N,
    input: WorkflowInputOf<WorkflowByName<W, N>>,
    options?: StartWorkflowOptions,
  ): Effect.Effect<StartWorkflowResult, SkiplaneError | Schema.SchemaError>;
  /** Delivers a signal; with `schema`, the payload is encoded by it first. */
  signal<S extends JobSchema = JobSchema>(
    id: string,
    signalName: string,
    payload?: S["Type"],
    options?: {
      dedupeKey?: string;
      client?: EnqueueOptions["client"];
      schema?: S;
    },
  ): Effect.Effect<SignalResult, SkiplaneError | Schema.SchemaError>;
  get(
    id: string,
  ): Effect.Effect<Option.Option<EffectWorkflowRun<W[number]>>, SkiplaneError>;
  waitForResult(
    id: string,
    options?: { timeoutMs?: number; pollIntervalMs?: number },
  ): Effect.Effect<EffectWorkflowRun<W[number]>, SkiplaneError>;
  cancel(id: string): Effect.Effect<boolean, SkiplaneError>;
  prune(options: {
    olderThanMs: number;
    statuses?: readonly Extract<
      WorkflowStatus,
      "completed" | "failed" | "cancelled"
    >[];
    name?: W[number]["name"];
    batchSize?: number;
  }): Effect.Effect<number, SkiplaneError>;
  metrics(
    name?: W[number]["name"],
  ): Effect.Effect<WorkflowMetrics, SkiplaneError>;
}

export interface SkiplaneService<
  J extends readonly AnyEffectJob[],
  W extends readonly AnyEffectWorkflow[] = readonly [],
> {
  /**
   * The underlying promise client, e.g. for `client.on("jobFailed", ...)`.
   * Its `enqueue` takes already-encoded JSON payloads; prefer the service's
   * `enqueue`, which encodes `Date`, `BigInt`, etc. for you.
   */
  readonly client: Skiplane<
    readonly CoreJobOf<J[number]>[],
    readonly CoreWorkflowOf<W[number]>[]
  >;

  /** Start, signal, inspect and cancel this service's Effect workflows. */
  readonly workflows: WorkflowService<W>;

  /**
   * Encodes the payload with the job's schema (so `Date`, `BigInt`, branded
   * types... work) and enqueues it. With `options.client` it joins your transaction.
   */
  enqueue<D extends J[number]>(
    job: D,
    payload: PayloadOf<D>,
    options?: EnqueueOptions,
  ): Effect.Effect<EnqueueResult, SkiplaneError | Schema.SchemaError>;
  enqueue<N extends J[number]["name"]>(
    name: N,
    payload: PayloadOf<ByName<J, N>>,
    options?: EnqueueOptions,
  ): Effect.Effect<EnqueueResult, SkiplaneError | Schema.SchemaError>;

  enqueueMany<D extends J[number]>(
    job: D,
    payloads: readonly PayloadOf<D>[],
    options?: Omit<EnqueueOptions, "dedupeKey">,
  ): Effect.Effect<string[], SkiplaneError | Schema.SchemaError>;
  enqueueMany<N extends J[number]["name"]>(
    name: N,
    payloads: readonly PayloadOf<ByName<J, N>>[],
    options?: Omit<EnqueueOptions, "dedupeKey">,
  ): Effect.Effect<string[], SkiplaneError | Schema.SchemaError>;

  /** Starts a worker that stops (gracefully) when the scope closes. */
  work(
    options?: Omit<WorkOptions<J[number]["name"], W[number]["name"]>, "signal">,
  ): Effect.Effect<Worker, never, Scope.Scope>;

  getJob(
    id: string,
  ): Effect.Effect<Option.Option<JobOf<J[number]>>, SkiplaneError>;
  cancel(id: string): Effect.Effect<boolean, SkiplaneError>;
  /** Re-queues a failed or cancelled job with its attempts reset. */
  requeue(
    id: string,
    options?: { runAt?: Date; delayMs?: number },
  ): Effect.Effect<boolean, SkiplaneError>;
  /** @deprecated Use `requeue(id)`. Removed in 3.0. */
  retry(
    id: string,
    options?: { runAt?: Date; delayMs?: number },
  ): Effect.Effect<boolean, SkiplaneError>;
  prune(options: {
    olderThanMs: number;
    statuses?: readonly Extract<
      JobStatus,
      "completed" | "failed" | "cancelled"
    >[];
    kind?: J[number]["name"];
    batchSize?: number;
  }): Effect.Effect<number, SkiplaneError>;
  metrics(kind?: J[number]["name"]): Effect.Effect<QueueMetrics, SkiplaneError>;
  readonly runMigrations: Effect.Effect<void, SkiplaneError>;
  readonly migrationStatus: Effect.Effect<MigrationStatus, SkiplaneError>;
  /** Fails with `SkiplaneError` (cause `SchemaNotMigratedError`) if the schema is behind. */
  readonly verifyMigrations: Effect.Effect<void, SkiplaneError>;
}

export interface EffectSkiplaneOptions<
  J extends readonly AnyEffectJob[],
  W extends readonly AnyEffectWorkflow[] = readonly [],
> extends Omit<
    SkiplaneOptions<readonly AnyJobDefinition[]>,
    "jobs" | "workflows" | "schedules"
  > {
  jobs: J;
  /** Effect workflows this instance can start or run (schema version 5). */
  workflows?: W;
}

const attempt = <A>(operation: string, run: () => Promise<A>) =>
  Effect.tryPromise({
    try: run,
    catch: (cause) => new SkiplaneError({ operation, cause }),
  });

type Codec = Schema.Codec<unknown, unknown>;

const jsonCodec = (schema: JobSchema): Codec =>
  Schema.toCodecJson(schema) as unknown as Codec;

/** Carries a branch's typed failure through the core `ctx.race` untouched. */
class BranchFailure {
  public constructor(public readonly cause: Cause.Cause<unknown>) {}
}

/**
 * Turns a core `ctx` promise into an Effect: `WorkflowStepError` becomes
 * `WorkflowStepFailed`, a race branch's failure is re-raised as is, and
 * anything else (lease lost, a bug) is a defect that fails the turn.
 */
const fromCore = <A>(
  run: () => Promise<A>,
): Effect.Effect<A, WorkflowStepFailed> =>
  Effect.flatMap(
    Effect.promise(() =>
      run().then(
        (value) => ({ ok: true as const, value }),
        (error: unknown) => ({ ok: false as const, error }),
      ),
    ),
    (r): Effect.Effect<A, WorkflowStepFailed> => {
      if (r.ok) {
        return Effect.succeed(r.value);
      }
      if (r.error instanceof WorkflowStepError) {
        return Effect.fail(
          new WorkflowStepFailed({
            key: r.error.stepKey,
            attempts: r.error.attempts,
            cause: r.error,
          }),
        );
      }
      if (r.error instanceof BranchFailure) {
        return Effect.failCause(r.error.cause as Cause.Cause<never>);
      }
      return Effect.die(r.error);
    },
  );

/**
 * Runs `effect` as a promise in the caller's context (services, span),
 * interrupted when `signal` aborts. A typed failure rejects with its error
 * (or, with `keepCause`, a `BranchFailure`); `WorkflowStepFailed` rejects
 * with the core error so the core API sees what it threw.
 */
const toPromise = <A>(
  // biome-ignore lint/suspicious/noExplicitAny: any services
  context: Context.Context<any>,
  // biome-ignore lint/suspicious/noExplicitAny: any error / services
  effect: Effect.Effect<A, any, any>,
  signal: AbortSignal,
  keepCause = false,
): Promise<A> =>
  Effect.runPromiseExitWith(context)(effect, { signal }).then((exit) => {
    if (Exit.isSuccess(exit)) {
      return exit.value;
    }
    if (Cause.hasInterruptsOnly(exit.cause)) {
      throw signal.reason ?? new Error("interrupted");
    }
    const error = Cause.squash(exit.cause);
    if (error instanceof WorkflowStepFailed) {
      throw error.cause;
    }
    throw keepCause ? new BranchFailure(exit.cause) : error;
  });

/** The Effect `ctx` over a core `ctx`. */
function effectContext(
  core: WorkflowContext,
  lookup: {
    job: (job: AnyEffectJob) => AnyJobDefinition;
    workflow: (workflow: AnyEffectWorkflow) => AnyWorkflowDefinition;
    codec: (schema: JobSchema) => Codec;
  },
): EffectWorkflowContext {
  const turnOver = AbortSignal.any([core.signal, turnEndedSignal(core)]);
  const decode = (schema: JobSchema | undefined, value: unknown) =>
    schema
      ? Schema.decodeUnknownEffect(lookup.codec(schema))(value)
      : Effect.succeed(value);
  const step =
    (kind: "step" | "transaction") =>
    (
      key: string,
      // biome-ignore lint/suspicious/noExplicitAny: erased
      body: (...args: any[]) => Effect.Effect<unknown, unknown, unknown>,
      options: StepOptions & { schema?: JobSchema } = {},
    ) => {
      const { schema, ...stepOptions } = options;
      const encode = (value: unknown) =>
        schema && !isJobResult(value)
          ? Schema.encodeUnknownEffect(lookup.codec(schema))(value)
          : Effect.succeed(value);
      return Effect.flatMap(Effect.context<unknown>(), (context) =>
        fromCore(() => {
          const run = (
            effect: Effect.Effect<unknown, unknown, unknown>,
            signal: AbortSignal,
          ) =>
            toPromise(
              context,
              effect.pipe(
                Effect.flatMap(encode),
                Effect.withSpan(`skiplane.workflow.${kind} ${key}`, {
                  attributes: { "skiplane.workflow.step.key": key },
                }),
              ),
              signal,
            );
          return kind === "step"
            ? core.step(
                key,
                (sc) =>
                  run(
                    Effect.isEffect(body) ? (body as never) : body(sc),
                    sc.signal,
                  ),
                stepOptions,
              )
            : core.transaction(
                key,
                (client, sc) => run(body(client, sc), sc.signal),
                stepOptions,
              );
        }),
      ).pipe(Effect.flatMap((value) => decode(schema, value)));
    };

  const ctx: EffectWorkflowContext = {
    workflowId: core.workflowId,
    step: step("step") as EffectWorkflowContext["step"],
    transaction: step("transaction") as EffectWorkflowContext["transaction"],
    sleep: (key, duration) =>
      fromCore(() => core.sleep(key, duration)).pipe(Effect.orDie),
    waitForSignal: ((
      key: string,
      name: string,
      options: { schema?: JobSchema; timeoutMs?: number } = {},
    ) =>
      fromCore(() =>
        options.timeoutMs === undefined
          ? core.waitForSignal(key, name)
          : core.waitForSignal(key, name, { timeoutMs: options.timeoutMs }),
      ).pipe(
        Effect.orDie,
        Effect.flatMap((value) => {
          if (options.timeoutMs === undefined) {
            return decode(options.schema, value);
          }
          const result = value as SignalWaitResult<unknown>;
          return result.received
            ? Effect.map(decode(options.schema, result.payload), (payload) => ({
                received: true as const,
                payload,
              }))
            : Effect.succeed(result);
        }),
      )) as EffectWorkflowContext["waitForSignal"],
    invokeJob: (key, job, payload, options) =>
      Effect.flatMap(
        Schema.encodeUnknownEffect(lookup.codec(job.schema))(payload),
        (encoded) =>
          fromCore(() =>
            core.invokeJob(key, lookup.job(job), encoded as never, options),
          ),
      ) as never,
    invokeWorkflow: (key, workflow, input, options) =>
      Effect.flatMap(
        Schema.encodeUnknownEffect(lookup.codec(workflow.schema))(input),
        (encoded) =>
          fromCore(() =>
            core.invokeWorkflow(
              key,
              lookup.workflow(workflow),
              encoded as never,
              options,
            ),
          ),
      ) as never,
    race: ((key: string, branches: Branches) =>
      Effect.flatMap(Effect.context<unknown>(), (context) =>
        fromCore(() =>
          core.race(
            key,
            Object.fromEntries(
              Object.entries(branches).map(([name, branch]) => [
                name,
                (branchCore: WorkflowContext) => {
                  const branchCtx = effectContext(branchCore, lookup);
                  return toPromise(
                    context,
                    branch(branchCtx),
                    AbortSignal.any([turnOver, turnEndedSignal(branchCore)]),
                    true,
                  );
                },
              ]),
            ),
          ),
        ),
      )) as EffectWorkflowContext["race"],
  };
  return ctx;
}

/**
 * Builds the service. Handlers run with the services captured here, and the
 * client (workers, LISTEN connection, owned pool) is closed with the scope.
 */
export const make = <
  const J extends readonly AnyEffectJob[],
  const W extends readonly AnyEffectWorkflow[] = readonly [],
>(
  options: EffectSkiplaneOptions<J, W>,
): Effect.Effect<
  SkiplaneService<J, W>,
  never,
  Scope.Scope | RequirementsOf<J> | WorkflowRequirementsOf<W>
> =>
  Effect.gen(function* () {
    const context = yield* Effect.context<
      RequirementsOf<J> | WorkflowRequirementsOf<W>
    >();
    const runExit = Effect.runPromiseExitWith(context);
    const definitions = new Map<string, AnyEffectJob>(
      options.jobs.map((job) => [job.name, job]),
    );
    const workflowDefinitions = new Map<string, AnyEffectWorkflow>(
      (options.workflows ?? []).map((wf) => [wf.name, wf]),
    );
    const codecs = new Map<JobSchema, Codec>();
    const codec = (schema: JobSchema): Codec => {
      let found = codecs.get(schema);
      if (!found) {
        found = jsonCodec(schema);
        codecs.set(schema, found);
      }
      return found;
    };
    const codecOf = (name: string) =>
      codec((definitions.get(name) as AnyEffectJob).schema);

    const coreJobs = options.jobs.map((definition): AnyJobDefinition => {
      const {
        _tag,
        schema,
        output,
        handler,
        name,
        "~output": _output,
        ...jobOptions
      } = definition;
      const encodeOutput = output
        ? Schema.encodeUnknownEffect(codec(output))
        : undefined;
      return defineCoreJob(
        name as string,
        {
          ...jobOptions,
          schema: Schema.toStandardSchemaV1(codec(schema)),
          ...(output
            ? { output: Schema.toStandardSchemaV1(codec(output)) }
            : {}),
          handler: async (job: Job, { signal }: { signal: AbortSignal }) => {
            const exit = await runExit(
              handler(job).pipe(
                Effect.flatMap((value: unknown) =>
                  encodeOutput && !isJobResult(value) && value !== undefined
                    ? encodeOutput(value)
                    : Effect.succeed(value),
                ),
                Effect.withSpan(`skiplane.job ${name}`, {
                  kind: "consumer",
                  attributes: {
                    "skiplane.job.id": job.id,
                    "skiplane.job.kind": job.kind,
                    "skiplane.job.attempt": job.attempts,
                  },
                }),
              ),
              { signal },
            );
            if (Exit.isSuccess(exit)) {
              return (exit.value ?? undefined) as never;
            }
            throw Cause.squash(exit.cause);
          },
        } as never,
      ) as AnyJobDefinition;
    });
    const coreJobByName = new Map(coreJobs.map((job) => [job.name, job]));
    const coreWorkflowByName = new Map<string, AnyWorkflowDefinition>();
    const lookup = {
      codec,
      job: (job: AnyEffectJob) => {
        const found = coreJobByName.get(job.name);
        if (!found || definitions.get(job.name) !== job) {
          throw new Error(`Job "${job.name}" is not registered.`);
        }
        return found;
      },
      workflow: (workflow: AnyEffectWorkflow) => {
        const found = coreWorkflowByName.get(workflow.name);
        if (!found || workflowDefinitions.get(workflow.name) !== workflow) {
          throw new Error(`Workflow "${workflow.name}" is not registered.`);
        }
        return found;
      },
    };

    for (const definition of options.workflows ?? []) {
      const {
        _tag,
        schema,
        output,
        handler,
        name,
        "~output": _output,
        ...workflowOptions
      } = definition;
      const encodeOutput = output
        ? Schema.encodeUnknownEffect(codec(output))
        : undefined;
      coreWorkflowByName.set(
        name,
        defineCoreWorkflow(
          name as string,
          {
            ...workflowOptions,
            schema: Schema.toStandardSchemaV1(codec(schema)),
            ...(output
              ? { output: Schema.toStandardSchemaV1(codec(output)) }
              : {}),
            handler: async (run: WorkflowRun, core: WorkflowContext) => {
              // Interrupted when the turn parks, so its finalizers run.
              const signal = AbortSignal.any([
                core.signal,
                turnEndedSignal(core),
              ]);
              return toPromise(
                context,
                handler(run, effectContext(core, lookup)).pipe(
                  Effect.flatMap((value: unknown) =>
                    encodeOutput && !isJobResult(value)
                      ? encodeOutput(value)
                      : Effect.succeed(value),
                  ),
                  Effect.withSpan(`skiplane.workflow ${name}`, {
                    attributes: {
                      "skiplane.workflow.id": run.id,
                      "skiplane.workflow.name": name,
                      "skiplane.workflow.turn": run.turns,
                    },
                  }),
                ),
                signal,
              );
            },
          } as unknown as Parameters<typeof defineCoreWorkflow>[1],
        ),
      );
    }

    const client = yield* Effect.acquireRelease(
      Effect.sync(
        () =>
          new Skiplane({
            ...options,
            jobs: coreJobs,
            workflows: [...coreWorkflowByName.values()],
          }),
      ),
      (skiplane) => Effect.promise(() => skiplane.close().catch(() => {})),
    );

    const resolve = (job: AnyEffectJob | string, operation: string) => {
      const definition = definitions.get(
        typeof job === "string" ? job : job.name,
      );
      return definition && (typeof job === "string" || definition === job)
        ? Effect.succeed(definition)
        : Effect.fail(
            new SkiplaneError({
              operation,
              cause: new Error(
                `Job "${typeof job === "string" ? job : job.name}" is not registered.`,
              ),
            }),
          );
    };
    const resolveWorkflow = (
      workflow: AnyEffectWorkflow | string,
      operation: string,
    ) => {
      const name = typeof workflow === "string" ? workflow : workflow.name;
      const definition = workflowDefinitions.get(name);
      return definition &&
        (typeof workflow === "string" || definition === workflow)
        ? Effect.succeed(definition)
        : Effect.fail(
            new SkiplaneError({
              operation,
              cause: new Error(`Workflow "${name}" is not registered.`),
            }),
          );
    };
    const flows = client.workflows as unknown as Skiplane<
      readonly AnyJobDefinition[],
      readonly AnyWorkflowDefinition[]
    >["workflows"];

    const workflows: WorkflowService<readonly AnyEffectWorkflow[]> = {
      start: ((
        workflow: AnyEffectWorkflow | string,
        input: unknown,
        opts?: StartWorkflowOptions,
      ) =>
        Effect.gen(function* () {
          const definition = yield* resolveWorkflow(
            workflow,
            "workflows.start",
          );
          const encoded = yield* Schema.encodeUnknownEffect(
            codec(definition.schema),
          )(input);
          return yield* attempt("workflows.start", () =>
            flows.start(definition.name, encoded, opts),
          );
        })) as WorkflowService<readonly AnyEffectWorkflow[]>["start"],
      signal: (id, signalName, payload, opts = {}) =>
        Effect.gen(function* () {
          const { schema, ...rest } = opts;
          const encoded = schema
            ? yield* Schema.encodeUnknownEffect(codec(schema))(payload)
            : payload;
          return yield* attempt("workflows.signal", () =>
            flows.signal(id, signalName, encoded, rest),
          );
        }),
      get: (id) =>
        attempt("workflows.get", () => flows.get(id)).pipe(
          Effect.map((run) => Option.fromNullishOr(run as never)),
        ),
      waitForResult: (id, opts) =>
        attempt(
          "workflows.waitForResult",
          () => flows.waitForResult(id, opts) as never,
        ),
      cancel: (id) => attempt("workflows.cancel", () => flows.cancel(id)),
      prune: (opts) => attempt("workflows.prune", () => flows.prune(opts)),
      metrics: (name) =>
        attempt("workflows.metrics", () => flows.metrics(name)),
    };

    const service = {
      client,
      workflows,

      enqueue: (
        job: AnyEffectJob | string,
        payload: unknown,
        opts?: EnqueueOptions,
      ) =>
        Effect.gen(function* () {
          const definition = yield* resolve(job, "enqueue");
          const encoded = yield* Schema.encodeEffect(codecOf(definition.name))(
            payload,
          );
          return yield* attempt("enqueue", () =>
            client.enqueue(
              definition.name,
              encoded as never,
              {
                ...opts,
                [SKIP_ENQUEUE_VALIDATION]: true,
              } as EnqueueOptions,
            ),
          );
        }),

      enqueueMany: (
        job: AnyEffectJob | string,
        payloads: readonly unknown[],
        opts?: Omit<EnqueueOptions, "dedupeKey">,
      ) =>
        Effect.gen(function* () {
          const definition = yield* resolve(job, "enqueueMany");
          const encode = Schema.encodeEffect(codecOf(definition.name));
          const encoded = yield* Effect.forEach(payloads, (p) => encode(p));
          return yield* attempt("enqueueMany", () =>
            client.enqueueMany(
              definition.name,
              encoded as never[],
              {
                ...opts,
                [SKIP_ENQUEUE_VALIDATION]: true,
              } as Omit<EnqueueOptions, "dedupeKey">,
            ),
          );
        }),

      work: (opts?: Omit<WorkOptions<string, string>, "signal">) =>
        Effect.acquireRelease(
          Effect.sync(() => client.work(opts as never)),
          (worker) => Effect.promise(() => worker.stop().catch(() => {})),
        ),

      getJob: (id: string) =>
        attempt("getJob", () => client.getJob(id)).pipe(
          Effect.map(Option.fromNullishOr),
        ),
      cancel: (id: string) => attempt("cancel", () => client.cancel(id)),
      requeue: (id: string, opts?: { runAt?: Date; delayMs?: number }) =>
        attempt("requeue", () => client.requeue(id, opts)),
      retry: (id: string, opts?: { runAt?: Date; delayMs?: number }) =>
        attempt("retry", () => client.requeue(id, opts)),
      prune: (
        opts: Parameters<Skiplane<readonly AnyJobDefinition[]>["prune"]>[0],
      ) => attempt("prune", () => client.prune(opts as never)),
      metrics: (kind?: string) =>
        attempt("metrics", () => client.metrics(kind as never)),
      runMigrations: attempt("runMigrations", () => client.runMigrations()),
      migrationStatus: attempt("migrationStatus", () =>
        client.migrationStatus(),
      ),
      verifyMigrations: attempt("verifyMigrations", () =>
        client.verifyMigrations(),
      ),
    };

    return service as unknown as SkiplaneService<J, W>;
  });

/**
 * ```ts
 * const jobs = [sendEmail, buildReport] as const;
 * class Jobs extends Context.Service<Jobs, SkiplaneService<typeof jobs>>()("app/Jobs") {}
 * const JobsLive = SkiplaneEffect.layer(Jobs, { jobs, pool })
 * ```
 */
export const layer = <
  I,
  const J extends readonly AnyEffectJob[],
  const W extends readonly AnyEffectWorkflow[] = readonly [],
>(
  tag: Context.Key<I, SkiplaneService<J, W>>,
  options: EffectSkiplaneOptions<J, W>,
): Layer.Layer<I, never, RequirementsOf<J> | WorkflowRequirementsOf<W>> =>
  Layer.effect(tag, make(options));

/** A layer that runs a worker for as long as it is alive. */
export const workerLayer = <
  I,
  J extends readonly AnyEffectJob[],
  W extends readonly AnyEffectWorkflow[] = readonly [],
>(
  tag: Context.Key<I, SkiplaneService<J, W>>,
  options?: Omit<WorkOptions<J[number]["name"], W[number]["name"]>, "signal">,
): Layer.Layer<never, never, I> =>
  Layer.effectDiscard(
    Effect.flatMap(Effect.service(tag), (skiplane) => skiplane.work(options)),
  );
