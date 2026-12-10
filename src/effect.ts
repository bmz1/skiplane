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

import {
  type AnyJobDefinition,
  defineJob as defineCoreJob,
  type JobDefinition,
  type JobOptions,
} from "./define-job.js";
import type { MigrationStatus } from "./internal/migration-controller.js";
import {
  type EnqueueOptions,
  type EnqueueResult,
  SKIP_ENQUEUE_VALIDATION,
  Skiplane,
  type SkiplaneOptions,
  type Worker,
  type WorkOptions,
} from "./skiplane.js";
import type { Job, JobResult, JobStatus, QueueMetrics } from "./types.js";

export { exponentialBackoff, fail, retry } from "./define-job.js";
export type {
  EnqueueOptions,
  EnqueueResult,
  Job,
  JobResult,
  QueueMetrics,
  Worker,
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
> extends Readonly<JobOptions> {
  readonly _tag: "EffectJobDefinition";
  readonly name: TName;
  readonly schema: TSchema;
  readonly handler: (
    job: Job<TSchema["Type"], TName>,
  ) => Effect.Effect<HandlerSuccess, E, R>;
}

// biome-ignore lint/suspicious/noExplicitAny: variance escape hatch
export type AnyEffectJob = EffectJobDefinition<any, any, any, any>;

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
  E = never,
  R = never,
>(
  name: TName,
  definition: JobOptions & {
    schema: TSchema;
    handler: (
      job: Job<TSchema["Type"], TName>,
    ) => Effect.Effect<HandlerSuccess, E, R>;
  },
): EffectJobDefinition<TName, TSchema, E, R> {
  if (!name) {
    throw new Error("Job name must be a non-empty string.");
  }
  return Object.freeze({ ...definition, name, _tag: "EffectJobDefinition" });
}

// The core client stores payloads as given, so it takes the JSON-encoded
// form (`Schema.toCodecJson`), not the schema's `Type`.
type CoreJobOf<D> =
  D extends EffectJobDefinition<infer TName, infer TSchema, infer _E, infer _R>
    ? JobDefinition<TName, Schema.Json, TSchema["Type"]>
    : never;

export interface SkiplaneService<J extends readonly AnyEffectJob[]> {
  /**
   * The underlying promise client, e.g. for `client.on("jobFailed", ...)`.
   * Its `enqueue` takes already-encoded JSON payloads; prefer the service's
   * `enqueue`, which encodes `Date`, `BigInt`, etc. for you.
   */
  readonly client: Skiplane<readonly CoreJobOf<J[number]>[]>;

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
    options?: Omit<WorkOptions<J[number]["name"]>, "signal">,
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

export interface EffectSkiplaneOptions<J extends readonly AnyEffectJob[]>
  extends Omit<
    SkiplaneOptions<readonly AnyJobDefinition[]>,
    "jobs" | "schedules"
  > {
  jobs: J;
}

const attempt = <A>(operation: string, run: () => Promise<A>) =>
  Effect.tryPromise({
    try: run,
    catch: (cause) => new SkiplaneError({ operation, cause }),
  });

/**
 * Builds the service. Handlers run with the services captured here, and the
 * client (workers, LISTEN connection, owned pool) is closed with the scope.
 */
export const make = <const J extends readonly AnyEffectJob[]>(
  options: EffectSkiplaneOptions<J>,
): Effect.Effect<SkiplaneService<J>, never, Scope.Scope | RequirementsOf<J>> =>
  Effect.gen(function* () {
    const context = yield* Effect.context<RequirementsOf<J>>();
    const runExit = Effect.runPromiseExitWith(context);
    const definitions = new Map<string, AnyEffectJob>(
      options.jobs.map((job) => [job.name, job]),
    );
    const codecs = new Map<string, Schema.Codec<unknown, unknown>>(
      options.jobs.map((job) => [
        job.name,
        Schema.toCodecJson(job.schema) as unknown as Schema.Codec<
          unknown,
          unknown
        >,
      ]),
    );
    const codecOf = (name: string) =>
      codecs.get(name) as Schema.Codec<unknown, unknown>;

    const coreJobs = options.jobs.map((definition): AnyJobDefinition => {
      const {
        _tag,
        schema: _schema,
        handler,
        name,
        ...jobOptions
      } = definition;
      return defineCoreJob(name as string, {
        ...jobOptions,
        schema: Schema.toStandardSchemaV1(codecOf(name)),
        handler: async (job, { signal }) => {
          const exit = await runExit(
            handler(job).pipe(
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
            return exit.value ?? undefined;
          }
          throw Cause.squash(exit.cause);
        },
      });
    });

    const client = yield* Effect.acquireRelease(
      Effect.sync(() => new Skiplane({ ...options, jobs: coreJobs })),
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

    const service = {
      client,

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
            client.enqueue(definition.name, encoded, {
              ...opts,
              [SKIP_ENQUEUE_VALIDATION]: true,
            } as EnqueueOptions),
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
            client.enqueueMany(definition.name, encoded, {
              ...opts,
              [SKIP_ENQUEUE_VALIDATION]: true,
            } as Omit<EnqueueOptions, "dedupeKey">),
          );
        }),

      work: (opts?: Omit<WorkOptions<string, never>, "workflows" | "signal">) =>
        Effect.acquireRelease(
          Effect.sync(() => client.work(opts)),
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
      ) => attempt("prune", () => client.prune(opts)),
      metrics: (kind?: string) =>
        attempt("metrics", () => client.metrics(kind)),
      runMigrations: attempt("runMigrations", () => client.runMigrations()),
      migrationStatus: attempt("migrationStatus", () =>
        client.migrationStatus(),
      ),
      verifyMigrations: attempt("verifyMigrations", () =>
        client.verifyMigrations(),
      ),
    };

    return service as unknown as SkiplaneService<J>;
  });

/**
 * ```ts
 * const jobs = [sendEmail, buildReport] as const;
 * class Jobs extends Context.Service<Jobs, SkiplaneService<typeof jobs>>()("app/Jobs") {}
 * const JobsLive = SkiplaneEffect.layer(Jobs, { jobs, pool })
 * ```
 */
export const layer = <I, const J extends readonly AnyEffectJob[]>(
  tag: Context.Key<I, SkiplaneService<J>>,
  options: EffectSkiplaneOptions<J>,
): Layer.Layer<I, never, RequirementsOf<J>> => Layer.effect(tag, make(options));

/** A layer that runs a worker for as long as it is alive. */
export const workerLayer = <I, J extends readonly AnyEffectJob[]>(
  tag: Context.Key<I, SkiplaneService<J>>,
  options?: Omit<WorkOptions<J[number]["name"]>, "signal">,
): Layer.Layer<never, never, I> =>
  Layer.effectDiscard(
    Effect.flatMap(Effect.service(tag), (skiplane) => skiplane.work(options)),
  );
