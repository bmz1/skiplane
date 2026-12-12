import type { StandardSchemaV1 } from "./internal/standard-schema.js";
import type {
  Backoff,
  FailResult,
  Job,
  JobHandler,
  RetryResult,
} from "./types.js";

export interface JobOptions {
  /** Attempts before the job is marked `failed`. Default: `SkiplaneOptions.defaultMaxAttempts`. */
  maxAttempts?: number;
  /** Delay before retrying a thrown error. Default: `exponentialBackoff()`. */
  backoff?: Backoff;
  /** Aborts `ctx.signal` with a `JobTimeoutError` after this many ms. */
  timeoutMs?: number;
  /** Default priority for this kind; higher runs first. Default 0. */
  priority?: number;
  /** Delete the row on success instead of keeping it as `completed`. */
  removeOnComplete?: boolean;
}

/**
 * A job kind without its handler: name, schema and options. Enough to
 * enqueue it, so producers can import it without pulling in handler code.
 * Attach the handler where jobs run with `contract.handle(fn)`.
 */
export interface JobContract<
  TName extends string = string,
  TInput = unknown,
  TPayload = TInput,
  TOutput = void,
> extends Readonly<JobOptions> {
  readonly name: TName;
  readonly schema?: StandardSchemaV1<TInput, TPayload>;
  /**
   * Validates what the handler returns. The result is stored on the job
   * (`getJob(id).output`) and handed to a workflow that `ctx.invokeJob`ed it.
   */
  readonly output?: StandardSchemaV1<unknown, TOutput>;
  /** Type-only carrier for inference; never set at runtime. */
  readonly "~types"?: { input: TInput; payload: TPayload; output: TOutput };
}

/** A job kind with its handler: what a worker needs to run it. */
export interface JobDefinition<
  TName extends string = string,
  TInput = unknown,
  TPayload = TInput,
  TOutput = void,
> extends JobContract<TName, TInput, TPayload, TOutput> {
  // biome-ignore lint/suspicious/noExplicitAny: the handler's own return type is erased here
  readonly handler: JobHandler<TPayload, TName, any>;
}

/** What `defineJob` returns without a `handler`. */
export interface UnhandledJob<
  TName extends string = string,
  TInput = unknown,
  TPayload = TInput,
  TOutput = void,
  /** What the handler returns: the `output` schema's input. */
  TReturn = TOutput,
> extends JobContract<TName, TInput, TPayload, TOutput> {
  /**
   * The same job with its handler attached. Register either one with a
   * `Skiplane`, and enqueue with either: they name the same kind.
   *
   * ```ts
   * export const sendEmailJob = sendEmail.handle(async (job, { signal }) => {
   *   await mailer.send(job.payload, { signal });
   * });
   * ```
   */
  handle(
    handler: JobHandler<TPayload, TName, TReturn>,
  ): JobDefinition<TName, TInput, TPayload, TOutput>;
}

// biome-ignore lint/suspicious/noExplicitAny: variance escape hatch for collections of definitions
export type AnyJobDefinition = JobDefinition<any, any, any, any>;
// biome-ignore lint/suspicious/noExplicitAny: variance escape hatch for collections of contracts
export type AnyJobContract = JobContract<any, any, any, any>;

export type InputOf<D extends AnyJobContract> = NonNullable<
  D["~types"]
>["input"];
export type PayloadOf<D extends AnyJobContract> = NonNullable<
  D["~types"]
>["payload"];
/**
 * What `ctx.invokeJob` resolves with: the `output` schema's output, else the
 * handler's return type (as JSON: a `Date` arrives as a string).
 */
export type OutputOf<D extends AnyJobContract> = NonNullable<
  D["~types"]
>["output"];

/** Distributes over a union of definitions: a `Job` discriminated by `kind`. */
export type JobOf<D extends AnyJobContract> = D extends AnyJobContract
  ? Job<PayloadOf<D>, D["name"]>
  : never;

export type DefinitionByName<
  D extends AnyJobContract,
  N extends string,
> = Extract<D, { name: N }>;

/** Names of the kinds in `D` that carry a handler. */
export type HandledNameOf<D extends AnyJobContract> = D extends {
  readonly handler: unknown;
}
  ? D["name"]
  : never;

const CONTRACT = Symbol.for("skiplane.jobContract");

/** The contract a definition was made from with `.handle()`, else itself. */
export function contractOf(definition: AnyJobContract): AnyJobContract {
  return (
    (definition as { [CONTRACT]?: AnyJobContract })[CONTRACT] ?? definition
  );
}

export function hasHandler(
  definition: AnyJobContract,
): definition is AnyJobDefinition {
  return typeof (definition as { handler?: unknown }).handler === "function";
}

/**
 * Declare a job kind. With a `schema`, the enqueue input and handler payload
 * types are inferred from it; without one, annotate the handler's `job` param.
 *
 * ```ts
 * const sendEmail = defineJob("email.send", {
 *   schema: z.object({ to: z.email() }),
 *   handler: async (job, { signal }) => mailer.send(job.payload, { signal }),
 * });
 * ```
 *
 * Leave out `handler` to get a contract that producers can import without the
 * handler's dependencies, and attach the handler with `.handle(fn)` where jobs
 * run. Without a schema, pass the payload type: `defineJob<"x", Payload>("x")`.
 * Add an `output` schema to validate and store what the handler returns.
 */
export function defineJob<
  const TName extends string,
  TSchema extends StandardSchemaV1,
  TOutputSchema extends StandardSchemaV1,
>(
  name: TName,
  definition: JobOptions & {
    schema: TSchema;
    output: TOutputSchema;
    handler: JobHandler<
      StandardSchemaV1.InferOutput<TSchema>,
      TName,
      StandardSchemaV1.InferInput<TOutputSchema>
    >;
  },
): JobDefinition<
  TName,
  StandardSchemaV1.InferInput<TSchema>,
  StandardSchemaV1.InferOutput<TSchema>,
  StandardSchemaV1.InferOutput<TOutputSchema>
>;
export function defineJob<
  const TName extends string,
  TSchema extends StandardSchemaV1,
  TOutput = void,
>(
  name: TName,
  definition: JobOptions & {
    schema: TSchema;
    output?: undefined;
    handler: JobHandler<StandardSchemaV1.InferOutput<TSchema>, TName, TOutput>;
  },
): JobDefinition<
  TName,
  StandardSchemaV1.InferInput<TSchema>,
  StandardSchemaV1.InferOutput<TSchema>,
  TOutput
>;
export function defineJob<
  const TName extends string,
  TSchema extends StandardSchemaV1,
  TOutputSchema extends StandardSchemaV1,
>(
  name: TName,
  definition: JobOptions & {
    schema: TSchema;
    output: TOutputSchema;
    handler?: undefined;
  },
): UnhandledJob<
  TName,
  StandardSchemaV1.InferInput<TSchema>,
  StandardSchemaV1.InferOutput<TSchema>,
  StandardSchemaV1.InferOutput<TOutputSchema>,
  StandardSchemaV1.InferInput<TOutputSchema>
>;
export function defineJob<
  const TName extends string,
  TSchema extends StandardSchemaV1,
>(
  name: TName,
  definition: JobOptions & {
    schema: TSchema;
    output?: undefined;
    handler?: undefined;
  },
): UnhandledJob<
  TName,
  StandardSchemaV1.InferInput<TSchema>,
  StandardSchemaV1.InferOutput<TSchema>
>;
export function defineJob<
  const TName extends string,
  TOutputSchema extends StandardSchemaV1,
  TPayload = unknown,
>(
  name: TName,
  definition: JobOptions & {
    schema?: undefined;
    output: TOutputSchema;
    handler: JobHandler<
      TPayload,
      TName,
      StandardSchemaV1.InferInput<TOutputSchema>
    >;
  },
): JobDefinition<
  TName,
  TPayload,
  TPayload,
  StandardSchemaV1.InferOutput<TOutputSchema>
>;
export function defineJob<
  const TName extends string,
  TPayload = unknown,
  TOutput = void,
>(
  name: TName,
  definition: JobOptions & {
    schema?: undefined;
    output?: undefined;
    handler: JobHandler<TPayload, TName, TOutput>;
  },
): JobDefinition<TName, TPayload, TPayload, TOutput>;
export function defineJob<
  const TName extends string,
  TOutputSchema extends StandardSchemaV1,
  TPayload = unknown,
>(
  name: TName,
  definition: JobOptions & {
    schema?: undefined;
    output: TOutputSchema;
    handler?: undefined;
  },
): UnhandledJob<
  TName,
  TPayload,
  TPayload,
  StandardSchemaV1.InferOutput<TOutputSchema>,
  StandardSchemaV1.InferInput<TOutputSchema>
>;
export function defineJob<
  const TName extends string,
  TPayload = unknown,
  TOutput = void,
>(
  name: TName,
  definition?: JobOptions & {
    schema?: undefined;
    output?: undefined;
    handler?: undefined;
  },
): UnhandledJob<TName, TPayload, TPayload, TOutput>;
export function defineJob(
  name: string,
  definition: JobOptions & {
    schema?: StandardSchemaV1;
    output?: StandardSchemaV1;
    handler?: JobHandler<unknown, string, unknown>;
  } = {},
): AnyJobContract {
  if (!name) {
    throw new Error("Job name must be a non-empty string.");
  }
  if (definition.handler !== undefined) {
    if (typeof definition.handler !== "function") {
      throw new Error(`Job "${name}": handler must be a function.`);
    }
    return Object.freeze({ ...definition, name });
  }
  const { handler: _handler, ...options } = definition;
  const contract: UnhandledJob<string, unknown, unknown, unknown> =
    Object.freeze({
      ...options,
      name,
      handle(handler: JobHandler<unknown, string, unknown>): AnyJobDefinition {
        if (typeof handler !== "function") {
          throw new Error(`Job "${name}": handler must be a function.`);
        }
        return Object.freeze({
          ...options,
          name,
          handler,
          [CONTRACT]: contract,
        }) as AnyJobDefinition;
      },
    });
  return contract;
}

const RESULT = Symbol.for("skiplane.jobResult");

/**
 * Reschedule the job (e.g. on HTTP 429). By default this does not consume an
 * attempt, so it can be used for back-pressure without exhausting retries.
 */
export function retry(
  options: { delayMs?: number; reason?: string; countAttempt?: boolean } = {},
): RetryResult {
  if (!Number.isFinite(options.delayMs ?? 0)) {
    throw new RangeError("delayMs must be a finite number.");
  }
  return {
    [RESULT]: true,
    type: "retry",
    delayMs: Math.max(0, options.delayMs ?? 0),
    reason: options.reason ?? null,
    countAttempt: options.countAttempt ?? false,
  } as unknown as RetryResult;
}

/** Fail the job permanently, without using remaining attempts. */
export function fail(reason: string | Error): FailResult {
  return {
    [RESULT]: true,
    type: "fail",
    reason: reason instanceof Error ? reason.message : reason,
  } as unknown as FailResult;
}

/**
 * `min(maxMs, baseMs * 2^(attempt-1))`, with "equal jitter" by default
 * (half fixed, half random) to avoid synchronized retry storms.
 */
export function exponentialBackoff(
  options: { baseMs?: number; maxMs?: number; jitter?: boolean } = {},
): Backoff {
  const baseMs = options.baseMs ?? 1_000;
  const maxMs = options.maxMs ?? 60_000;
  const jitter = options.jitter ?? true;
  return (attempt) => {
    const delay = Math.min(maxMs, baseMs * 2 ** Math.max(0, attempt - 1));
    return jitter ? delay / 2 + Math.random() * (delay / 2) : delay;
  };
}

export function isJobResult(value: unknown): value is RetryResult | FailResult {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as { [RESULT]?: unknown })[RESULT] === true
  );
}
