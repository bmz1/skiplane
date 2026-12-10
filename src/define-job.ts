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

export interface JobDefinition<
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
  // biome-ignore lint/suspicious/noExplicitAny: the handler's own return type is erased here
  readonly handler: JobHandler<TPayload, TName, any>;
  /** Type-only carrier for inference; never set at runtime. */
  readonly "~types"?: { input: TInput; payload: TPayload; output: TOutput };
}

// biome-ignore lint/suspicious/noExplicitAny: variance escape hatch for collections of definitions
export type AnyJobDefinition = JobDefinition<any, any, any, any>;

export type InputOf<D extends AnyJobDefinition> = NonNullable<
  D["~types"]
>["input"];
export type PayloadOf<D extends AnyJobDefinition> = NonNullable<
  D["~types"]
>["payload"];
/**
 * What `ctx.invokeJob` resolves with: the `output` schema's output, else the
 * handler's return type (as JSON: a `Date` arrives as a string).
 */
export type OutputOf<D extends AnyJobDefinition> = NonNullable<
  D["~types"]
>["output"];

/** Distributes over a union of definitions: a `Job` discriminated by `kind`. */
export type JobOf<D extends AnyJobDefinition> = D extends AnyJobDefinition
  ? Job<PayloadOf<D>, D["name"]>
  : never;

export type DefinitionByName<
  D extends AnyJobDefinition,
  N extends string,
> = Extract<D, { name: N }>;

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
export function defineJob(
  name: string,
  definition: JobOptions & {
    schema?: StandardSchemaV1;
    output?: StandardSchemaV1;
    handler: JobHandler<unknown, string, unknown>;
  },
): AnyJobDefinition {
  if (!name) {
    throw new Error("Job name must be a non-empty string.");
  }
  return Object.freeze({ ...definition, name });
}

const RESULT = Symbol.for("skiplane.jobResult");

/**
 * Reschedule the job (e.g. on HTTP 429). By default this does not consume an
 * attempt, so it can be used for back-pressure without exhausting retries.
 */
export function retry(
  options: { delayMs?: number; reason?: string; countAttempt?: boolean } = {},
): RetryResult {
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
