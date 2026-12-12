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
> extends Readonly<JobOptions> {
  readonly name: TName;
  readonly schema?: StandardSchemaV1<TInput, TPayload>;
  readonly handler: JobHandler<TPayload, TName>;
  /** Type-only carrier for inference; never set at runtime. */
  readonly "~types"?: { input: TInput; payload: TPayload };
}

// biome-ignore lint/suspicious/noExplicitAny: variance escape hatch for collections of definitions
export type AnyJobDefinition = JobDefinition<any, any, any>;

export type InputOf<D extends AnyJobDefinition> = NonNullable<
  D["~types"]
>["input"];
export type PayloadOf<D extends AnyJobDefinition> = NonNullable<
  D["~types"]
>["payload"];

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
>(
  name: TName,
  definition: JobOptions & {
    schema: TSchema;
    handler: JobHandler<StandardSchemaV1.InferOutput<TSchema>, TName>;
  },
): JobDefinition<
  TName,
  StandardSchemaV1.InferInput<TSchema>,
  StandardSchemaV1.InferOutput<TSchema>
>;
export function defineJob<const TName extends string, TPayload = unknown>(
  name: TName,
  definition: JobOptions & {
    schema?: undefined;
    handler: JobHandler<TPayload, TName>;
  },
): JobDefinition<TName, TPayload, TPayload>;
export function defineJob(
  name: string,
  definition: JobOptions & {
    schema?: StandardSchemaV1;
    handler: JobHandler<unknown>;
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
