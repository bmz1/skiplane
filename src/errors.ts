export { PayloadValidationError } from "./internal/standard-schema.js";

/** A job's lease expired before its worker finished (crash, long GC pause, partition). */
export class StalledJobError extends Error {
  public override readonly name = "StalledJobError";
}

/** This worker no longer owns the job; its result was discarded. */
export class LeaseLostError extends Error {
  public override readonly name = "LeaseLostError";
}

export class JobTimeoutError extends Error {
  public override readonly name = "JobTimeoutError";
}

/** A handler returned `fail(reason)`. */
export class JobFailedError extends Error {
  public override readonly name = "JobFailedError";
}

export class DuplicateJobError extends Error {
  public override readonly name = "DuplicateJobError";
}
