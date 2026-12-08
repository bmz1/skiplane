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

/**
 * The database schema is older than this version of Skiplane needs, and
 * `autoMigrate` is off. Apply the pending migrations (`npx skiplane migrate`,
 * `runMigrations()`, or the SQL from `npx skiplane sql`) and restart.
 */
export class SchemaNotMigratedError extends Error {
  public override readonly name = "SchemaNotMigratedError";
  public readonly currentVersion: number;
  public readonly requiredVersion: number;

  public constructor(details: {
    currentVersion: number;
    requiredVersion: number;
    migrationsTable: string;
  }) {
    super(
      `Migrations have not been run: ${details.migrationsTable} is at version ${details.currentVersion}, ` +
        `this version of Skiplane needs ${details.requiredVersion}. ` +
        `Apply them with \`npx skiplane migrate\`, runMigrations(), or the SQL from \`npx skiplane sql --after ${details.currentVersion}\`, ` +
        "or enable autoMigrate.",
    );
    this.currentVersion = details.currentVersion;
    this.requiredVersion = details.requiredVersion;
  }
}
