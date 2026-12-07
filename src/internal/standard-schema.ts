/**
 * Vendored Standard Schema v1 interface (https://standardschema.dev).
 * Copying the types is the spec's recommended approach and keeps skiplane free
 * of a runtime dependency while accepting Zod, Valibot, ArkType, Effect Schema
 * (via `Schema.toStandardSchemaV1`) and any other compliant validator.
 */
export interface StandardSchemaV1<Input = unknown, Output = Input> {
  readonly "~standard": StandardSchemaV1.Props<Input, Output>;
}

export declare namespace StandardSchemaV1 {
  export interface Props<Input = unknown, Output = Input> {
    readonly version: 1;
    readonly vendor: string;
    readonly validate: (
      value: unknown,
    ) => Result<Output> | Promise<Result<Output>>;
    readonly types?: Types<Input, Output> | undefined;
  }

  export type Result<Output> = SuccessResult<Output> | FailureResult;

  export interface SuccessResult<Output> {
    readonly value: Output;
    readonly issues?: undefined;
  }

  export interface FailureResult {
    readonly issues: ReadonlyArray<Issue>;
  }

  export interface Issue {
    readonly message: string;
    readonly path?: ReadonlyArray<PropertyKey | PathSegment> | undefined;
  }

  export interface PathSegment {
    readonly key: PropertyKey;
  }

  export interface Types<Input = unknown, Output = Input> {
    readonly input: Input;
    readonly output: Output;
  }

  export type InferInput<S extends StandardSchemaV1> = NonNullable<
    S["~standard"]["types"]
  >["input"];

  export type InferOutput<S extends StandardSchemaV1> = NonNullable<
    S["~standard"]["types"]
  >["output"];
}

export class PayloadValidationError extends Error {
  public override readonly name = "PayloadValidationError";

  public constructor(
    public readonly issues: ReadonlyArray<StandardSchemaV1.Issue>,
  ) {
    super(
      `Invalid job payload: ${issues
        .map((issue) => {
          const path = issue.path
            ?.map((p) => String(typeof p === "object" ? p.key : p))
            .join(".");
          return path ? `${path}: ${issue.message}` : issue.message;
        })
        .join("; ")}`,
    );
  }
}

export async function validatePayload<O>(
  schema: StandardSchemaV1<unknown, O>,
  value: unknown,
): Promise<O> {
  const result = await schema["~standard"].validate(value);
  if (result.issues) {
    throw new PayloadValidationError(result.issues);
  }
  return result.value;
}
