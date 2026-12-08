import type { StandardSchemaV1 } from "./internal/standard-schema.js";
import type {
  AnyWorkflowDefinition,
  WorkflowDefinition,
  WorkflowHandler,
  WorkflowOptions,
} from "./workflow-types.js";

/**
 * Declare a durable workflow: a handler made of checkpointed steps that
 * survives crashes, deploys and waits of any length.
 *
 * ```ts
 * const onboard = defineWorkflow("user.onboard", {
 *   schema: z.object({ userId: z.string() }),
 *   handler: async ({ input }, ctx) => {
 *     const user = await ctx.step("load", () => users.get(input.userId));
 *     await ctx.sleep("nudge-delay", { delayMs: 3 * DAY });
 *     await ctx.step("nudge", ({ idempotencyKey }) => mailer.nudge(user, { idempotencyKey }));
 *     return { nudged: true };
 *   },
 * });
 * ```
 *
 * Every `ctx` call takes a key that must be unique within the workflow and
 * mean the same work on every run: the handler re-runs from the top on each
 * turn, and keys are how finished work is found again. Code between steps
 * re-runs too, so side effects belong in steps.
 */
export function defineWorkflow<
  const TName extends string,
  TSchema extends StandardSchemaV1,
  TOutputSchema extends StandardSchemaV1,
>(
  name: TName,
  definition: WorkflowOptions & {
    schema: TSchema;
    output: TOutputSchema;
    handler: WorkflowHandler<
      StandardSchemaV1.InferOutput<TSchema>,
      StandardSchemaV1.InferInput<TOutputSchema>,
      TName
    >;
  },
): WorkflowDefinition<
  TName,
  StandardSchemaV1.InferInput<TSchema>,
  StandardSchemaV1.InferOutput<TSchema>,
  StandardSchemaV1.InferOutput<TOutputSchema>
>;
export function defineWorkflow<
  const TName extends string,
  TSchema extends StandardSchemaV1,
  TOutput = void,
>(
  name: TName,
  definition: WorkflowOptions & {
    schema: TSchema;
    output?: undefined;
    handler: WorkflowHandler<
      StandardSchemaV1.InferOutput<TSchema>,
      TOutput,
      TName
    >;
  },
): WorkflowDefinition<
  TName,
  StandardSchemaV1.InferInput<TSchema>,
  StandardSchemaV1.InferOutput<TSchema>,
  TOutput
>;
export function defineWorkflow<
  const TName extends string,
  TOutputSchema extends StandardSchemaV1,
  TInput = unknown,
>(
  name: TName,
  definition: WorkflowOptions & {
    schema?: undefined;
    output: TOutputSchema;
    handler: WorkflowHandler<
      TInput,
      StandardSchemaV1.InferInput<TOutputSchema>,
      TName
    >;
  },
): WorkflowDefinition<
  TName,
  TInput,
  TInput,
  StandardSchemaV1.InferOutput<TOutputSchema>
>;
export function defineWorkflow<
  const TName extends string,
  TInput = unknown,
  TOutput = void,
>(
  name: TName,
  definition: WorkflowOptions & {
    schema?: undefined;
    output?: undefined;
    handler: WorkflowHandler<TInput, TOutput, TName>;
  },
): WorkflowDefinition<TName, TInput, TInput, TOutput>;
export function defineWorkflow(
  name: string,
  definition: WorkflowOptions & {
    schema?: StandardSchemaV1;
    output?: StandardSchemaV1;
    handler: WorkflowHandler<unknown, unknown>;
  },
): AnyWorkflowDefinition {
  if (!name) {
    throw new Error("Workflow name must be a non-empty string.");
  }
  return Object.freeze({ ...definition, name, type: "workflow" as const });
}

export function isWorkflowDefinition(
  value: unknown,
): value is AnyWorkflowDefinition {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as { type?: unknown }).type === "workflow"
  );
}
