import type {
  NewWorkflow,
  PgWorkflowStore,
  SignalResult,
} from "./internal/pg-workflow-store.js";
import { PgWorkflowStore as Store } from "./internal/pg-workflow-store.js";
import { clampInt, MAX_INT4, MAX_TIMER_MS, MIN_INT4 } from "./internal/sql.js";
import { validatePayload } from "./internal/standard-schema.js";
import { traced } from "./internal/traced.js";
import { encodeStepOutput } from "./internal/workflow-runner.js";
import type { SkiplaneTelemetry } from "./telemetry.js";
import type { Queryable } from "./types.js";
import type {
  AnyWorkflowDefinition,
  WorkflowInputOf,
  WorkflowRunOf,
  WorkflowStatus,
} from "./workflow-types.js";

export type { SignalResult };

export interface StartWorkflowOptions {
  /**
   * Your own id (a UUID). Starting the same id again returns the existing
   * workflow with `deduplicated: true`, whatever its status: "start once, ever".
   */
  id?: string;
  /** Absolute start time. Mutually exclusive with `delayMs`. */
  runAt?: Date;
  /** Delay relative to the database clock. */
  delayMs?: number;
  /** Higher runs first. Default: the workflow's `priority`, else 0. */
  priority?: number;
  /** Consecutive failed turns before it fails. Default: the workflow's, else `defaultMaxAttempts`. */
  maxAttempts?: number;
  /**
   * While a workflow with the same name and key is queued, running or
   * waiting, `start` returns its id (`deduplicated: true`) instead.
   */
  dedupeKey?: string;
  /** Start inside your transaction: the workflow exists only if you COMMIT. */
  client?: Queryable;
}

export interface StartWorkflowResult {
  id: string;
  deduplicated: boolean;
}

export interface WorkflowMetrics {
  name: string | null;
  statusCounts: Record<WorkflowStatus, number>;
  /** `running` workflows whose lease expired and that have not been reaped yet. */
  stalled: number;
  oldestQueuedAt: Date | null;
}

const TERMINAL: readonly WorkflowStatus[] = [
  "completed",
  "failed",
  "cancelled",
];
const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

interface Deps {
  store: PgWorkflowStore;
  definitions: ReadonlyMap<string, AnyWorkflowDefinition>;
  defaultMaxAttempts: number;
  telemetry?: SkiplaneTelemetry;
  ensureMigrations: () => Promise<void>;
  assertOpen: (operation: string) => void;
}

type Defs<W extends readonly AnyWorkflowDefinition[]> = W[number];
type Names<W extends readonly AnyWorkflowDefinition[]> = Defs<W>["name"];

/** `skiplane.workflows`: start, signal, inspect and manage workflows. */
export class WorkflowClient<const W extends readonly AnyWorkflowDefinition[]> {
  public constructor(private readonly deps: Deps) {}

  public start<D extends Defs<W>>(
    workflow: D,
    input: WorkflowInputOf<D>,
    options?: StartWorkflowOptions,
  ): Promise<StartWorkflowResult>;
  public start<N extends Names<W>>(
    name: N,
    input: WorkflowInputOf<Extract<Defs<W>, { name: N }>>,
    options?: StartWorkflowOptions,
  ): Promise<StartWorkflowResult>;
  public async start(
    workflow: AnyWorkflowDefinition | string,
    input: unknown,
    options: StartWorkflowOptions = {},
  ): Promise<StartWorkflowResult> {
    this.deps.assertOpen("workflows.start");
    const definition = this.resolve(workflow);
    if (options.runAt && options.delayMs !== undefined) {
      throw new Error("Pass either runAt or delayMs, not both.");
    }
    if (options.id !== undefined && !UUID_PATTERN.test(options.id)) {
      throw new TypeError("A workflow id must be a UUID.");
    }
    if (definition.schema) {
      await validatePayload(definition.schema, input);
    }
    const row = {
      id: options.id ?? null,
      name: definition.name,
      input,
      priority: clampInt(
        "priority",
        options.priority,
        definition.priority ?? 0,
        MIN_INT4,
        MAX_INT4,
      ),
      maxAttempts: clampInt(
        "maxAttempts",
        options.maxAttempts,
        definition.maxAttempts ?? this.deps.defaultMaxAttempts,
        1,
        MAX_INT4,
      ),
      dedupeKey: options.dedupeKey ?? null,
      runAt: options.runAt ?? null,
      delayMs: clampInt("delayMs", options.delayMs, 0, 0),
      parentId: null,
      parentStepKey: null,
    };
    await this.deps.ensureMigrations();
    const telemetry = this.deps.telemetry;
    if (telemetry) {
      return traced(
        telemetry.enqueue({
          type: "workflow",
          name: definition.name,
          operation: "start",
          count: 1,
        }),
        (scope) =>
          this.insertOne(
            definition,
            { ...row, traceContext: scope.carrier },
            options,
          ),
        (result) => ({
          outcome: result.deduplicated ? "deduplicated" : "completed",
          attributes: { "skiplane.workflow.id": result.id },
        }),
      );
    }
    return this.insertOne(definition, row, options);
  }

  private async insertOne(
    definition: AnyWorkflowDefinition,
    row: NewWorkflow,
    options: StartWorkflowOptions,
  ): Promise<StartWorkflowResult> {
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const { ids, inserted } = await this.deps.store.insert(
        [row],
        options.client,
      );
      const id = ids[0] as string;
      if (inserted.has(id)) {
        return { id, deduplicated: false };
      }
      if (
        options.id !== undefined &&
        (await this.deps.store.exists(options.id, options.client))
      ) {
        return { id: options.id, deduplicated: true };
      }
      if (row.dedupeKey !== null) {
        const existing = await this.deps.store.findActiveByDedupeKey(
          definition.name,
          row.dedupeKey,
          options.client,
        );
        if (existing) {
          return { id: existing, deduplicated: true };
        }
      }
    }
    throw new Error(`Could not start workflow ${definition.name}.`);
  }

  /**
   * Delivers a signal. It is stored even if the workflow isn't waiting yet,
   * and consumed in order by `ctx.waitForSignal(key, name)`. A `dedupeKey`
   * makes redelivery (webhook retries) harmless. Throws
   * `WorkflowNotFoundError` for an unknown id; a finished workflow gets
   * `delivered: false`.
   */
  public async signal(
    id: string,
    name: string,
    payload?: unknown,
    options: { dedupeKey?: string; client?: Queryable } = {},
  ): Promise<SignalResult> {
    this.deps.assertOpen("workflows.signal");
    if (!name) {
      throw new TypeError("A signal name must be a non-empty string.");
    }
    const encoded = encodeStepOutput(payload);
    await this.deps.ensureMigrations();
    return this.deps.store.signal(
      id,
      name,
      encoded,
      options.dedupeKey ?? null,
      options.client,
    );
  }

  /** The workflow with its steps; input and output decoded by its schemas. */
  public async get(id: string): Promise<WorkflowRunOf<Defs<W>> | null> {
    this.deps.assertOpen("workflows.get");
    await this.deps.ensureMigrations();
    const found = await this.deps.store.get(id);
    if (!found) {
      return null;
    }
    const run = Store.toRun(found.row);
    const definition = this.deps.definitions.get(run.name);
    if (definition?.schema) {
      run.input = await validatePayload(definition.schema, run.input).catch(
        () => run.input,
      );
    }
    if (definition?.output && run.status === "completed") {
      run.output = await validatePayload(definition.output, run.output).catch(
        () => run.output,
      );
    }
    return {
      ...run,
      steps: found.steps.map((s) => Store.toStep(s)),
    } as WorkflowRunOf<Defs<W>>;
  }

  /**
   * Resolves once the workflow is completed, failed or cancelled (check
   * `status`). Polls every `pollIntervalMs` (default 100). Rejects after
   * `timeoutMs`, if given, or when `signal` aborts.
   */
  public async waitForResult(
    id: string,
    options: {
      timeoutMs?: number;
      pollIntervalMs?: number;
      signal?: AbortSignal;
    } = {},
  ): Promise<WorkflowRunOf<Defs<W>>> {
    this.deps.assertOpen("workflows.waitForResult");
    const interval = clampInt(
      "pollIntervalMs",
      options.pollIntervalMs,
      100,
      10,
      MAX_TIMER_MS,
    );
    const deadline =
      options.timeoutMs !== undefined
        ? Date.now() + clampInt("timeoutMs", options.timeoutMs, 0, 0)
        : Number.POSITIVE_INFINITY;
    await this.deps.ensureMigrations();
    for (;;) {
      options.signal?.throwIfAborted();
      const status = await this.deps.store.getStatus(id);
      if (status === null) {
        throw new Error(`Workflow ${id} does not exist.`);
      }
      if (TERMINAL.includes(status)) {
        return (await this.get(id)) as WorkflowRunOf<Defs<W>>;
      }
      if (Date.now() >= deadline) {
        throw new Error(
          `Timed out waiting for workflow ${id} (status ${status}).`,
        );
      }
      await new Promise((resolve) =>
        setTimeout(
          resolve,
          Math.min(interval, Math.max(0, deadline - Date.now())),
        ),
      );
    }
  }

  /**
   * Cancels a queued or waiting workflow, or asks a running one to stop (its
   * `ctx.signal` aborts with `WorkflowCancelledError` at the next heartbeat).
   * Running child workflows are cancelled too. False if it already finished.
   */
  public async cancel(id: string): Promise<boolean> {
    this.deps.assertOpen("workflows.cancel");
    await this.deps.ensureMigrations();
    return this.deps.store.cancel(id);
  }

  /** Deletes finished workflows (with their steps and signals) older than `olderThanMs`. */
  public async prune(options: {
    olderThanMs: number;
    statuses?: readonly Extract<
      WorkflowStatus,
      "completed" | "failed" | "cancelled"
    >[];
    name?: Names<W>;
    batchSize?: number;
  }): Promise<number> {
    this.deps.assertOpen("workflows.prune");
    const olderThanMs = clampInt("olderThanMs", options.olderThanMs, 0, 0);
    const batchSize = clampInt(
      "batchSize",
      options.batchSize,
      1_000,
      1,
      MAX_INT4,
    );
    await this.deps.ensureMigrations();
    return this.deps.store.prune({
      olderThanMs,
      statuses: options.statuses ?? ["completed", "cancelled"],
      name: options.name ?? null,
      batchSize,
    });
  }

  public async metrics(name?: Names<W>): Promise<WorkflowMetrics> {
    this.deps.assertOpen("workflows.metrics");
    await this.deps.ensureMigrations();
    const m = await this.deps.store.metrics(name ?? null);
    return {
      name: name ?? null,
      statusCounts: m.counts,
      stalled: m.stalled,
      oldestQueuedAt: m.oldestQueuedAt,
    };
  }

  private resolve(
    workflow: AnyWorkflowDefinition | string,
  ): AnyWorkflowDefinition {
    const name = typeof workflow === "string" ? workflow : workflow.name;
    const definition = this.deps.definitions.get(name);
    if (
      !definition ||
      (typeof workflow !== "string" && definition !== workflow)
    ) {
      throw new Error(
        `Workflow "${name}" is not registered with this Skiplane.`,
      );
    }
    return definition;
  }
}
