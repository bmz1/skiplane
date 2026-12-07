import { randomUUID } from "node:crypto";
import { EventEmitter } from "node:events";
import { Pool } from "pg";

import { MigrationController } from "./internal/migration-controller.js";
import { PgQueueStore } from "./internal/pg-store.js";
import { assertValidIdentifier } from "./internal/sql.js";
import {
  type StandardSchemaV1,
  validatePayload,
} from "./internal/standard-schema.js";
import { type WorkerController, WorkerPool } from "./internal/worker-pool.js";
import type {
  Job,
  JobHandler,
  Queryable,
  QueueEventListener,
  QueueEventName,
  QueueMetrics,
} from "./types.js";

export interface JobQueueOptions {
  connectionString?: string;
  pool?: Pool;
  tableName?: string;
  queueName?: string;
  pollIntervalMs?: number;
  defaultMaxAttempts?: number;
  retryBackoff?: (attempt: number) => number;
  concurrency?: number;
  autoMigrate?: boolean;
  migrationsTableName?: string;
  /**
   * How long a claimed job stays reserved without a heartbeat before another
   * worker may re-claim it (crash recovery). Running jobs heartbeat every
   * `leaseMs / 3`. Default 30s.
   */
  leaseMs?: number;
}

/**
 * Kept separate from {@link JobQueueOptions} so that options objects typed
 * without a schema stay assignable to any `JobQueue<TPayload>`.
 */
export interface JobQueueSchemaOptions<TPayload, TInput = TPayload> {
  /**
   * Any Standard Schema (Zod, Valibot, ArkType, Effect `Schema.toStandardSchemaV1`).
   * Validates on `enqueue` and decodes before the handler runs; jobs whose
   * stored payload no longer matches fail permanently instead of retrying.
   */
  schema?: StandardSchemaV1<TInput, TPayload>;
}

export interface EnqueueOptions {
  id?: string;
  queueName?: string;
  runAt?: Date;
  maxAttempts?: number;
  /**
   * Enqueue on this client — typically a `PoolClient` inside your own
   * `BEGIN ... COMMIT` — so the job is only visible if your transaction
   * commits (transactional outbox).
   */
  client?: Queryable;
}

export interface WorkerOptions {
  concurrency?: number;
  signal?: AbortSignal;
  pollIntervalMs?: number;
  queueName?: string;
}

export type {
  Job,
  JobContext,
  JobHandler,
  JobStatus,
  Queryable,
  QueueMetrics,
} from "./types.js";
export type {
  QueueEvents,
  QueueEventListener,
  QueueEventName,
} from "./types.js";
export type { WorkerController } from "./internal/worker-pool.js";

interface QueueConfig {
  tableName: string;
  queueName: string;
  pollIntervalMs: number;
  defaultMaxAttempts: number;
  concurrency: number;
  autoMigrate: boolean;
  retryBackoff: (attempt: number) => number;
  migrationsTableName: string;
  leaseMs: number;
}

export class JobQueue<TPayload = unknown, TInput = TPayload>
  implements AsyncDisposable
{
  private readonly pool: Pool;
  private readonly ownsPool: boolean;
  private readonly config: QueueConfig;
  private readonly store: PgQueueStore<TPayload>;
  private readonly migrations: MigrationController;
  private readonly events = new EventEmitter();
  private readonly schema?: StandardSchemaV1<TInput, TPayload>;
  private workerPool?: WorkerPool<TPayload>;

  public constructor(
    options: JobQueueOptions & JobQueueSchemaOptions<TPayload, TInput> = {},
  ) {
    const pool = options.pool;
    const connectionString =
      options.connectionString ??
      process.env.POSTGRES_URL ??
      process.env.DATABASE_URL;

    if (!pool && !connectionString) {
      throw new Error(
        "A connection string is required when no Pool instance is provided.",
      );
    }

    this.pool = pool ?? new Pool({ connectionString });
    this.ownsPool = pool === undefined;

    const tableName = options.tableName ?? "skiplane_jobs";
    const migrationsTableName =
      options.migrationsTableName ?? `${tableName}_migrations`;

    assertValidIdentifier(tableName);
    assertValidIdentifier(migrationsTableName);

    this.config = {
      tableName,
      queueName: options.queueName ?? "default",
      pollIntervalMs: Math.max(10, options.pollIntervalMs ?? 200),
      defaultMaxAttempts: Math.max(1, options.defaultMaxAttempts ?? 5),
      concurrency: Math.max(1, options.concurrency ?? 1),
      autoMigrate: options.autoMigrate ?? true,
      retryBackoff:
        options.retryBackoff ??
        ((attempt) => Math.min(60000, 2 ** (attempt - 1) * 1000)),
      migrationsTableName,
      leaseMs: Math.max(100, options.leaseMs ?? 30_000),
    };
    this.schema = options.schema;

    this.store = new PgQueueStore<TPayload>(this.pool, {
      tableName: this.config.tableName,
      defaultMaxAttempts: this.config.defaultMaxAttempts,
    });

    this.migrations = new MigrationController(
      this.pool,
      this.store as PgQueueStore<unknown>,
      {
        migrationsTableName: this.config.migrationsTableName,
        defaultMaxAttempts: this.config.defaultMaxAttempts,
      },
    );
  }

  public on<K extends QueueEventName<TPayload>>(
    event: K,
    listener: QueueEventListener<TPayload, K>,
  ): this {
    this.events.on(event as string, listener as (...args: unknown[]) => void);
    return this;
  }

  public off<K extends QueueEventName<TPayload>>(
    event: K,
    listener: QueueEventListener<TPayload, K>,
  ): this {
    this.events.off(event as string, listener as (...args: unknown[]) => void);
    return this;
  }

  public once<K extends QueueEventName<TPayload>>(
    event: K,
    listener: QueueEventListener<TPayload, K>,
  ): this {
    this.events.once(event as string, listener as (...args: unknown[]) => void);
    return this;
  }

  public async runMigrations(): Promise<void> {
    await this.migrations.ensure({ allowAuto: true, force: true });
  }

  public async destroy(): Promise<void> {
    await this.stop();
    if (this.ownsPool) {
      await this.pool.end();
    }
  }

  /** `await using queue = new JobQueue(...)` */
  public [Symbol.asyncDispose](): Promise<void> {
    return this.destroy();
  }

  public async enqueue(
    payload: TInput,
    options: EnqueueOptions = {},
  ): Promise<string> {
    await this.ensureMigrations();
    // Validate eagerly so bad payloads fail at the call site, not in a worker.
    // The original input is stored; the handler receives the decoded output.
    if (this.schema) {
      await validatePayload(this.schema, payload);
    }

    const id = options.id ?? randomUUID();
    const queueName = options.queueName ?? this.config.queueName;
    const availableAt = options.runAt ?? new Date();
    const maxAttempts = Math.max(
      1,
      options.maxAttempts ?? this.config.defaultMaxAttempts,
    );

    return this.store.enqueue(payload, {
      id,
      queueName,
      availableAt,
      maxAttempts,
      client: options.client,
    });
  }

  public start(
    handler: JobHandler<TPayload>,
    options: WorkerOptions = {},
  ): WorkerController {
    if (this.workerPool) {
      throw new Error(
        "Workers already running. Call stop() before starting again.",
      );
    }

    const queueName = options.queueName ?? this.config.queueName;
    const pollIntervalMs = Math.max(
      10,
      options.pollIntervalMs ?? this.config.pollIntervalMs,
    );
    const concurrency = Math.max(
      1,
      options.concurrency ?? this.config.concurrency,
    );

    const { schema } = this;
    this.workerPool = new WorkerPool<TPayload>(this.store, {
      pollIntervalMs,
      concurrency,
      queueName,
      leaseMs: this.config.leaseMs,
      ensureReady: () => this.ensureMigrations(),
      retryBackoff: this.config.retryBackoff,
      serializeError: this.serializeError,
      decodePayload: schema ? (raw) => validatePayload(schema, raw) : undefined,
      events: this.events,
    });

    this.workerPool.start(handler);
    // Route through the queue so `queue.start()` works again after the
    // controller (or the abort signal) stops the workers.
    const controller: WorkerController = { stop: () => this.stop() };

    if (options.signal) {
      if (options.signal.aborted) {
        void controller.stop();
      } else {
        options.signal.addEventListener(
          "abort",
          () => {
            void controller.stop();
          },
          { once: true },
        );
      }
    }

    return controller;
  }

  public async stop(): Promise<void> {
    const pool = this.workerPool;
    this.workerPool = undefined;
    await pool?.stop();
  }

  public async getJob(id: string): Promise<Job<TPayload> | null> {
    await this.ensureMigrations();
    const job = await this.store.getJob(id);
    if (job && this.schema) {
      return {
        ...job,
        payload: await validatePayload(this.schema, job.payload),
      };
    }
    return job;
  }

  public async getMetrics(
    queueName = this.config.queueName,
  ): Promise<QueueMetrics> {
    await this.ensureMigrations();
    return this.store.getMetrics(queueName);
  }

  private async ensureMigrations(): Promise<void> {
    if (this.migrations.isComplete()) {
      return;
    }
    await this.migrations.ensure({ allowAuto: this.config.autoMigrate });
  }

  private serializeError(error: unknown): string {
    if (error instanceof Error) {
      return error.stack ?? error.message;
    }
    if (typeof error === "string") {
      return error;
    }
    try {
      return JSON.stringify(error);
    } catch (serializationError) {
      return String(serializationError);
    }
  }
}
