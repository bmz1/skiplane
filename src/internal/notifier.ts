import type { Notification, Pool, PoolClient } from "pg";

import { quoteIdentifier } from "./sql.js";

type Subscriber = { kinds: ReadonlySet<string>; wake: () => void };

/**
 * One LISTEN connection shared by every worker of a Skiplane instance. It
 * holds one pool connection while at least one worker is running. Workers keep
 * polling as a fallback, so a dropped connection only costs latency.
 *
 * Note: LISTEN does not work through PgBouncer in transaction pooling mode;
 * pass `listen: false` there (or a pool that connects directly).
 */
export class Notifier {
  private readonly subscribers = new Set<Subscriber>();
  private client?: PoolClient;
  private connecting?: Promise<void>;
  private reconnectTimer?: NodeJS.Timeout;
  private closed = false;
  private readonly released = new WeakSet<PoolClient>();

  public constructor(
    private readonly pool: Pool,
    private readonly channel: string,
    private readonly onError: (error: unknown) => void,
    private reconnectDelayMs = 1_000,
  ) {}

  public subscribe(kinds: ReadonlySet<string>, wake: () => void): () => void {
    const subscriber = { kinds, wake };
    this.subscribers.add(subscriber);
    this.closed = false;
    void this.connect();
    return () => {
      this.subscribers.delete(subscriber);
      if (this.subscribers.size === 0) {
        void this.close();
      }
    };
  }

  /** Resolves once the LISTEN is active (or the attempt failed). */
  public ready(): Promise<void> {
    return this.connecting ?? Promise.resolve();
  }

  public async close(): Promise<void> {
    this.closed = true;
    clearTimeout(this.reconnectTimer);
    await this.connecting;
    const client = this.client;
    this.client = undefined;
    if (client) {
      client.removeAllListeners("notification");
      client.removeAllListeners("error");
      try {
        await client.query(`UNLISTEN ${quoteIdentifier(this.channel)}`);
        client.release();
      } catch (error) {
        client.release(error as Error);
      }
    }
  }

  private connect(): Promise<void> {
    if (this.client || this.closed) {
      return Promise.resolve();
    }
    this.connecting ??= this.doConnect().finally(() => {
      this.connecting = undefined;
    });
    return this.connecting;
  }

  private async doConnect(): Promise<void> {
    let client: PoolClient | undefined;
    try {
      client = await this.pool.connect();
      client.on("notification", this.dispatch);
      client.on("error", (error) => this.drop(client, error));
      await client.query(`LISTEN ${quoteIdentifier(this.channel)}`);
      if (this.closed) {
        client.removeAllListeners();
        client.release();
        return;
      }
      this.client = client;
      // Jobs may have arrived while we were not listening.
      this.wakeAll();
    } catch (error) {
      this.drop(client, error);
    }
  }

  private drop(client: PoolClient | undefined, error: unknown): void {
    this.onError(error);
    if (client && !this.released.has(client)) {
      this.released.add(client);
      client.removeAllListeners("notification");
      client.removeAllListeners("error");
      client.on("error", () => {}); // late socket errors after release
      if (this.client === client) {
        this.client = undefined;
      }
      client.release(error instanceof Error ? error : new Error(String(error)));
    }
    if (!this.closed && this.subscribers.size > 0) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = setTimeout(
        () => void this.connect(),
        this.reconnectDelayMs,
      );
      this.reconnectTimer.unref();
    }
  }

  private readonly dispatch = (message: Notification): void => {
    if (message.channel !== this.channel) {
      return;
    }
    for (const subscriber of this.subscribers) {
      if (!message.payload || subscriber.kinds.has(message.payload)) {
        subscriber.wake();
      }
    }
  };

  private wakeAll(): void {
    for (const subscriber of this.subscribers) {
      subscriber.wake();
    }
  }
}
