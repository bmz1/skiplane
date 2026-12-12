import type { Notification, Pool, PoolClient } from "pg";

import { quoteIdentifier } from "./sql.js";

type Subscriber = {
  channel: string;
  kinds: ReadonlySet<string>;
  wake: () => void;
};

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
  private closing?: Promise<void>;
  private reconnectTimer?: NodeJS.Timeout;
  private reconnectAttempt = 0;
  private closed = false;
  private readonly released = new WeakSet<PoolClient>();

  public constructor(
    private readonly pool: Pool,
    /** Every channel LISTENed on: the job channel, plus the workflow one when workflows exist. */
    private readonly channels: readonly string[],
    private readonly onError: (error: unknown) => void,
    private reconnectDelayMs = 1_000,
  ) {}

  /** Wakes `wake` for NOTIFYs on `channel` whose payload is one of `kinds`. */
  public subscribe(
    channel: string,
    kinds: ReadonlySet<string>,
    wake: () => void,
  ): () => void {
    const subscriber = { channel, kinds, wake };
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

  public close(): Promise<void> {
    this.closed = true;
    clearTimeout(this.reconnectTimer);
    this.closing ??= this.doClose().finally(() => {
      this.closing = undefined;
    });
    return this.closing;
  }

  private async doClose(): Promise<void> {
    await this.connecting;
    if (!this.closed) {
      return;
    }
    const client = this.client;
    this.client = undefined;
    if (client) {
      await this.unlistenAndRelease(client);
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
    await this.closing;
    if (this.client || this.closed) {
      return;
    }
    let client: PoolClient | undefined;
    try {
      client = await this.pool.connect();
      // pg can lend us the same object again after a clean UNLISTEN.
      this.released.delete(client);
      client.on("notification", this.dispatch);
      client.on("error", (error) => this.drop(client, error));
      for (const channel of this.channels) {
        await client.query(`LISTEN ${quoteIdentifier(channel)}`);
      }
      if (this.closed) {
        await this.unlistenAndRelease(client);
        return;
      }
      this.reconnectAttempt = 0;
      this.client = client;
      // Jobs may have arrived while we were not listening.
      this.wakeAll();
    } catch (error) {
      this.drop(client, error);
    }
  }

  private async unlistenAndRelease(client: PoolClient): Promise<void> {
    if (this.released.has(client)) {
      return;
    }
    this.released.add(client);
    const ignoreError = () => {};
    client.removeAllListeners("notification");
    client.removeAllListeners("error");
    client.on("error", ignoreError); // late socket errors during/after UNLISTEN
    try {
      await client.query("UNLISTEN *");
      client.off("error", ignoreError);
      client.release();
    } catch (error) {
      client.release(error instanceof Error ? error : new Error(String(error)));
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
      const delay = Math.min(
        30_000,
        this.reconnectDelayMs * 2 ** this.reconnectAttempt,
      );
      this.reconnectAttempt += 1;
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = setTimeout(() => void this.connect(), delay);
      this.reconnectTimer.unref();
    }
  }

  private readonly dispatch = (message: Notification): void => {
    for (const subscriber of this.subscribers) {
      if (
        subscriber.channel === message.channel &&
        (!message.payload || subscriber.kinds.has(message.payload))
      ) {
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
