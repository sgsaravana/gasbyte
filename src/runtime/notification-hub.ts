import type { Notification, PoolClient } from "pg";
import type { Db } from "../db/client.ts";
import { NOTIFY_CHANNELS } from "../db/notify.ts";

const CHANNELS = Object.values(NOTIFY_CHANNELS);
const RECONNECT_DELAY_MS = 1_000;

type NotificationListener = (payload: string) => void;

/**
 * Dedicated LISTEN connection covering every Postgres notification channel.
 * Tracks a monotonic version per channel so callers can snapshot before an
 * operation and wait for any later wakeup without missing a race.
 */
export class NotificationHub {
  private readonly db: Db;
  private client: PoolClient | null = null;
  private detachClient: (() => void) | null = null;
  private readonly versions = new Map<string, number>();
  private readonly listeners = new Map<string, Set<NotificationListener>>();
  private readonly waiters = new Map<string, Set<() => void>>();
  private closed = false;
  private hasConnected = false;
  private connecting: Promise<void> | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;

  constructor(db: Db) {
    this.db = db;
    for (const channel of CHANNELS) this.versions.set(channel, 0);
  }

  snapshot(channel: string): number {
    return this.versions.get(channel) ?? 0;
  }

  on(channel: string, listener: NotificationListener): () => void {
    if (!this.closed && !this.client) void this.ready().catch(() => undefined);
    let listeners = this.listeners.get(channel);
    if (!listeners) {
      listeners = new Set();
      this.listeners.set(channel, listeners);
    }
    listeners.add(listener);
    return () => {
      listeners.delete(listener);
      if (listeners.size === 0) this.listeners.delete(channel);
    };
  }

  waitForChange(channel: string, sinceVersion: number, timeoutMs: number): Promise<void> {
    if (this.closed || this.snapshot(channel) > sinceVersion) return Promise.resolve();
    if (!(timeoutMs > 0)) return Promise.resolve();
    if (!this.client) void this.ready().catch(() => undefined);

    const { promise, resolve } = Promise.withResolvers<void>();
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const existing = this.waiters.get(channel);
    const waiters = existing ?? new Set<() => void>();
    if (!existing) this.waiters.set(channel, waiters);
    const finish = (): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      waiters.delete(finish);
      if (waiters.size === 0 && this.waiters.get(channel) === waiters) this.waiters.delete(channel);
      resolve();
    };
    waiters.add(finish);
    timer = setTimeout(finish, timeoutMs);
    return promise;
  }

  /** Resolve current waiters so shutdown can proceed without waiting for a fallback timeout. */
  wakeWaiters(): void {
    for (const waiters of [...this.waiters.values()]) {
      for (const finish of [...waiters]) finish();
    }
  }

  async ready(): Promise<void> {
    if (this.closed || this.client) return;
    if (!this.connecting) {
      const attempt = this.connect();
      this.connecting = attempt;
      try {
        await attempt;
      } finally {
        if (this.connecting === attempt) this.connecting = null;
      }
    } else {
      await this.connecting;
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    const client = this.client;
    const detach = this.detachClient;
    this.client = null;
    this.detachClient = null;
    this.connecting = null;
    for (const waiters of [...this.waiters.values()]) {
      for (const finish of [...waiters]) finish();
    }
    this.waiters.clear();
    this.listeners.clear();
    if (client) {
      try {
        detach?.();
        client.release(true);
      } catch {
        // connection may already be gone
      }
    }
  }

  private async connect(): Promise<void> {
    if (this.closed) return;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    let client: PoolClient;
    try {
      client = await this.db.pool.connect();
    } catch (error) {
      if (!this.closed) this.scheduleReconnect();
      throw error;
    }
    if (this.closed) {
      client.release();
      return;
    }

    let released = false;
    const onNotification = (message: Notification): void => {
      if (released) return;
      if (message.channel) this.bump(message.channel, message.payload ?? "");
    };
    const onError = (error: Error): void => drop(error);
    const onEnd = (): void => drop();
    const detach = (): void => {
      client.removeListener("notification", onNotification);
      client.removeListener("error", onError);
      client.removeListener("end", onEnd);
    };
    const drop = (error?: unknown): void => {
      if (released) return;
      released = true;
      detach();
      if (this.client === client) {
        this.client = null;
        this.detachClient = null;
      }
      try {
        client.release(true);
      } catch {
        // already detached
      }
      if (error) {
        console.error(
          JSON.stringify({
            level: "WARN",
            msg: "notification listener failed",
            error: error instanceof Error ? error.message : String(error),
          }),
        );
      }
      if (!this.closed) this.scheduleReconnect();
    };

    client.on("notification", onNotification);
    client.on("error", onError);
    client.on("end", onEnd);

    try {
      for (const channel of CHANNELS) {
        await client.query(`listen ${channel}`);
      }
    } catch (error) {
      drop(error);
      throw error;
    }
    if (this.closed) {
      drop();
      return;
    }

    this.client = client;
    this.detachClient = detach;
    const reconnected = this.hasConnected;
    this.hasConnected = true;
    if (reconnected) {
      // Wake waiters for any notifications missed while disconnected.
      for (const channel of CHANNELS) this.bump(channel, "");
    }
  }

  private scheduleReconnect(): void {
    if (this.closed || this.reconnectTimer) return;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (this.closed) return;
      void this.ready().catch(() => undefined);
    }, RECONNECT_DELAY_MS);
    this.reconnectTimer.unref?.();
  }

  private bump(channel: string, payload: string): void {
    this.versions.set(channel, (this.versions.get(channel) ?? 0) + 1);
    const waiters = this.waiters.get(channel);
    if (waiters) {
      for (const finish of [...waiters]) finish();
    }
    const listeners = this.listeners.get(channel);
    if (listeners) {
      for (const listener of [...listeners]) {
        try {
          listener(payload);
        } catch (error) {
          console.error(
            JSON.stringify({
              level: "WARN",
              msg: "notification listener callback failed",
              error: error instanceof Error ? error.message : String(error),
            }),
          );
        }
      }
    }
  }
}
