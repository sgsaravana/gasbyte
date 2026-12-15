import type { PoolClient } from "pg";
import type { Db } from "../db/client.ts";
import type { SecretBox } from "../core/crypto.ts";
import {
  claimDueDeliveries,
  disableTrigger,
  emitEventSafe,
  finishDelivery,
  markDeliveryDelivered,
  type DeliveryContext,
} from "../db/event-repo.ts";
import { NOTIFY_CHANNELS } from "../db/notify.ts";
import { deliverEvent, retryDelaySeconds } from "./event-delivery.ts";
import { mapLimit } from "./concurrency.ts";
import { NotificationHub } from "./notification-hub.ts";

export interface DispatcherDeps {
  db: Db;
  secretBox: SecretBox;
}

export interface DispatchOptions {
  limit?: number;
  concurrency?: number;
}

export interface DispatchResult {
  claimed: number;
  delivered: number;
  retried: number;
  dead: number;
}

function log(level: "INFO" | "WARN" | "ERROR", message: string, extra: Record<string, unknown> = {}): void {
  console.log(JSON.stringify({ level, msg: message, ...extra }));
}

async function handleDelivery(
  deps: DispatcherDeps,
  ctx: DeliveryContext,
): Promise<"delivered" | "retried" | "dead"> {
  const result = await deliverEvent(deps, ctx);

  if (result.ok && result.statusCode !== null) {
    await markDeliveryDelivered(deps.db, ctx.id, result.statusCode, result.durationMs);
    return "delivered";
  }

  if (result.statusCode === 410) {
    const disabled = await disableTrigger(
      deps.db,
      ctx.workspace_id,
      ctx.trigger_id,
      `HTTP 410 from delivery ${ctx.id}`,
    );
    if (disabled) {
      await emitEventSafe(deps.db, {
        type: "trigger.disabled",
        workspaceId: ctx.workspace_id,
        connectionId: null,
        data: {
          trigger: { id: ctx.trigger_id, name: ctx.trigger_name },
          reason: "http_410",
          status_code: 410,
        },
      });
    }
    await finishDelivery(deps.db, ctx.id, {
      statusCode: result.statusCode,
      error: result.error,
      durationMs: result.durationMs,
      retryAt: null,
    });
    log("WARN", "trigger disabled after 410", { trigger: ctx.trigger_name, delivery: ctx.id });
    return "dead";
  }

  const canRetry = result.retryable && ctx.attempts < ctx.trigger_max_attempts;
  if (canRetry) {
    const delay = Math.min(
      Math.max(retryDelaySeconds(ctx.attempts), result.retryAfterSeconds ?? 0),
      86_400,
    );
    await finishDelivery(deps.db, ctx.id, {
      statusCode: result.statusCode,
      error: result.error,
      durationMs: result.durationMs,
      retryAt: new Date(Date.now() + delay * 1_000),
    });
    log("WARN", "delivery failed; retry scheduled", {
      trigger: ctx.trigger_name,
      delivery: ctx.id,
      attempt: ctx.attempts,
      delay_seconds: delay,
      error: result.error,
    });
    return "retried";
  }

  await finishDelivery(deps.db, ctx.id, {
    statusCode: result.statusCode,
    error: result.error,
    durationMs: result.durationMs,
    retryAt: null,
  });
  log("ERROR", "delivery dead", {
    trigger: ctx.trigger_name,
    delivery: ctx.id,
    attempt: ctx.attempts,
    status_code: result.statusCode,
    error: result.error,
  });
  return "dead";
}

export async function dispatchDueDeliveries(
  deps: DispatcherDeps,
  options: DispatchOptions = {},
): Promise<DispatchResult> {
  const claimed = await claimDueDeliveries(deps.db, Math.min(Math.max(options.limit ?? 20, 1), 100));
  if (claimed.length === 0) return { claimed: 0, delivered: 0, retried: 0, dead: 0 };

  const outcomes = await mapLimit(
    claimed,
    Math.min(Math.max(options.concurrency ?? 4, 1), 16),
    (ctx) => handleDelivery(deps, ctx),
  );

  return {
    claimed: claimed.length,
    delivered: outcomes.filter((outcome) => outcome === "delivered").length,
    retried: outcomes.filter((outcome) => outcome === "retried").length,
    dead: outcomes.filter((outcome) => outcome === "dead").length,
  };
}

export interface EventDispatcherOptions extends DispatcherDeps {
  pollMs?: number;
  shouldStop?: () => boolean;
  onIdle?: () => void;
  concurrency?: number;
  notifications?: NotificationHub;
}

function sleep(ms: number): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, ms);
  return promise;
}

function envIntervalMs(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === "") return fallback;
  const value = Number(raw);
  return Number.isFinite(value) && value > 0 ? value : fallback;
}

export async function nextDeliveryWaitMs(db: Db, fallbackMs: number): Promise<number> {
  const row = await db.query<{ wake_at: Date | null }>(
    `select min(wake_at) as wake_at from (
       select next_attempt_at as wake_at
       from event_deliveries
       where status in ('pending', 'failed')
       union all
       select locked_until as wake_at
       from event_deliveries
       where status = 'delivering' and locked_until is not null
     ) due`,
  );
  const wakeAt = row.rows[0]?.wake_at;
  if (!wakeAt) return fallbackMs;
  const diff = new Date(wakeAt).getTime() - Date.now();
  if (diff <= 0) return Math.min(fallbackMs, 50);
  return Math.min(fallbackMs, Math.max(1, diff));
}

interface LeaderLease {
  client: PoolClient;
  broken: boolean;
  onError: (error: Error) => void;
}

async function acquireLeader(db: Db): Promise<LeaderLease | null> {
  const client = await db.pool.connect();
  const lease: LeaderLease = {
    client,
    broken: false,
    onError: (error) => {
      lease.broken = true;
      console.error(
        JSON.stringify({
          level: "WARN",
          msg: "event dispatcher leader connection failed",
          error: error instanceof Error ? error.message : String(error),
        }),
      );
    },
  };
  client.on("error", lease.onError);
  try {
    const result = await client.query<{ locked: boolean }>(
      "select pg_try_advisory_lock(hashtext('gasbyte.events.dispatcher')) as locked",
    );
    if (result.rows[0]?.locked) return lease;
    client.removeListener("error", lease.onError);
    client.release();
    return null;
  } catch (error) {
    client.removeListener("error", lease.onError);
    client.release(true);
    throw error;
  }
}

async function releaseLeader(lease: LeaderLease): Promise<void> {
  let destroy = lease.broken;
  lease.client.removeListener("error", lease.onError);
  if (!destroy) {
    try {
      await lease.client.query("select pg_advisory_unlock(hashtext('gasbyte.events.dispatcher'))");
    } catch {
      destroy = true;
    }
  }
  try {
    lease.client.release(destroy);
  } catch {
    // connection already released
  }
}

export async function runEventDispatcher(options: EventDispatcherOptions): Promise<void> {
  const ownedHub = options.notifications ? null : new NotificationHub(options.db);
  const hub = options.notifications ?? ownedHub!;
  const fallbackMs = Math.max(1, options.pollMs ?? 30_000);
  const leaderRetryMs = envIntervalMs("GASBYTE_EVENT_LEADER_RETRY_MS", 2_000);

  try {
    await hub.ready().catch(() => undefined);
    while (!options.shouldStop?.()) {
      let leader: LeaderLease | null = null;
      let shouldBackoff = false;
      try {
        leader = await acquireLeader(options.db);
      } catch (error) {
        console.error(
          JSON.stringify({
            level: "WARN",
            msg: "event dispatcher leader acquire failed",
            error: error instanceof Error ? error.message : String(error),
          }),
        );
        shouldBackoff = true;
      }

      if (leader) {
        try {
          while (!options.shouldStop?.() && !leader.broken) {
            const snapshot = hub.snapshot(NOTIFY_CHANNELS.events);
            const result = await dispatchDueDeliveries(options, {
              concurrency: options.concurrency,
            });
            if (result.claimed > 0) continue;
            options.onIdle?.();
            const waitMs = await nextDeliveryWaitMs(options.db, fallbackMs).catch(() => fallbackMs);
            await hub.waitForChange(NOTIFY_CHANNELS.events, snapshot, waitMs);
          }
        } catch (error) {
          console.error(
            JSON.stringify({
              level: "ERROR",
              msg: "event dispatcher pass failed",
              error: error instanceof Error ? error.message : String(error),
            }),
          );
          shouldBackoff = true;
        } finally {
          await releaseLeader(leader);
        }
      } else if (!shouldBackoff) {
        shouldBackoff = true;
      }

      if (shouldBackoff && !options.shouldStop?.()) await sleep(leaderRetryMs);
    }
  } finally {
    if (ownedHub) await ownedHub.close();
  }
}
