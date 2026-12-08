import type { Db } from "../db/client.ts";
import type { SecretBox } from "../core/crypto.ts";
import {
  claimDueDeliveries,
  disableTrigger,
  emitEventSafe,
  finishDelivery,
  markDeliveryDelivered,
  pruneEventHistory,
  type DeliveryContext,
} from "../db/event-repo.ts";
import { deliverEvent, retryDelaySeconds } from "./event-delivery.ts";
import { mapLimit } from "./concurrency.ts";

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
}

function sleep(ms: number): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, ms);
  return promise;
}

export async function runEventDispatcher(options: EventDispatcherOptions): Promise<void> {
  let lastPrune = 0;
  while (!options.shouldStop?.()) {
    if (Date.now() - lastPrune > 3_600_000) {
      try {
        const days = Number(process.env.GASBYTE_EVENT_RETENTION_DAYS ?? 30);
        const pruned = await pruneEventHistory(options.db, Number.isFinite(days) && days > 0 ? days : 30);
        if (pruned.deliveries > 0 || pruned.events > 0) {
          log("INFO", "pruned event history", pruned);
        }
      } catch (error) {
        console.error(
          JSON.stringify({
            level: "WARN",
            msg: "event retention failed",
            error: error instanceof Error ? error.message : String(error),
          }),
        );
      }
      lastPrune = Date.now();
    }

    try {
      const result = await dispatchDueDeliveries(options, {
        concurrency: options.concurrency,
      });
      if (result.claimed === 0) {
        options.onIdle?.();
        await sleep(options.pollMs ?? 1_000);
      }
    } catch (error) {
      console.error(
        JSON.stringify({
          level: "ERROR",
          msg: "event dispatcher pass failed",
          error: error instanceof Error ? error.message : String(error),
        }),
      );
      await sleep(options.pollMs ?? 1_000);
    }
  }
}
