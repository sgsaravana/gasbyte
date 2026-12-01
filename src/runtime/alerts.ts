import type { Db } from "../db/client.ts";
import { listEnabledAlertChannels } from "../db/repo.ts";

export type AlertEvent =
  | "job_failed"
  | "schema_change"
  | "connection_paused"
  | "sync_succeeded"
  | "quality_failed"
  | "transform_failed";

/**
 * Fire-and-forget webhook delivery. Alerts are operational metadata, never part of the
 * sync transaction: a failed webhook must not fail a sync.
 */
export async function sendAlert(
  db: Db,
  workspaceId: string,
  event: AlertEvent,
  data: Record<string, unknown>,
): Promise<number> {
  const channels = await listEnabledAlertChannels(db, workspaceId);
  const targets = channels.filter((channel) => channel.events.includes(event) || channel.events.includes("*"));
  if (targets.length === 0) return 0;

  const body = JSON.stringify({ event, at: new Date().toISOString(), workspace_id: workspaceId, ...data });
  await Promise.allSettled(
    targets.map(async (channel) => {
      try {
        const response = await fetch(channel.url, {
          method: "POST",
          headers: { "content-type": "application/json", "user-agent": "gasbyte/0.2" },
          body,
          signal: AbortSignal.timeout(5_000),
        });
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
      } catch (error) {
        console.error(
          JSON.stringify({
            level: "WARN",
            msg: "alert delivery failed",
            channel: channel.name,
            error: error instanceof Error ? error.message : String(error),
          }),
        );
      }
    }),
  );
  return targets.length;
}
