import type { Queryable } from "./event-repo.ts";

export const NOTIFY_CHANNELS = {
  jobs: "gasbyte_jobs",
  events: "gasbyte_events",
  cancel: "gasbyte_job_cancel",
  jobUpdates: "gasbyte_job_updates",
} as const;

export type NotifyChannel = (typeof NOTIFY_CHANNELS)[keyof typeof NOTIFY_CHANNELS];

export async function notify(
  executor: Queryable,
  channel: NotifyChannel | string,
  payload = "",
): Promise<void> {
  await executor.query("select pg_notify($1, $2)", [channel, payload]);
}
