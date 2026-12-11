import { formatDuration } from "../../src/core/duration.ts";
import type { Job } from "./api.ts";

export { formatDuration };

type JobTiming = Pick<Job, "started_at" | "finished_at" | "status">;

export function jobDuration(job: JobTiming, now = Date.now()): string {
  if (!job.started_at) return "—";
  const started = new Date(job.started_at).getTime();
  const ended = job.finished_at
    ? new Date(job.finished_at).getTime()
    : job.status === "running" || job.status === "claimed"
      ? now
      : null;
  if (ended === null) return "—";
  const duration = ended - started;
  return duration >= 0 && Number.isFinite(duration) ? formatDuration(duration) : "—";
}
