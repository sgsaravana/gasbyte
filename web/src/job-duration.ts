import type { Job } from "./api.ts";

type JobTiming = Pick<Job, "started_at" | "finished_at" | "status">;

export function formatDuration(ms: number): string {
  if (ms < 1000) return `${Math.max(0, Math.round(ms))} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(ms < 10_000 ? 1 : 0)}s`;
  const totalSeconds = Math.round(ms / 1000);
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = totalSeconds % 60;
  if (minutes < 60) return `${minutes}m ${seconds}s`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h ${minutes % 60}m`;
  return `${Math.floor(hours / 24)}d ${hours % 24}h`;
}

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
