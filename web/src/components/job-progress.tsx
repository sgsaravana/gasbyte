import { useEffect, useState } from "react";
import { formatDuration } from "../job-duration.ts";
import { cn } from "../lib/utils.ts";

export interface JobProgressProps {
  done: number | null | undefined;
  total: number | null | undefined;
  status: string;
  attempt?: number | null;
  startedAt?: string | null;
  compact?: boolean;
  className?: string;
}

/**
 * Extrapolate remaining time from records written so far and the attempt start.
 * Returns null until there is enough signal to avoid a wildly large first estimate.
 */
function estimateRemainingMs(
  startedAt: string | null | undefined,
  done: number,
  expected: number | null,
  now: number,
): number | null {
  if (!startedAt) return null;
  const started = new Date(startedAt).getTime();
  if (!Number.isFinite(started) || started <= 0) return null;
  const elapsed = now - started;
  if (elapsed < 2000) return null;
  if (done <= 0) return null;
  if (expected === null || expected <= done) return null;
  const rate = done / elapsed;
  if (!Number.isFinite(rate) || rate <= 0) return null;
  return Math.round((expected - done) / rate);
}

/**
 * Records written against the source count for the attempt. A null total means
 * at least one stream cannot be counted, so the bar stays indeterminate.
 */
export function JobProgress({
  done,
  total,
  status,
  attempt,
  startedAt,
  compact = false,
  className,
}: JobProgressProps) {
  const active = status === "running" || status === "claimed";
  const [now, setNow] = useState<number>(() => Date.now());
  useEffect(() => {
    if (!active || !startedAt) return;
    setNow(Date.now());
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, [active, startedAt]);

  if (done === null || done === undefined) return null;
  const completed = Number(done);
  if (!Number.isFinite(completed)) return null;

  const expected = total === null || total === undefined ? null : Number(total);
  const known = expected !== null && Number.isFinite(expected) && expected >= 0;
  const succeeded = status === "succeeded";
  const ratio = known ? (expected > 0 ? completed / expected : 1) : null;
  const percent =
    ratio === null ? null : succeeded ? 100 : Math.max(0, Math.min(100, Math.floor(ratio * 100)));
  const maxValue = known ? Math.max(0, Math.floor(expected)) : 0;
  const currentValue = known ? Math.min(Math.max(0, Math.floor(completed)), maxValue) : undefined;

  const etaMs = active ? estimateRemainingMs(startedAt, completed, known ? expected : null, now) : null;
  const etaText = etaMs !== null ? `ETA ≈ ${formatDuration(etaMs)}` : null;

  const barClass = succeeded
    ? "bg-[var(--job-succeeded)]"
    : status === "failed"
      ? "bg-[var(--job-failed)]"
      : status === "cancelled"
        ? "bg-[var(--job-cancelled)]"
        : "bg-[var(--job-active)]";

  const countText = known
    ? `${completed.toLocaleString()} / ${expected.toLocaleString()}`
    : `${completed.toLocaleString()} records`;
  const attemptText =
    !compact && attempt !== null && attempt !== undefined && attempt > 1 ? `attempt ${attempt}` : null;
  const indeterminate = !known && !succeeded;

  return (
    <div className={cn("space-y-1", compact ? "mt-1.5 w-40 max-w-full" : "mt-3 max-w-md", className)}>
      <div className="flex items-baseline justify-between gap-2 text-[11px] text-muted-foreground">
        <span className="min-w-0 truncate tabular-nums">
          {countText}
          {attemptText ? ` · ${attemptText}` : ""}
        </span>
        {percent !== null ? (
          <span className="shrink-0 font-medium tabular-nums text-foreground">{percent}%</span>
        ) : null}
      </div>
      <div
        className={cn("overflow-hidden rounded-full bg-muted", compact ? "h-1.5" : "h-2")}
        role="progressbar"
        aria-label={known ? `${percent}% of records synced` : "Records synced"}
        aria-valuemin={0}
        aria-valuemax={known ? maxValue : undefined}
        aria-valuenow={currentValue}
      >
        <div
          className={cn(
            "h-full rounded-full transition-[width] duration-500",
            barClass,
            indeterminate && "w-1/3 animate-pulse",
          )}
          style={known || succeeded ? { width: `${succeeded ? 100 : percent ?? 0}%` } : undefined}
        />
      </div>
      {etaText ? (
        <div className="text-[11px] tabular-nums text-muted-foreground">{etaText}</div>
      ) : null}
    </div>
  );
}
