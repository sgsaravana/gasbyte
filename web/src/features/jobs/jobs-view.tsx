import { useCallback, useEffect, useState } from "react";
import { api, type Job, type JobPage, type JobStats, type JobStatsRange } from "../../api.ts";
import { JobProgress } from "../../components/job-progress.tsx";
import { SelectField } from "../../components/select-field.tsx";
import { Button } from "../../components/ui/button.tsx";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../../components/ui/table.tsx";
import { useVisibleInterval } from "../../hooks/use-page-visible.ts";
import { jobDuration } from "../../job-duration.ts";
import { StatusBadge } from "../shared/status-badge.tsx";

const JOB_PAGE_SIZES = [10, 25, 50, 100];

const JOB_STATS_RANGES: Array<{ value: JobStatsRange; label: string }> = [
  { value: "1h", label: "Last hour" },
  { value: "6h", label: "Last 6 hours" },
  { value: "24h", label: "Last 24 hours" },
  { value: "7d", label: "Last 7 days" },
  { value: "30d", label: "Last 30 days" },
];

function jobBucketLabel(start: string, range: JobStatsRange): string {
  const date = new Date(start);
  if (range === "7d") {
    return date.toLocaleDateString([], { weekday: "short" });
  }
  if (range === "30d") {
    return date.toLocaleDateString([], { month: "short", day: "numeric" });
  }
  return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

function jobTriggerLabel(job: Job): string {
  if (job.kind === "transform") {
    if (job.trigger === "schedule") return "Transform schedule";
    if (job.trigger === "retry") return "Transform retry";
    return "Transform manual";
  }
  if (job.trigger === "retry") return "Retry";
  if (job.trigger === "schedule") {
    if (job.schedule_type === "cron") return "Cron";
    if (job.schedule_type === "interval") return "Interval";
    return "Scheduled";
  }
  return "Manual";
}
export default function JobsView(props: {
  activeJob: string | null;
  onSelectJob: (id: string) => void;
  onError: (message: string) => void;
}) {
  const [page, setPage] = useState(0);
  const [pageSize, setPageSize] = useState(25);
  const [jobs, setJobs] = useState<Job[]>([]);
  const [total, setTotal] = useState(0);
  const [statsRange, setStatsRange] = useState<JobStatsRange>("7d");
  const [stats, setStats] = useState<JobStats | null>(null);
  const [hoveredBucket, setHoveredBucket] = useState<number | null>(null);
  const [busy, setBusy] = useState(false);
  const pageCount = Math.max(1, Math.ceil(total / pageSize));

  const loadJobs = useCallback(
    async (quiet = false) => {
      if (!quiet) setBusy(true);
      try {
        const response = await api<JobPage>(`/jobs?limit=${pageSize}&offset=${page * pageSize}`);
        setJobs(response.jobs);
        setTotal(response.total);
      } catch (caught) {
        props.onError(caught instanceof Error ? caught.message : String(caught));
      } finally {
        if (!quiet) setBusy(false);
      }
    },
    [page, pageSize, props.onError],
  );

  const loadStats = useCallback(async () => {
    try {
      setStats(await api<JobStats>(`/jobs/stats?range=${statsRange}`));
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    }
  }, [statsRange, props.onError]);

  useEffect(() => {
    void loadJobs();
  }, [loadJobs]);

  useEffect(() => {
    void loadStats();
  }, [loadStats]);

  useVisibleInterval(() => void loadJobs(true), 3000);
  useVisibleInterval(() => void loadStats(), 10_000);

  useEffect(() => {
    if (page > 0 && page >= pageCount) setPage(pageCount - 1);
  }, [page, pageCount]);

  const totals = stats?.totals ?? { total: 0, succeeded: 0, failed: 0, cancelled: 0, active: 0 };
  const maxBucket = Math.max(
    1,
    ...(stats?.buckets ?? []).map(
      (bucket) => bucket.succeeded + bucket.failed + bucket.cancelled + bucket.active,
    ),
  );
  const labelEvery = Math.max(1, Math.ceil((stats?.buckets.length ?? 1) / 8));

  return (
    <section>
      <div className="section-head">
        <div>
          <h2>Dashboard</h2>
          <p className="muted text-sm">
            Job activity and sync history. Select a job to inspect its logs.
          </p>
        </div>
        <div className="section-actions">
          <SelectField
            value={statsRange}
            onValueChange={(value) => setStatsRange(value as JobStatsRange)}
            className="min-w-[150px]"
            options={JOB_STATS_RANGES}
          />
        </div>
      </div>

      <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-5">
        {[
          { label: "Total jobs", value: totals.total, tone: "" },
          { label: "Succeeded", value: totals.succeeded, tone: "text-[var(--job-succeeded)]" },
          { label: "Failed", value: totals.failed, tone: "text-[var(--job-failed)]" },
          { label: "Cancelled", value: totals.cancelled, tone: "text-[var(--job-cancelled)]" },
          { label: "Active", value: totals.active, tone: "text-[var(--job-active)]" },
        ].map((card) => (
          <div key={card.label} className="card gap-1 p-4">
            <span className="text-xs font-medium uppercase tracking-wide text-muted-foreground">
              {card.label}
            </span>
            <span className={`text-2xl font-semibold tabular-nums ${card.tone}`}>{card.value}</span>
          </div>
        ))}
      </div>

      <div className="card mt-6">
        <div className="row justify-between">
          <div>
            <h3 className="text-base font-semibold">Job summary</h3>
            <p className="muted small">
              {JOB_STATS_RANGES.find((range) => range.value === statsRange)?.label ?? statsRange}
            </p>
          </div>
          <div className="row gap-3 text-xs text-muted-foreground">
            <span className="flex items-center gap-1.5">
              <span className="h-2 w-2 rounded-full bg-[var(--job-succeeded)]" />
              Succeeded
            </span>
            <span className="flex items-center gap-1.5">
              <span className="h-2 w-2 rounded-full bg-[var(--job-failed)]" />
              Failed
            </span>
            <span className="flex items-center gap-1.5">
              <span className="h-2 w-2 rounded-full bg-[var(--job-active)]" />
              Active
            </span>
            <span className="flex items-center gap-1.5">
              <span className="h-2 w-2 rounded-full bg-[var(--job-cancelled)]" />
              Cancelled
            </span>
          </div>
        </div>
        {stats && stats.buckets.length > 0 ? (
          <div className="flex gap-1">
            {stats.buckets.map((bucket, index) => {
              const bucketTotal = bucket.succeeded + bucket.failed + bucket.cancelled + bucket.active;
              const stackHeight = (bucketTotal / maxBucket) * 100;
              const segments = [
                { value: bucket.succeeded, className: "bg-[var(--job-succeeded)]" },
                { value: bucket.failed, className: "bg-[var(--job-failed)]" },
                { value: bucket.active, className: "bg-[var(--job-active)]" },
                { value: bucket.cancelled, className: "bg-[var(--job-cancelled)]" },
              ].filter((segment) => segment.value > 0);
              const tooltipPosition =
                index === 0
                  ? "left-0"
                  : index === stats.buckets.length - 1
                    ? "right-0"
                    : "left-1/2 -translate-x-1/2";
              return (
                <div
                  key={bucket.start}
                  className="relative flex min-w-0 flex-1 flex-col gap-1 rounded-sm focus:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                  tabIndex={0}
                  aria-label={`${new Date(bucket.start).toLocaleString()}: ${bucket.succeeded} succeeded, ${bucket.failed} failed, ${bucket.cancelled} cancelled, ${bucket.active} active`}
                  onMouseEnter={() => setHoveredBucket(index)}
                  onMouseLeave={() => setHoveredBucket(null)}
                  onFocus={() => setHoveredBucket(index)}
                  onBlur={() => setHoveredBucket(null)}
                >
                  <div className="flex h-32 items-end">
                    <div
                      className="flex w-full flex-col-reverse overflow-hidden rounded-sm"
                      style={{ height: `${stackHeight}%` }}
                    >
                      {segments.map((segment) => (
                        <div
                          key={segment.className}
                          className={segment.className}
                          style={{ height: `${(segment.value / bucketTotal) * 100}%` }}
                        />
                      ))}
                    </div>
                  </div>
                  <span className="h-4 truncate text-center text-[10px] text-muted-foreground">
                    {index % labelEvery === 0 ? jobBucketLabel(bucket.start, statsRange) : ""}
                  </span>
                  {hoveredBucket === index ? (
                    <div
                      role="tooltip"
                      className={`pointer-events-none absolute bottom-full z-20 mb-2 w-56 rounded-md border bg-popover p-3 text-xs text-popover-foreground shadow-lg ${tooltipPosition}`}
                    >
                      <p className="font-medium">{new Date(bucket.start).toLocaleString()}</p>
                      <div className="mt-2 space-y-1">
                        {[
                          { label: "Succeeded", value: bucket.succeeded, dot: "bg-[var(--job-succeeded)]" },
                          { label: "Failed", value: bucket.failed, dot: "bg-[var(--job-failed)]" },
                          { label: "Active", value: bucket.active, dot: "bg-[var(--job-active)]" },
                          { label: "Cancelled", value: bucket.cancelled, dot: "bg-[var(--job-cancelled)]" },
                        ].map((item) => (
                          <div key={item.label} className="flex items-center justify-between gap-4">
                            <span className="flex items-center gap-1.5 text-muted-foreground">
                              <span className={`h-2 w-2 rounded-full ${item.dot}`} />
                              {item.label}
                            </span>
                            <span className="font-medium tabular-nums">{item.value}</span>
                          </div>
                        ))}
                      </div>
                    </div>
                  ) : null}
                </div>
              );
            })}
          </div>
        ) : (
          <p className="py-12 text-center text-sm text-muted-foreground">No job activity in this period.</p>
        )}
      </div>

      <div className="mt-8">
        <div className="mb-3 flex items-center justify-between">
          <h3 className="text-lg font-semibold">Jobs History</h3>
        </div>
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Connection</TableHead>
              <TableHead>Trigger</TableHead>
              <TableHead>Status</TableHead>
              <TableHead>Attempts</TableHead>
              <TableHead>Duration</TableHead>
              <TableHead>Created</TableHead>
              <TableHead>Completed</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {jobs.map((job) => {
              const active = job.status === "claimed" || job.status === "running";
              return (
                <TableRow
                  key={job.id}
                  className="cursor-pointer"
                  data-state={job.id === props.activeJob ? "selected" : undefined}
                  onClick={() => props.onSelectJob(job.id)}
                >
                  <TableCell className="font-medium">{job.connection_name ?? job.id.slice(0, 8)}</TableCell>
                  <TableCell className="text-muted-foreground">{jobTriggerLabel(job)}</TableCell>
                  <TableCell>
                    <StatusBadge status={job.status} />
                    {active ? (
                      <JobProgress
                        compact
                        done={job.progress_done}
                        total={job.progress_total}
                        status={job.status}
                        attempt={job.attempt_number}
                        startedAt={job.attempt_started_at}
                      />
                    ) : null}
                    {job.status === "failed" && job.error_message ? (
                      <div className="mt-1 text-xs text-destructive">Click to view the error</div>
                    ) : null}
                  </TableCell>
                  <TableCell className="tabular-nums">{job.attempts}</TableCell>
                  <TableCell className="tabular-nums text-muted-foreground">{jobDuration(job)}</TableCell>
                  <TableCell className="text-muted-foreground">{new Date(job.created_at).toLocaleString()}</TableCell>
                  <TableCell className="text-muted-foreground">
                    {job.finished_at ? new Date(job.finished_at).toLocaleString() : "—"}
                  </TableCell>
                </TableRow>
              );
            })}
            {jobs.length === 0 ? (
              <TableRow>
                <TableCell colSpan={7} className="py-10 text-center text-muted-foreground">
                  {busy ? "Loading jobs…" : "No jobs yet."}
                </TableCell>
              </TableRow>
            ) : null}
          </TableBody>
        </Table>
      </div>

      <div className="row justify-between mt-4">
        <span className="muted small">
          {total === 0
            ? "0 jobs"
            : `${page * pageSize + 1}–${Math.min((page + 1) * pageSize, total)} of ${total} jobs`}
        </span>
        <div className="row">
          <label className="flex items-center gap-2 text-sm">
            Per page
            <SelectField
              value={String(pageSize)}
              onValueChange={(value) => {
                setPageSize(Number(value));
                setPage(0);
              }}
              className="w-[88px]"
              options={JOB_PAGE_SIZES.map((size) => ({ value: String(size), label: String(size) }))}
            />
          </label>
          <Button variant="outline" size="sm" disabled={page === 0} onClick={() => setPage(page - 1)}>
            Previous
          </Button>
          <span className="muted small">
            Page {page + 1} of {pageCount}
          </span>
          <Button
            variant="outline"
            size="sm"
            disabled={page + 1 >= pageCount}
            onClick={() => setPage(page + 1)}
          >
            Next
          </Button>
        </div>
      </div>
    </section>
  );
}
