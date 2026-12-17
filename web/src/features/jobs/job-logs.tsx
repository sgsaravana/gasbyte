import { useEffect, useRef, useState } from "react";
import { Loader2 } from "lucide-react";
import {
  Unauthorized,
  api,
  streamJobEvents,
  type Job,
  type JobAttempt,
  type LogLine,
} from "../../api.ts";
import { JobProgress } from "../../components/job-progress.tsx";
import { Button } from "../../components/ui/button.tsx";
import { jobDuration } from "../../job-duration.ts";
import { appendLogLines } from "../../log-lines.ts";
import { StatusBadge } from "../shared/status-badge.tsx";

const LOG_LINE_LIMIT = 2000;
const RECONNECT_DELAYS_MS = [500, 1000, 2000, 4000, 5000];

export default function JobLogs({ jobId }: { jobId: string }) {
  const [lines, setLines] = useState<LogLine[]>([]);
  const [job, setJob] = useState<Job | null>(null);
  const [attempts, setAttempts] = useState<JobAttempt[]>([]);
  const [now, setNow] = useState(() => Date.now());
  const status = job?.status ?? "";
  const [confirmCancel, setConfirmCancel] = useState(false);
  const [cancelState, setCancelState] = useState<"idle" | "requesting" | "requested">("idle");
  const [cancelMessage, setCancelMessage] = useState<string | null>(null);
  const [capped, setCapped] = useState(false);
  const pane = useRef<HTMLPreElement>(null);
  const stickToBottom = useRef(true);
  const initialScroll = useRef(true);
  const lastScrollTop = useRef(0);
  const canCancel = ["pending", "claimed", "running"].includes(status);
  const startedAt = job?.started_at ? new Date(job.started_at).toLocaleString() : "—";
  const finishedAt = job?.finished_at ? new Date(job.finished_at).toLocaleString() : null;
  const errors = attempts
    .filter((attempt) => attempt.status === "failed" || attempt.status === "cancelled")
    .map((attempt) => ({
      key: `attempt-${attempt.n}`,
      tone: attempt.status === "failed" ? ("failed" as const) : ("cancelled" as const),
      title: `Attempt ${attempt.n} · ${attempt.status}`,
      message:
        attempt.status === "cancelled"
          ? attempt.error_message && attempt.error_message !== "cancelled"
            ? attempt.error_message
            : "Cancelled"
          : attempt.error_message ?? "No error message recorded",
    }));
  if (errors.length === 0 && job?.error_message) {
    errors.push({
      key: "job",
      tone: job.status === "cancelled" ? ("cancelled" as const) : ("failed" as const),
      title: job.status === "cancelled" ? "Job cancelled" : "Job error",
      message: job.status === "cancelled" ? "Cancelled" : job.error_message,
    });
  }

  useEffect(() => {
    if (!canCancel) {
      setConfirmCancel(false);
      if (cancelState === "requested") {
        setCancelState("idle");
        setCancelMessage(status === "cancelled" ? "Job stopped." : "Job finished before it could be stopped.");
      }
    }
  }, [canCancel, cancelState, status]);

  useEffect(() => {
    setLines([]);
    setJob(null);
    setAttempts([]);
    setNow(Date.now());
    setCapped(false);
    setConfirmCancel(false);
    setCancelState("idle");
    setCancelMessage(null);
    stickToBottom.current = true;
    initialScroll.current = true;
    lastScrollTop.current = 0;

    const controller = new AbortController();
    let after = 0;
    let received = 0;
    let stopped = false;
    let ended = false;
    let retry = 0;
    let reconnectTimer: number | undefined;

    const connect = async (): Promise<void> => {
      const connectedAt = Date.now();
      try {
        await streamJobEvents(jobId, {
          after,
          signal: controller.signal,
          onEvent: (event) => {
            if (stopped) return;
            if (event.type === "log") {
              if (event.id <= after) return;
              after = event.id;
              received += 1;
              const line: LogLine = {
                id: event.id,
                ts: event.ts,
                level: event.level,
                message: event.message,
              };
              setLines((previous) => appendLogLines(previous, [line], LOG_LINE_LIMIT));
              if (received > LOG_LINE_LIMIT) setCapped(true);
            } else if (event.type === "job") {
              setJob(event.job);
              setAttempts(event.attempts);
            } else if (event.type === "end") {
              ended = true;
              setJob((current) =>
                current && current.status !== event.status ? { ...current, status: event.status } : current,
              );
            }
          },
        });
      } catch (caught) {
        if (stopped || controller.signal.aborted) return;
        if (caught instanceof Unauthorized) return;
      }
      if (stopped || ended) return;
      if (Date.now() - connectedAt >= 5000) retry = 0;
      const delay = RECONNECT_DELAYS_MS[Math.min(retry, RECONNECT_DELAYS_MS.length - 1)]!;
      retry += 1;
      reconnectTimer = window.setTimeout(() => {
        reconnectTimer = undefined;
        if (!stopped && !ended) void connect();
      }, delay);
    };

    void connect();
    return () => {
      stopped = true;
      if (reconnectTimer !== undefined) window.clearTimeout(reconnectTimer);
      controller.abort();
    };
  }, [jobId]);

  // Tick the displayed duration every second for active jobs, independent of log polling.
  useEffect(() => {
    if (!job?.started_at || (status !== "running" && status !== "claimed")) return;
    setNow(Date.now());
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, [job?.started_at, status]);

  const cancelJob = async () => {
    setCancelState("requesting");
    setCancelMessage(null);
    try {
      const result = await api<{ cancelled: boolean }>(`/jobs/${jobId}/cancel`, { method: "POST" });
      setConfirmCancel(false);
      if (result.cancelled) {
        setCancelState("requested");
        setCancelMessage("Cancellation requested. Waiting for the current batch to finish…");
      } else {
        setCancelState("idle");
        setCancelMessage("Job already finished.");
      }
    } catch (caught) {
      setCancelState("idle");
      setConfirmCancel(false);
      setCancelMessage(caught instanceof Error ? caught.message : String(caught));
    }
  };

  useEffect(() => {
    const element = pane.current;
    if (!element || lines.length === 0) return;
    if (initialScroll.current) {
      element.scrollTop = element.scrollHeight;
      initialScroll.current = false;
      stickToBottom.current = true;
      lastScrollTop.current = element.scrollTop;
      return;
    }
    if (!stickToBottom.current) return;
    element.scrollTop = element.scrollHeight;
  }, [lines]);

  return (
    <div className="flex h-full min-h-0 flex-col">
      <div className="section-head shrink-0">
        <div>
          <div className="flex flex-wrap items-center gap-3">
            <h2>Logs</h2>
            <StatusBadge status={status || "pending"} />
            <span className="muted small">
              Duration{" "}
              <span className="mono text-foreground">{job ? jobDuration(job, now) : "—"}</span>
            </span>
          </div>
          <p className="muted small mt-1 flex flex-wrap items-center gap-x-3 gap-y-1">
            <span>
              Started <span className="mono text-foreground">{startedAt}</span>
            </span>
            {finishedAt ? (
              <>
                <span aria-hidden="true" className="text-muted-foreground/50">
                  |
                </span>
                <span>
                  Ended <span className="mono text-foreground">{finishedAt}</span>
                </span>
              </>
            ) : null}
          </p>
          {job &&
          (job.status === "running" || job.status === "claimed" || (job.progress_done ?? 0) > 0) ? (
            <JobProgress
              done={job.progress_done}
              total={job.progress_total}
              status={job.status}
              attempt={job.attempt_number}
              startedAt={job.attempt_started_at}
            />
          ) : null}
        </div>
        <div className="row">
          {canCancel ? (
            <Button
              variant="destructive"
              size="sm"
              onClick={() => setConfirmCancel(true)}
              disabled={cancelState !== "idle"}
            >
              {cancelState === "requesting" ? <Loader2 className="h-4 w-4 animate-spin" /> : null}
              {cancelState === "idle" ? "Stop job" : "Cancelling…"}
            </Button>
          ) : null}
          <span className="muted mono small">{jobId}</span>
        </div>
      </div>
      {confirmCancel ? (
        <div className="mb-3 shrink-0 rounded-lg border border-destructive/30 bg-destructive/10 p-4 text-sm">
          <p className="font-medium">Stop this job?</p>
          <p className="mt-1 text-muted-foreground">
            It stops after the current batch. Data already written stays in the destination; the next run
            resumes or restarts depending on the write mode.
          </p>
          <div className="mt-3 flex flex-wrap justify-end gap-2">
            <Button
              variant="outline"
              size="sm"
              onClick={() => setConfirmCancel(false)}
              disabled={cancelState === "requesting"}
            >
              Keep running
            </Button>
            <Button
              variant="destructive"
              size="sm"
              onClick={() => void cancelJob()}
              disabled={cancelState === "requesting"}
            >
              {cancelState === "requesting" ? "Stopping…" : "Stop job"}
            </Button>
          </div>
        </div>
      ) : cancelMessage ? (
        <p className="mb-3 shrink-0 text-sm text-muted-foreground">{cancelMessage}</p>
      ) : null}
      {capped ? (
        <p className="mb-2 shrink-0 text-xs text-muted-foreground">
          Showing the latest {LOG_LINE_LIMIT.toLocaleString()} log lines.
        </p>
      ) : null}
      <pre
        ref={pane}
        className="logs min-h-0 flex-1 overscroll-contain"
        onScroll={(event) => {
          const element = event.currentTarget;
          const atBottom = element.scrollHeight - element.scrollTop - element.clientHeight < 48;
          if (atBottom) {
            stickToBottom.current = true;
          } else if (element.scrollTop < lastScrollTop.current) {
            stickToBottom.current = false;
          }
          lastScrollTop.current = element.scrollTop;
        }}
      >
        {lines.map((line) => (
          <div key={line.id}>
            <span className="py-10 text-center text-muted-foreground">{new Date(line.ts).toLocaleTimeString()}</span>{" "}
            <span className={`level-${line.level}`}>{line.level}</span> {line.message}
          </div>
        ))}
        {lines.length === 0 ? <span className="py-10 text-center text-muted-foreground">Waiting for logs…</span> : null}
      </pre>
      {errors.length > 0 ? (
        <div className="mt-4 max-h-[40vh] shrink-0 space-y-3 overflow-auto overscroll-contain">
          {errors.map((entry) => (
            <div
              key={entry.key}
              className={
                entry.tone === "failed"
                  ? "rounded-lg border border-destructive/30 bg-destructive/10 p-4"
                  : "rounded-lg border bg-muted/40 p-4"
              }
            >
              <h3
                className={
                  entry.tone === "failed"
                    ? "text-sm font-semibold text-destructive"
                    : "text-sm font-semibold text-muted-foreground"
                }
              >
                {entry.title}
              </h3>
              <pre
                className={
                  entry.tone === "failed"
                    ? "mt-2 max-h-[20vh] overflow-auto overscroll-contain whitespace-pre-wrap break-words rounded-md border border-destructive/20 bg-background/70 p-3 font-mono text-xs leading-5 text-destructive"
                    : "mt-2 max-h-[20vh] overflow-auto overscroll-contain whitespace-pre-wrap break-words rounded-md border bg-background/70 p-3 font-mono text-xs leading-5"
                }
              >
                {entry.message}
              </pre>
            </div>
          ))}
        </div>
      ) : null}
    </div>
  );
}
