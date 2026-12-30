import { useCallback, useEffect, useState } from "react";
import { Pencil, Play, Plus, Trash2, X } from "lucide-react";
import {
  api,
  type Schedule,
  type TransformModelRow,
  type TransformRunRow,
} from "../../api.ts";
import { MultiSelect } from "../../components/multi-select.tsx";
import { Button } from "../../components/ui/button.tsx";
import { Checkbox } from "../../components/ui/checkbox.tsx";
import { Input } from "../../components/ui/input.tsx";
import { Switch } from "../../components/ui/switch.tsx";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../../components/ui/table.tsx";
import { Textarea } from "../../components/ui/textarea.tsx";
import { ScheduleEditor } from "../shared/schedule-editor.tsx";
import { StatusBadge } from "../shared/status-badge.tsx";

function scheduleLabel(schedule: Schedule): string {
  if (schedule.type === "interval") return `Every ${schedule.minutes} min`;
  if (schedule.type === "cron") return `${schedule.expression} (${schedule.timezone})`;
  return "Manual";
}

function triggerLabel(trigger: TransformRunRow["trigger"]): string {
  if (trigger === "sync") return "After sync";
  if (trigger === "schedule") return "Schedule";
  return "Manual";
}

function runSummary(run: TransformRunRow): string {
  const succeeded = run.results.filter((result) => result.status === "succeeded").length;
  const failed = run.results.filter((result) => result.status === "failed").length;
  const skipped = run.results.filter((result) => result.status === "skipped").length;
  const parts = [`${succeeded} succeeded`];
  if (failed > 0) parts.push(`${failed} failed`);
  if (skipped > 0) parts.push(`${skipped} skipped`);
  return parts.join(", ");
}

function TransformModelEditor(props: {
  connectionId: string;
  model: TransformModelRow | null;
  models: TransformModelRow[];
  onClose: () => void;
  onSaved: () => Promise<void>;
  onError: (message: string) => void;
}) {
  const existing = props.model;
  const [name, setName] = useState(existing?.name ?? "");
  const [sql, setSql] = useState(existing?.sql ?? "");
  const [dependsOn, setDependsOn] = useState<string[]>(existing?.depends_on ?? []);
  const [enabled, setEnabled] = useState(existing?.enabled ?? true);
  const [runAfterSync, setRunAfterSync] = useState(existing?.run_after_sync ?? true);
  const [schedule, setSchedule] = useState<Schedule>(existing?.schedule ?? { type: "manual" });
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const submit = async () => {
    if (!name.trim()) {
      setError("Name is required.");
      return;
    }
    if (!sql.trim()) {
      setError("SQL is required.");
      return;
    }
    setBusy(true);
    setError(null);
    try {
      await api(
        existing ? `/transforms/${existing.id}` : `/connections/${props.connectionId}/transforms`,
        {
          method: existing ? "PATCH" : "POST",
          body: JSON.stringify({
            name: name.trim(),
            sql,
            dependsOn,
            enabled,
            runAfterSync,
            schedule,
          }),
        },
      );
      await props.onSaved();
      props.onClose();
    } catch (caught) {
      const message = caught instanceof Error ? caught.message : String(caught);
      setError(message);
      props.onError(message);
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="fixed inset-0 z-50">
      <button
        type="button"
        aria-label="Close transform editor"
        className="absolute inset-0 bg-foreground/30 backdrop-blur-sm"
        onClick={props.onClose}
      />
      <aside
        role="dialog"
        aria-modal="true"
        aria-label={existing ? "Edit SQL transform" : "New SQL transform"}
        className="absolute inset-y-0 right-0 flex w-full max-w-3xl flex-col border-l bg-background shadow-2xl"
      >
        <div className="flex items-start justify-between border-b px-5 py-4">
          <div>
            <h2 className="text-lg font-semibold">
              {existing ? "Edit SQL transform" : "New SQL transform"}
            </h2>
            <p className="text-xs text-muted-foreground">
              Post-load SQL model with optional independent schedule and post-sync trigger.
            </p>
          </div>
          <Button variant="ghost" size="icon" aria-label="Close" onClick={props.onClose}>
            <X className="h-4 w-4" />
          </Button>
        </div>
        <div className="min-h-0 flex-1 overflow-auto p-5">
          <div className="grid gap-4">
            <label className="config-field">
              <span className="field-label">Name</span>
              <Input value={name} onChange={(event) => setName(event.target.value)} />
            </label>
            <label className="config-field">
              <span className="field-label">SQL</span>
              <Textarea
                className="min-h-48 font-mono text-xs"
                value={sql}
                onChange={(event) => setSql(event.target.value)}
              />
              <span className="field-hint">
                Single statement targeting the destination database. Dependencies run first in
                topological order.
              </span>
            </label>
            <div className="config-field">
              <span className="field-label">Depends on models</span>
              <MultiSelect
                value={dependsOn}
                options={props.models
                  .filter((model) => model.name !== existing?.name)
                  .map((model) => model.name)}
                onChange={setDependsOn}
                placeholder="No model dependencies"
              />
            </div>
            <div className="grid gap-4 sm:grid-cols-2">
              <label className="checkbox">
                <Checkbox
                  checked={enabled}
                  onCheckedChange={(checked) => setEnabled(checked === true)}
                />
                Enabled
              </label>
              <label className="checkbox">
                <Checkbox
                  checked={runAfterSync}
                  onCheckedChange={(checked) => setRunAfterSync(checked === true)}
                />
                Run after successful sync
              </label>
            </div>
            <div className="config-field">
              <span className="field-label">Independent schedule</span>
              <ScheduleEditor value={schedule} onChange={setSchedule} />
              <span className="field-hint">
                Scheduled runs execute the model and its declared upstream dependencies without
                syncing source data first.
              </span>
            </div>
            {error ? (
              <p className="error small" role="alert">
                {error}
              </p>
            ) : null}
          </div>
        </div>
        <div className="flex items-center justify-end gap-2 border-t px-5 py-3">
          <Button type="button" variant="outline" disabled={busy} onClick={props.onClose}>
            Cancel
          </Button>
          <Button type="button" disabled={busy} onClick={() => void submit()}>
            {busy ? "Saving…" : existing ? "Save changes" : "Create transform"}
          </Button>
        </div>
      </aside>
    </div>
  );
}

export default function SqlTransformsSection(props: {
  connectionId: string;
  canEdit: boolean;
  onError: (message: string) => void;
}) {
  const [models, setModels] = useState<TransformModelRow[]>([]);
  const [runs, setRuns] = useState<TransformRunRow[]>([]);
  const [loading, setLoading] = useState(true);
  const [editor, setEditor] = useState<{ model: TransformModelRow | null } | null>(null);
  const [busyId, setBusyId] = useState<string | null>(null);

  const load = useCallback(async () => {
    try {
      const response = await api<{ models: TransformModelRow[]; runs: TransformRunRow[] }>(
        `/connections/${props.connectionId}/transforms`,
      );
      setModels(response.models);
      setRuns(response.runs);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setLoading(false);
    }
  }, [props.connectionId, props.onError]);

  useEffect(() => {
    setLoading(true);
    setModels([]);
    setRuns([]);
    setEditor(null);
    void load();
  }, [load]);

  const toggle = async (model: TransformModelRow, enabled: boolean) => {
    setBusyId(model.id);
    try {
      await api(`/transforms/${model.id}`, {
        method: "PATCH",
        body: JSON.stringify({ enabled }),
      });
      await load();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusyId(null);
    }
  };

  const run = async (model: TransformModelRow) => {
    setBusyId(model.id);
    try {
      const summary = await api<{
        models: number;
        succeeded: number;
        failed: number;
        skipped: number;
        run: TransformRunRow | null;
      }>(`/transforms/${model.id}/run`, { method: "POST" });
      await load();
      if (summary.failed > 0 || summary.succeeded === 0) {
        const failedModels = (summary.run?.results ?? [])
          .filter((result) => result.status !== "succeeded")
          .map((result) => (result.error ? `${result.name}: ${result.error}` : `${result.name}: ${result.status}`))
          .join("; ");
        props.onError(
          failedModels || summary.run?.error_message || `transform "${model.name}" did not succeed`,
        );
      }
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusyId(null);
    }
  };

  const remove = async (model: TransformModelRow) => {
    if (!window.confirm(`Delete transform "${model.name}"?`)) return;
    setBusyId(model.id);
    try {
      await api(`/transforms/${model.id}`, { method: "DELETE" });
      await load();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusyId(null);
    }
  };

  return (
    <section className="mt-8">
      <div className="section-head">
        <div>
          <h3 className="text-base font-semibold">Post-load SQL transforms</h3>
          <p className="muted small">
            SQL models run in dependency order after syncs or on independent schedules.
          </p>
        </div>
        <Button
          type="button"
          size="sm"
          disabled={!props.canEdit}
          onClick={() => setEditor({ model: null })}
        >
          <Plus className="h-4 w-4" />
          New SQL transform
        </Button>
      </div>

      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Model</TableHead>
            <TableHead>Depends on</TableHead>
            <TableHead>Schedule</TableHead>
            <TableHead>After sync</TableHead>
            <TableHead>Enabled</TableHead>
            <TableHead />
          </TableRow>
        </TableHeader>
        <TableBody>
          {loading ? (
            <TableRow>
              <TableCell colSpan={6} className="text-muted-foreground">
                Loading SQL transforms…
              </TableCell>
            </TableRow>
          ) : models.length === 0 ? (
            <TableRow>
              <TableCell colSpan={6} className="text-muted-foreground">
                No SQL transform models configured for this connection.
              </TableCell>
            </TableRow>
          ) : (
            models.map((model) => (
              <TableRow key={model.id}>
                <TableCell>
                  <div className="font-medium">{model.name}</div>
                  <div className="max-w-[360px] truncate font-mono text-xs text-muted-foreground">
                    {model.sql}
                  </div>
                </TableCell>
                <TableCell className="text-xs">
                  {model.depends_on.length > 0 ? model.depends_on.join(", ") : "—"}
                </TableCell>
                <TableCell>
                  <div>{scheduleLabel(model.schedule)}</div>
                  {model.next_run_at ? (
                    <div className="text-xs text-muted-foreground">
                      next {new Date(model.next_run_at).toLocaleString()}
                    </div>
                  ) : null}
                </TableCell>
                <TableCell>{model.run_after_sync ? "Yes" : "No"}</TableCell>
                <TableCell>
                  <Switch
                    checked={model.enabled}
                    disabled={!props.canEdit || busyId === model.id}
                    aria-label={`Enable ${model.name}`}
                    onCheckedChange={(value) => void toggle(model, value === true)}
                  />
                </TableCell>
                <TableCell className="whitespace-nowrap">
                  <div className="flex items-center gap-1">
                    <Button
                      variant="ghost"
                      size="icon"
                      title="Run now with dependencies"
                      aria-label={`Run ${model.name}`}
                      disabled={!props.canEdit || busyId === model.id}
                      onClick={() => void run(model)}
                    >
                      <Play className="h-4 w-4" />
                    </Button>
                    <Button
                      variant="ghost"
                      size="icon"
                      aria-label={`Edit ${model.name}`}
                      disabled={!props.canEdit || busyId === model.id}
                      onClick={() => setEditor({ model })}
                    >
                      <Pencil className="h-4 w-4" />
                    </Button>
                    <Button
                      variant="ghost"
                      size="icon"
                      aria-label={`Delete ${model.name}`}
                      disabled={!props.canEdit || busyId === model.id}
                      onClick={() => void remove(model)}
                    >
                      <Trash2 className="h-4 w-4" />
                    </Button>
                  </div>
                </TableCell>
              </TableRow>
            ))
          )}
        </TableBody>
      </Table>

      {runs.length > 0 ? (
        <div className="mt-6">
          <h4 className="mb-2 text-sm font-semibold">Recent SQL transform runs</h4>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Started</TableHead>
                <TableHead>Trigger</TableHead>
                <TableHead>Status</TableHead>
                <TableHead>Models</TableHead>
                <TableHead>Duration</TableHead>
                <TableHead>Error</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {runs.slice(0, 10).map((run) => (
                <TableRow key={run.id}>
                  <TableCell className="text-xs">{new Date(run.started_at).toLocaleString()}</TableCell>
                  <TableCell>{triggerLabel(run.trigger)}</TableCell>
                  <TableCell>
                    <StatusBadge status={run.status} />
                  </TableCell>
                  <TableCell className="text-xs">{runSummary(run)}</TableCell>
                  <TableCell>{run.duration_ms} ms</TableCell>
                  <TableCell className="max-w-[280px] truncate text-xs text-muted-foreground">
                    {run.error_message ?? "—"}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </div>
      ) : null}

      {editor ? (
        <TransformModelEditor
          connectionId={props.connectionId}
          model={editor.model}
          models={models}
          onClose={() => setEditor(null)}
          onSaved={load}
          onError={props.onError}
        />
      ) : null}
    </section>
  );
}
