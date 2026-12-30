import { useCallback, useEffect, useRef, useState } from "react";
import { ArrowLeft, Plus, RefreshCw } from "lucide-react";
import {
  Unauthorized,
  api,
  type Catalog,
  type ConnectionBundle,
  type ConnectionDetailRow,
  type Schedule,
  type SchemaEvaluation,
  type SecretInfo,
} from "../../api.ts";
import { SelectField } from "../../components/select-field.tsx";
import { Button } from "../../components/ui/button.tsx";
import { Checkbox } from "../../components/ui/checkbox.tsx";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../../components/ui/table.tsx";
import { ModeGuide } from "../shared/mode-guide.tsx";
import { ScheduleEditor } from "../shared/schedule-editor.tsx";
import { StatusBadge } from "../shared/status-badge.tsx";
import AddStreamsPanel from "./add-streams-panel.tsx";
import ConnectionNotifications from "./connection-notifications.tsx";
import SqlTransformsSection from "./sql-transforms.tsx";
 import StreamEditorRow from "./stream-editor-row.tsx";
 import { streamDraftKey, type StreamDraft } from "./stream-drafts.ts";
 import { stableJson } from "../../lib/stable-json.ts";

export default function ConnectionDetail(props: {
  id: string;
  onClose: () => void;
  onChanged: () => Promise<void>;
  onError: (message: string) => void;
  canEdit: boolean;
  onOpenTriggers: () => void;
  secrets: SecretInfo[];
}) {
  const { id, onClose, onChanged, onError } = props;
  const [bundle, setBundle] = useState<ConnectionBundle | null>(null);
  const [evaluation, setEvaluation] = useState<SchemaEvaluation | null>(null);
  const [busy, setBusy] = useState(false);
  const [loading, setLoading] = useState(true);
  const [status, setStatus] = useState<"active" | "paused">("active");
  const [policy, setPolicy] = useState<ConnectionDetailRow["schema_policy"]>("manual");
  const [schedule, setSchedule] = useState<Schedule>({ type: "manual" });
  const [autoBackfill, setAutoBackfill] = useState(false);
  const [adding, setAdding] = useState(false);
  const [addCatalog, setAddCatalog] = useState<Catalog | null>(null);
  const [drafts, setDrafts] = useState<Record<string, StreamDraft>>({});
  const [savingAll, setSavingAll] = useState(false);
  const [saveAllError, setSaveAllError] = useState<string | null>(null);
  const [selectionCommand, setSelectionCommand] = useState<{ selected: boolean; nonce: number } | null>(null);
  const activeIdRef = useRef<string | null>(id);
  const aliveRef = useRef(true);
  const loadSequence = useRef(0);

  useEffect(() => {
    aliveRef.current = true;
    return () => {
      aliveRef.current = false;
    };
  }, []);

  useEffect(() => {
    activeIdRef.current = id;
    return () => {
      if (activeIdRef.current === id) activeIdRef.current = null;
    };
  }, [id]);

  const isActive = useCallback(
    () => aliveRef.current && activeIdRef.current === id,
    [id],
  );

  const applyBundle = useCallback((next: ConnectionBundle) => {
    setBundle(next);
    setStatus(next.connection.status);
    setPolicy(next.connection.schema_policy);
    setSchedule(next.connection.schedule);
    setAutoBackfill(next.connection.auto_backfill);
    const keys = new Set(next.streams.map((stream) => streamDraftKey(stream.namespace, stream.stream)));
    setDrafts((previous) => {
      const remaining = Object.entries(previous).filter(([key]) => keys.has(key));
      return remaining.length === Object.keys(previous).length ? previous : Object.fromEntries(remaining);
    });
  }, []);

  const load = useCallback(async (): Promise<ConnectionBundle | null> => {
    if (!aliveRef.current || activeIdRef.current !== id) return null;
    const request = ++loadSequence.current;
    setLoading(true);
    try {
      const next = await api<ConnectionBundle>(`/connections/${id}`);
      if (!aliveRef.current || activeIdRef.current !== id || request !== loadSequence.current) return null;
      applyBundle(next);
      return next;
    } catch (caught) {
      if (!aliveRef.current || activeIdRef.current !== id || request !== loadSequence.current) return null;
      throw caught;
    } finally {
      if (aliveRef.current && activeIdRef.current === id && request === loadSequence.current) {
        setLoading(false);
      }
    }
  }, [id, applyBundle]);

  useEffect(() => {
    loadSequence.current += 1;
    setBundle(null);
    setEvaluation(null);
    setStatus("active");
    setPolicy("manual");
    setSchedule({ type: "manual" });
    setAutoBackfill(false);
    setAdding(false);
    setAddCatalog(null);
    setDrafts({});
    setSavingAll(false);
    setSaveAllError(null);
    setBusy(false);
    setSelectionCommand(null);
    setLoading(true);
    void load().catch((caught) => {
      if (aliveRef.current && activeIdRef.current === id && !(caught instanceof Unauthorized)) {
        onError(caught instanceof Error ? caught.message : String(caught));
      }
    });
    return () => {
      loadSequence.current += 1;
    };
  }, [id, load, onError]);

  const fail = useCallback(
    (caught: unknown) => {
      if (!isActive() || caught instanceof Unauthorized) return;
      onError(caught instanceof Error ? caught.message : String(caught));
    },
    [isActive, onError],
  );

  const reportError = useCallback(
    (message: string) => {
      if (isActive() && message !== "unauthorized") onError(message);
    },
    [isActive, onError],
  );

  const setAllStreamsSelected = (selected: boolean) => {
    setSelectionCommand((previous) => ({ selected, nonce: (previous?.nonce ?? 0) + 1 }));
  };

  const reportDraft = useCallback((key: string, draft: StreamDraft | null) => {
    if (!isActive()) return;
    setDrafts((previous) => {
      if (!draft) {
        if (!(key in previous)) return previous;
        const next = { ...previous };
        delete next[key];
        return next;
      }
      const existing = previous[key];
      if (
        existing &&
        stableJson(existing.body) === stableJson(draft.body) &&
        stableJson(existing.errors) === stableJson(draft.errors)
      ) {
        return previous;
      }
      return { ...previous, [key]: draft };
    });
  }, [isActive]);

  const saveAllStreams = async () => {
    if (!isActive() || loading || busy || !bundle || bundle.connection.id !== id) return;
    const pending = Object.values(drafts);
    if (pending.length === 0) return;
    if (pending.some((draft) => draft.errors.length > 0)) {
      fail("Fix the highlighted stream errors before saving.");
      return;
    }
    setSavingAll(true);
    setSaveAllError(null);
    let currentDraft: StreamDraft | null = null;
    try {
      for (const draft of pending) {
        if (!isActive()) return;
        currentDraft = draft;
        await api(
          `/connections/${id}/streams/${encodeURIComponent(draft.namespace)}/${encodeURIComponent(draft.stream)}`,
          {
            method: "PATCH",
            body: JSON.stringify(draft.body),
          },
        );
        if (!isActive()) return;
      }
      setDrafts({});
      const next = await load();
      if (!isActive() || !next) return;
      await onChanged();
    } catch (caught) {
      if (!(caught instanceof Unauthorized)) {
        const message = caught instanceof Error ? caught.message : String(caught);
        setSaveAllError(
          currentDraft
            ? `Failed to save ${currentDraft.namespace}.${currentDraft.stream}: ${message}`
            : message,
        );
      }
      fail(caught);
    } finally {
      if (isActive()) setSavingAll(false);
    }
  };

  const dirtyCount = Object.keys(drafts).length;
  const draftsInvalid = Object.values(drafts).some((draft) => draft.errors.length > 0);

  const saveSettings = async () => {
    if (!isActive() || loading || busy || !bundle || bundle.connection.id !== id) return;
    setBusy(true);
    try {
      await api(`/connections/${id}`, {
        method: "PATCH",
        body: JSON.stringify({ status, schemaPolicy: policy, schedule, autoBackfill }),
      });
      if (!isActive()) return;
      const next = await load();
      if (!isActive() || !next) return;
      await onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      if (isActive()) setBusy(false);
    }
  };

  const refreshSchema = async () => {
    if (!isActive() || loading || busy || !bundle || bundle.connection.id !== id) return;
    setBusy(true);
    try {
      const result = await api<SchemaEvaluation>(`/connections/${id}/discover`, { method: "POST" });
      if (!isActive()) return;
      setEvaluation(result);
      const next = await load();
      if (!isActive() || !next) return;
      await onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      if (isActive()) setBusy(false);
    }
  };

  const openAddStreams = async () => {
    if (!isActive() || loading || busy || !bundle || bundle.connection.id !== id) return;
    setBusy(true);
    try {
      const result = await api<SchemaEvaluation>(`/connections/${id}/discover`, { method: "POST" });
      if (!isActive()) return;
      setEvaluation(result);
      setAddCatalog(result.catalog);
      setAdding(true);
      const next = await load();
      if (!isActive() || !next) return;
      await onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      if (isActive()) setBusy(false);
    }
  };

  const applySchema = async () => {
    if (!isActive() || loading || busy || !bundle || bundle.connection.id !== id) return;
    setBusy(true);
    try {
      const result = await api<{ bundle: ConnectionBundle; evaluation: SchemaEvaluation }>(
        `/connections/${id}/schema/apply`,
        {
          method: "POST",
          body: JSON.stringify({ includeNewStreams: false }),
        },
      );
      if (!isActive()) return;
      applyBundle(result.bundle);
      setEvaluation(result.evaluation);
      const next = await load();
      if (!isActive() || !next) return;
      await onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      if (isActive()) setBusy(false);
    }
  };

  if (!bundle || bundle.connection.id !== id) {
    return (
      <section>
        <div className="section-head">
          <h2>Connection</h2>
          <Button type="button" variant="ghost" onClick={onClose}>
            <ArrowLeft className="h-4 w-4" />
            Back to connections
          </Button>
        </div>
        <div className="card">
          <p className="py-10 text-center text-muted-foreground">Loading connection…</p>
        </div>
      </section>
    );
  }

  const availableStreams = (addCatalog?.streams ?? []).filter(
    (stream) =>
      !bundle.streams.some(
        (row) => row.namespace === stream.namespace && row.stream === stream.name,
      ),
  );
  const controlsDisabled = loading || busy || bundle.connection.id !== id;
  const evaluationNeedsApply =
    evaluation !== null &&
    evaluation.status !== "applied" &&
    (evaluation.status === "pending" ||
      evaluation.status === "paused" ||
      evaluation.diff.changes.length > 0);
  const canApplySchema = Boolean(bundle.connection.pending_catalog) || evaluationNeedsApply;

  return (
    <div className="card detail">
      <div className="section-head">
        <div>
          <h3>
            {bundle.connection.name} <StatusBadge status={bundle.connection.status} />
          </h3>
          <p className="muted mt-1">
            {bundle.source.name} → {bundle.destination.name}
          </p>
        </div>
        <div className="flex flex-col items-end gap-2 text-right">
          <Button type="button" variant="ghost" onClick={onClose}>
            <ArrowLeft className="h-4 w-4" />
            Back to connections
          </Button>
          <span className="muted small">
            {bundle.connection.next_run_at
              ? `next run ${new Date(bundle.connection.next_run_at).toLocaleString()}`
              : "manual schedule"}
          </span>
        </div>
      </div>

      <div className="grid-3">
        <label>
          Status
          <SelectField
            value={status}
            onValueChange={(value) => setStatus(value as "active" | "paused")}
            options={[
              { value: "active", label: "Active" },
              { value: "paused", label: "Paused" },
            ]}
          />
        </label>
        <label>
          Schema policy
          <SelectField
            value={policy}
            onValueChange={(value) => setPolicy(value as ConnectionDetailRow["schema_policy"])}
            options={[
              { value: "manual", label: "Manual approval" },
              { value: "propagate_fields", label: "Propagate field changes" },
              { value: "propagate_all", label: "Propagate fields and streams" },
              { value: "pause", label: "Pause on any change" },
            ]}
          />
        </label>
        <label className="checkbox">
          <Checkbox checked={autoBackfill} onCheckedChange={(checked) => setAutoBackfill(checked === true)} />
          backfill new columns
        </label>
      </div>
      <ScheduleEditor value={schedule} onChange={setSchedule} />
      <div className="row">
        <Button disabled={controlsDisabled} onClick={() => void saveSettings()}>
          Save settings
        </Button>
        <Button variant="outline" disabled={controlsDisabled} onClick={() => void refreshSchema()}>
          <RefreshCw className="h-4 w-4" />
          Refresh schema
        </Button>
        <Button variant="outline" disabled={controlsDisabled} onClick={() => void openAddStreams()}>
          <Plus className="h-4 w-4" />
          Add streams
        </Button>
        {canApplySchema ? (
          <Button disabled={controlsDisabled} onClick={() => void applySchema()}>
            Apply pending changes
          </Button>
        ) : null}
      </div>

      {adding ? (
        <AddStreamsPanel
          connectionId={id}
          streams={availableStreams}
          onAdded={async () => {
            if (!isActive()) return;
            const next = await load();
            if (!isActive() || !next) return;
            await onChanged();
            if (!isActive()) return;
            setAdding(false);
            setAddCatalog(null);
          }}
          onClose={() => setAdding(false)}
          onError={reportError}
        />
      ) : null}

      {evaluation ? (
        <div className="diff">
          <div className="row">
            <strong>Schema check:</strong> <StatusBadge status={evaluation.status} />
            <span className="muted small">
              {evaluation.diff.changes.length} changes
              {evaluation.diff.breaking ? " (breaking)" : ""}
            </span>
            {evaluationNeedsApply ? (
              <Button
                variant="outline"
                size="sm"
                disabled={controlsDisabled}
                onClick={() => void applySchema()}
              >
                Apply
              </Button>
            ) : null}
          </div>
          {evaluation.diff.changes.length > 0 ? (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Change</TableHead>
                  <TableHead>Stream</TableHead>
                  <TableHead>Field</TableHead>
                  <TableHead>Breaking</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {evaluation.diff.changes.map((change, index) => (
                  <TableRow key={`${change.kind}-${change.stream}-${change.field ?? index}`}>
                    <TableCell>{change.kind}</TableCell>
                    <TableCell>{change.stream}</TableCell>
                    <TableCell>{change.field ?? ""}</TableCell>
                    <TableCell>{change.breaking ? "yes" : "no"}</TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          ) : (
            <p className="muted small">Schema is up to date.</p>
          )}
          {evaluation.status === "paused" ? (
            <p className="error small">
              The connection is paused. Apply the schema, fix the stream cursor/primary key if needed, then set it active.
            </p>
          ) : null}
        </div>
      ) : null}

      <div className="row flex-wrap items-center justify-between gap-3">
        <p className="muted small">
          Turning a stream off skips it but keeps its settings. Use the remove button to delete the
          stream configuration and checkpoint.
        </p>
        <Button
          size="sm"
          disabled={controlsDisabled || savingAll || dirtyCount === 0 || draftsInvalid}
          onClick={() => void saveAllStreams()}
        >
          {savingAll ? "Saving…" : dirtyCount > 0 ? `Save all (${dirtyCount})` : "Save all"}
        </Button>
        <div className="row gap-2">
          <Button
            variant="outline"
            size="sm"
            disabled={savingAll || bundle.streams.length === 0}
            onClick={() => setAllStreamsSelected(true)}
          >
            Enable all
          </Button>
          <Button
            variant="outline"
            size="sm"
            disabled={savingAll || bundle.streams.length === 0}
            onClick={() => setAllStreamsSelected(false)}
          >
            Disable all
          </Button>
        </div>
      </div>
      {draftsInvalid ? (
        <p className="error small">Fix the highlighted stream errors before saving.</p>
      ) : null}
      {saveAllError ? (
        <p className="error small" role="alert">
          {saveAllError}
        </p>
      ) : null}

      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Sync</TableHead>
            <TableHead>Stream</TableHead>
            <TableHead>Read</TableHead>
            <TableHead>Write</TableHead>
            <TableHead>Cursor</TableHead>
            <TableHead>Primary key</TableHead>
            <TableHead>Columns</TableHead>
            <TableHead>Hashed fields</TableHead>
            <TableHead>Delete mode</TableHead>
            <TableHead />
          </TableRow>
        </TableHeader>
        <TableBody>
          {bundle.streams.map((row) => {
            const discovered = bundle.connection.discovered_catalog?.streams.find(
              (stream) => stream.namespace === row.namespace && stream.name === row.stream,
            );
            return (
              <StreamEditorRow
                key={`${row.namespace}.${row.stream}`}
                connectionId={id}
                row={row}
                canRemove={bundle.streams.length > 1}
                savingAll={savingAll}
                selectionCommand={selectionCommand}
                supportedReadModes={discovered?.supportedReadModes ?? []}
                discoveredPrimaryKey={discovered?.primaryKey ?? []}
                onDraftChange={reportDraft}
                onSaved={async () => {
                  if (!isActive()) return;
                  const next = await load();
                  if (!isActive() || !next) return;
                  await onChanged();
                }}
                onError={reportError}
              />
            );
          })}
        </TableBody>
      </Table>
       <ModeGuide includeDelete />

       <SqlTransformsSection
         connectionId={id}
         canEdit={props.canEdit}
         onError={reportError}
       />

       <ConnectionNotifications
        connectionId={id}
        canEdit={props.canEdit}
        onOpenTriggers={props.onOpenTriggers}
        secrets={props.secrets}
        onError={reportError}
      />
    </div>
  );
}
