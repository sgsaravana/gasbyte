import { useEffect, useState } from "react";
import { createPortal } from "react-dom";
import { Loader2, Play, X } from "lucide-react";
import { api, type ConnectionBundle, type ConnectionSummary, type Job, type StreamConfigRow } from "../api.ts";
import { Button } from "./ui/button.tsx";
import { Checkbox } from "./ui/checkbox.tsx";

function streamKey(row: Pick<StreamConfigRow, "namespace" | "stream">): string {
  return `${row.namespace}\u0000${row.stream}`;
}

export function RunSyncDialog(props: {
  connection: ConnectionSummary;
  onClose: () => void;
  onStarted: (job: Job) => void;
}) {
  const [rows, setRows] = useState<StreamConfigRow[]>([]);
  const [selected, setSelected] = useState<Set<string>>(new Set());
  const [loading, setLoading] = useState(true);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    api<ConnectionBundle>(`/connections/${props.connection.id}`)
      .then((bundle) => {
        if (cancelled) return;
        const enabled = bundle.streams.filter((row) => row.selected);
        setRows(enabled);
        setSelected(new Set(enabled.map(streamKey)));
      })
      .catch((caught) => {
        if (!cancelled) setError(caught instanceof Error ? caught.message : String(caught));
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [props.connection.id]);

  const toggle = (key: string) => {
    setSelected((previous) => {
      const next = new Set(previous);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
  };

  const run = async () => {
    if (selected.size === 0) return;
    setBusy(true);
    setError(null);
    try {
      const streams = rows
        .filter((row) => selected.has(streamKey(row)))
        .map((row) => ({ namespace: row.namespace, stream: row.stream }));
      const response = await api<{ job: Job }>(`/connections/${props.connection.id}/sync`, {
        method: "POST",
        body: JSON.stringify({ streams }),
      });
      props.onStarted(response.job);
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  return createPortal(
    <div
      className="fixed inset-0 z-50 flex items-center justify-center p-4"
      role="presentation"
      onMouseDown={(event) => {
        if (event.target === event.currentTarget && !busy) props.onClose();
      }}
    >
      <div className="absolute inset-0 bg-black/40" aria-hidden="true" />
      <div
        role="dialog"
        aria-modal="true"
        aria-label={`Run sync for ${props.connection.name}`}
        className="relative z-10 flex max-h-[85vh] w-full max-w-lg flex-col overflow-hidden rounded-xl border bg-card shadow-2xl"
      >
        <div className="flex items-start justify-between gap-4 border-b p-5">
          <div>
            <h2 className="text-lg font-semibold">Run sync</h2>
            <p className="mt-1 text-xs text-muted-foreground">
              {props.connection.name} · {props.connection.source_name} → {props.connection.destination_name}
            </p>
          </div>
          <Button variant="ghost" size="icon" aria-label="Close run sync" onClick={props.onClose} disabled={busy}>
            <X className="h-4 w-4" />
          </Button>
        </div>

        <div className="min-h-0 flex-1 overflow-y-auto p-5">
          <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
            <span className="text-sm font-medium">
              Streams ({selected.size} of {rows.length})
            </span>
            <div className="flex flex-wrap items-center gap-1">
              <Button
                size="sm"
                variant="outline"
                disabled={loading || busy || rows.length === 0}
                onClick={() => setSelected(new Set(rows.map(streamKey)))}
              >
                Select all
              </Button>
              <Button
                size="sm"
                variant="ghost"
                disabled={loading || busy || selected.size === 0}
                onClick={() => setSelected(new Set())}
              >
                Deselect all
              </Button>
            </div>
          </div>

          {loading ? (
            <p className="flex items-center justify-center gap-2 py-10 text-sm text-muted-foreground">
              <Loader2 className="h-4 w-4 animate-spin" />
              Loading streams…
            </p>
          ) : rows.length === 0 ? (
            <p className="rounded-lg border bg-muted/30 px-4 py-6 text-center text-sm text-muted-foreground">
              This connection has no enabled streams.
            </p>
          ) : (
            <div className="divide-y overflow-hidden rounded-lg border bg-card">
              {rows.map((row) => {
                const key = streamKey(row);
                return (
                  <label
                    key={key}
                    className="flex cursor-pointer items-center gap-3 px-3 py-2.5 text-sm hover:bg-accent"
                  >
                    <Checkbox
                      checked={selected.has(key)}
                      onCheckedChange={() => toggle(key)}
                      disabled={busy}
                    />
                    <span className="font-mono">{row.stream}</span>
                    <span className="ml-auto text-xs text-muted-foreground">{row.namespace}</span>
                  </label>
                );
              })}
            </div>
          )}

          {error ? <p className="mt-3 text-sm text-destructive">{error}</p> : null}
          {!loading && rows.length > 0 && selected.size === 0 ? (
            <p className="mt-3 text-xs text-muted-foreground">Select at least one stream to run the sync.</p>
          ) : null}
        </div>

        <div className="flex items-center justify-end gap-2 border-t p-4">
          <Button variant="outline" onClick={props.onClose} disabled={busy}>
            Cancel
          </Button>
          <Button onClick={() => void run()} disabled={busy || loading || selected.size === 0}>
            {busy ? <Loader2 className="h-4 w-4 animate-spin" /> : <Play className="h-4 w-4" />}
            Run sync
          </Button>
        </div>
      </div>
    </div>,
    document.body,
  );
}
