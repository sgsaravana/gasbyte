import { useEffect, useState } from "react";
import { RefreshCw, X } from "lucide-react";
import {
  api,
  type AuditFilterOptions,
  type AuditPage,
  type AuditRow,
} from "../../api.ts";
import { MultiSelect } from "../../components/multi-select.tsx";
import { Badge as UiBadge } from "../../components/ui/badge.tsx";
import { Button } from "../../components/ui/button.tsx";
import { Input } from "../../components/ui/input.tsx";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../../components/ui/table.tsx";

export default function AuditLog({ onError }: { onError: (message: string) => void }) {
  const [actors, setActors] = useState<string[]>([]);
  const [actions, setActions] = useState<string[]>([]);
  const [actorOptions, setActorOptions] = useState<string[]>([]);
  const [actionOptions, setActionOptions] = useState<string[]>([]);
  const [objectId, setObjectId] = useState("");
  const [status, setStatus] = useState("");
  const [from, setFrom] = useState("");
  const [to, setTo] = useState("");
  const [rows, setRows] = useState<AuditRow[]>([]);
  const [hasMore, setHasMore] = useState(false);
  const [busy, setBusy] = useState(false);

  const loadFilterOptions = async () => {
    try {
      const response = await api<AuditFilterOptions>("/audit/filters");
      setActorOptions(response.actors);
      setActionOptions(response.actions);
    } catch (caught) {
      onError(caught instanceof Error ? caught.message : String(caught));
    }
  };

  const fetchPage = async (
    offset: number,
    append: boolean,
    filters = { actors, actions, objectId, status, from, to },
  ) => {
    setBusy(true);
    try {
      const params = new URLSearchParams({ limit: "50", offset: String(offset) });
      for (const actor of filters.actors) params.append("actor", actor);
      for (const action of filters.actions) params.append("action", action);
      if (filters.objectId.trim()) params.set("objectId", filters.objectId.trim());
      if (filters.status.trim()) params.set("status", filters.status.trim());
      if (filters.from) params.set("from", new Date(filters.from).toISOString());
      if (filters.to) params.set("to", new Date(filters.to).toISOString());
      const response = await api<AuditPage>(`/audit?${params.toString()}`);
      setRows((current) => (append ? [...current, ...response.audit] : response.audit));
      setHasMore(response.has_more);
    } catch (caught) {
      onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  useEffect(() => {
    void fetchPage(0, false);
    void loadFilterOptions();
  }, []);

  const clearFilters = () => {
    const cleared = { actors: [], actions: [], objectId: "", status: "", from: "", to: "" };
    setActors(cleared.actors);
    setActions(cleared.actions);
    setObjectId(cleared.objectId);
    setStatus(cleared.status);
    setFrom(cleared.from);
    setTo(cleared.to);
    void fetchPage(0, false, cleared);
  };

  const hasFilters =
    actors.length > 0 ||
    actions.length > 0 ||
    objectId.trim() !== "" ||
    status.trim() !== "" ||
    from !== "" ||
    to !== "";

  return (
    <section>
      <div className="section-head">
        <div>
          <h2>Audit log</h2>
          <p className="muted text-sm">
            Every API action, including reads, denials, and failures. Health and metrics probes are excluded.
          </p>
        </div>
      </div>

      <form
        className="card"
        onSubmit={(event) => {
          event.preventDefault();
          void fetchPage(0, false);
        }}
      >
        <div className="grid-3">
          <label>
            Actor
            <MultiSelect
              value={actors}
              options={actorOptions}
              onChange={setActors}
              placeholder="All actors"
            />
          </label>
          <label>
            Action
            <MultiSelect
              value={actions}
              options={actionOptions}
              onChange={setActions}
              placeholder="All actions"
            />
          </label>
          <label>
            Object ID
            <Input value={objectId} onChange={(event) => setObjectId(event.target.value)} placeholder="resource id" />
          </label>
        </div>
        <div className="grid-3">
          <label>
            Status
            <Input
              inputMode="numeric"
              value={status}
              onChange={(event) => setStatus(event.target.value.replace(/[^0-9]/g, ""))}
              placeholder="e.g. 403"
            />
          </label>
          <label>
            From
            <Input type="datetime-local" value={from} onChange={(event) => setFrom(event.target.value)} />
          </label>
          <label>
            To
            <Input type="datetime-local" value={to} onChange={(event) => setTo(event.target.value)} />
          </label>
        </div>
        <div className="row">
          <Button type="submit" disabled={busy}>
            Apply filters
          </Button>
          <Button
            variant="outline"
            type="button"
            disabled={busy}
            onClick={() => {
              void fetchPage(0, false);
              void loadFilterOptions();
            }}
          >
            <RefreshCw className="h-4 w-4" />
            Refresh
          </Button>
          {hasFilters ? (
            <Button type="button" variant="ghost" disabled={busy} onClick={clearFilters}>
              <X className="h-4 w-4" />
              Clear filters
            </Button>
          ) : null}
        </div>
      </form>

      <Table wrapperClassName="mt-6">
        <TableHeader>
          <TableRow>
            <TableHead>Time</TableHead>
            <TableHead>Actor</TableHead>
            <TableHead>Action</TableHead>
            <TableHead>Request</TableHead>
            <TableHead>Status</TableHead>
            <TableHead>Object</TableHead>
            <TableHead>Duration</TableHead>
            <TableHead>Detail</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {rows.map((row) => (
            <TableRow key={row.id}>
              <TableCell className="whitespace-nowrap text-muted-foreground">
                {new Date(row.ts).toLocaleString()}
              </TableCell>
              <TableCell>
                <div className="font-medium">{row.actor}</div>
                <div className="text-xs text-muted-foreground">
                  {row.role ?? "no role"} · {row.auth_mode ?? "unknown mode"}
                </div>
              </TableCell>
              <TableCell className="font-mono text-xs">{row.action}</TableCell>
              <TableCell>
                <div className="font-mono text-xs">{row.method ?? ""}</div>
                <div className="text-xs text-muted-foreground">{row.path ?? ""}</div>
              </TableCell>
              <TableCell>
                <UiBadge
                  variant={
                    row.status === null
                      ? "muted"
                      : row.status < 400
                        ? "success"
                        : row.status < 500
                          ? "warning"
                          : "destructive"
                  }
                >
                  {row.status ?? "—"}
                </UiBadge>
              </TableCell>
              <TableCell className="text-xs">
                <div>{row.object_type ?? "—"}</div>
                <div className="text-muted-foreground">{row.object_id ?? ""}</div>
              </TableCell>
              <TableCell className="whitespace-nowrap text-xs text-muted-foreground">
                {row.duration_ms === null ? "—" : `${row.duration_ms} ms`}
              </TableCell>
              <TableCell className="max-w-[320px] align-top">
                {row.detail ? (
                  <details>
                    <summary className="cursor-pointer text-xs text-muted-foreground">view</summary>
                    <pre className="mt-2 max-h-40 overflow-auto whitespace-pre-wrap break-all rounded bg-muted p-2 text-xs">
                      {JSON.stringify(row.detail, null, 2)}
                    </pre>
                  </details>
                ) : (
                  <span className="text-muted-foreground">—</span>
                )}
              </TableCell>
            </TableRow>
          ))}
          {rows.length === 0 ? (
            <TableRow>
              <TableCell colSpan={8} className="py-10 text-center text-muted-foreground">
                {busy ? "Loading audit events…" : "No audit events match these filters."}
              </TableCell>
            </TableRow>
          ) : null}
        </TableBody>
      </Table>

      {hasMore ? (
        <div className="row mt-4">
          <Button variant="outline" disabled={busy} onClick={() => void fetchPage(rows.length, true)}>
            Load more
          </Button>
        </div>
      ) : null}
    </section>
  );
}
