import { Fragment, useCallback, useEffect, useState } from "react";
import {
  ChevronDown,
  ChevronRight,
  Loader2,
  RefreshCw,
  X,
} from "lucide-react";
import { api, type PayloadTransform, type TransformExecution } from "../../api.ts";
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
import { StatusBadge } from "../shared/status-badge.tsx";
import { TransformationDiagnosticsPanel } from "../shared/transformation-diagnostics.tsx";

export default function TransformationHistoryDrawer(props: {
  transformation: PayloadTransform;
  onClose: () => void;
  onError: (message: string) => void;
}) {
  const [executions, setExecutions] = useState<TransformExecution[]>([]);
  const [status, setStatus] = useState("");
  const [expandedId, setExpandedId] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const load = useCallback(async () => {
    setBusy(true);
    try {
      const params = new URLSearchParams({ limit: "100" });
      if (status) params.set("status", status);
      const response = await api<{ executions: TransformExecution[] }>(
        `/transformations/${props.transformation.id}/executions?${params.toString()}`,
      );
      setExecutions(response.executions);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  }, [props.transformation.id, status, props.onError]);

  useEffect(() => {
    void load();
  }, [load]);

  return (
    <div className="fixed inset-0 z-50">
      <button
        type="button"
        aria-label="Close execution history"
        className="absolute inset-0 bg-foreground/30 backdrop-blur-sm"
        onClick={props.onClose}
      />
      <aside
        role="dialog"
        aria-modal="true"
        aria-label="Transformation execution history"
        className="absolute inset-y-0 right-0 flex w-full max-w-5xl flex-col border-l bg-background shadow-2xl"
      >
        <div className="flex items-start justify-between border-b px-5 py-4">
          <div>
            <h2 className="text-lg font-semibold">Execution history</h2>
            <p className="text-xs text-muted-foreground">{props.transformation.name}</p>
          </div>
          <Button variant="ghost" size="icon" aria-label="Close" onClick={props.onClose}>
            <X className="h-4 w-4" />
          </Button>
        </div>
        <div className="flex items-center gap-3 border-b px-5 py-3">
          <SelectField
            value={status}
            onValueChange={setStatus}
            options={[
              { value: "", label: "All statuses" },
              { value: "succeeded", label: "Succeeded" },
              { value: "failed", label: "Failed" },
              { value: "cancelled", label: "Cancelled" },
            ]}
          />
          <Button
            variant="outline"
            size="sm"
            disabled={busy}
            onClick={() => void load()}
          >
            <RefreshCw className="h-4 w-4" />
            Refresh
          </Button>
          {busy ? <Loader2 className="h-4 w-4 animate-spin" /> : null}
        </div>
        <div className="min-h-0 flex-1 overflow-auto p-5">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Status</TableHead>
                <TableHead>Connection / stream</TableHead>
                <TableHead>Rows</TableHead>
                <TableHead>HTTP</TableHead>
                <TableHead>Requests</TableHead>
                <TableHead>Retries</TableHead>
                <TableHead>429s</TableHead>
                <TableHead>Duration</TableHead>
                <TableHead>Started</TableHead>
                <TableHead />
              </TableRow>
            </TableHeader>
            <TableBody>
              {executions.map((execution) => {
                const expanded = expandedId === execution.id;
                return (
                  <Fragment key={execution.id}>
                    <TableRow>
                      <TableCell>
                        <StatusBadge status={execution.status} />
                      </TableCell>
                      <TableCell>
                        <div className="font-medium">
                          {execution.connection_name ?? "Connection"}
                        </div>
                        <div className="font-mono text-xs text-muted-foreground">
                          {execution.namespace}.{execution.stream}
                        </div>
                      </TableCell>
                      <TableCell className="tabular-nums">
                        <div>{execution.transformed_rows} transformed</div>
                        <div className="text-xs text-muted-foreground">
                          {execution.matched_rows} matched / {execution.input_rows} in
                          {execution.skipped_rows > 0 ? ` / ${execution.skipped_rows} skipped` : ""}
                        </div>
                      </TableCell>
                      <TableCell className="tabular-nums">{execution.status_code ?? "—"}</TableCell>
                      <TableCell className="tabular-nums">
                        <div>{execution.requests} requests</div>
                        <div className="text-xs text-muted-foreground">
                          {execution.attempts} attempts
                        </div>
                      </TableCell>
                      <TableCell className="tabular-nums">{execution.retries}</TableCell>
                      <TableCell className="tabular-nums">{execution.rate_limit_hits}</TableCell>
                      <TableCell className="whitespace-nowrap tabular-nums">
                        {execution.duration_ms.toLocaleString()} ms
                      </TableCell>
                      <TableCell className="whitespace-nowrap text-muted-foreground">
                        {new Date(execution.created_at).toLocaleString()}
                      </TableCell>
                      <TableCell>
                        <Button
                          variant="ghost"
                          size="icon"
                          aria-label={expanded ? "Collapse execution details" : "Expand execution details"}
                          onClick={() => setExpandedId(expanded ? null : execution.id)}
                        >
                          {expanded ? (
                            <ChevronDown className="h-4 w-4" />
                          ) : (
                            <ChevronRight className="h-4 w-4" />
                          )}
                        </Button>
                      </TableCell>
                    </TableRow>
                    {expanded ? (
                      <TableRow>
                        <TableCell colSpan={10} className="bg-muted/20">
                          <div className="space-y-2 text-xs">
                            <div className="flex flex-wrap gap-x-5 gap-y-1">
                              <span>
                                <span className="text-muted-foreground">Job:</span>{" "}
                                <span className="font-mono">{execution.job_id ?? "—"}</span>
                              </span>
                              <span>
                                <span className="text-muted-foreground">Attempt:</span>{" "}
                                {execution.job_attempt}
                              </span>
                              <span>
                                <span className="text-muted-foreground">Mode:</span>{" "}
                                {execution.mode}
                              </span>
                              <span>
                                <span className="text-muted-foreground">Transformation:</span>{" "}
                                {execution.transform_name}
                              </span>
                            </div>
                            {execution.error_message ? (
                              <div>
                                <div className="mb-1 font-medium text-destructive">Error</div>
                                <pre className="max-h-48 overflow-auto whitespace-pre-wrap break-all rounded bg-background p-2 font-mono">
                                  {execution.error_message}
                                </pre>
                              </div>
                            ) : null}
                            {execution.diagnostics ? (
                              <TransformationDiagnosticsPanel diagnostics={execution.diagnostics} />
                            ) : null}
                            {!execution.error_message && !execution.diagnostics ? (
                              <div className="text-muted-foreground">
                                Completed without error diagnostics.
                              </div>
                            ) : null}
                          </div>
                        </TableCell>
                      </TableRow>
                    ) : null}
                  </Fragment>
                );
              })}
              {executions.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={10} className="py-10 text-center text-muted-foreground">
                    {busy ? "Loading execution history…" : "No execution history yet."}
                  </TableCell>
                </TableRow>
              ) : null}
            </TableBody>
          </Table>
        </div>
      </aside>
    </div>
  );
}
