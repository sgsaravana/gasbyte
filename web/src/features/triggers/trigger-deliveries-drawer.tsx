import { useCallback, useEffect, useState } from "react";
import { Loader2, RefreshCw, X } from "lucide-react";
import { api, type TriggerDelivery, type TriggerSummary } from "../../api.ts";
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

export default function TriggerDeliveriesDrawer(props: {
  trigger: TriggerSummary;
  canEdit: boolean;
  onClose: () => void;
  onError: (message: string) => void;
}) {
  const [deliveries, setDeliveries] = useState<TriggerDelivery[]>([]);
  const [status, setStatus] = useState("");
  const [busy, setBusy] = useState(false);

  const load = useCallback(async () => {
    setBusy(true);
    try {
      const params = new URLSearchParams({ limit: "100" });
      if (status) params.set("status", status);
      const response = await api<{ deliveries: TriggerDelivery[] }>(
        `/triggers/${props.trigger.id}/deliveries?${params.toString()}`,
      );
      setDeliveries(response.deliveries);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  }, [props.trigger.id, status, props.onError]);

  useEffect(() => {
    void load();
  }, [load]);

  const replay = async (delivery: TriggerDelivery) => {
    try {
      await api(`/triggers/${props.trigger.id}/deliveries/${delivery.id}/replay`, { method: "POST" });
      await load();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    }
  };

  return (
    <div className="fixed inset-0 z-50">
      <button
        type="button"
        aria-label="Close deliveries"
        className="absolute inset-0 bg-foreground/30 backdrop-blur-sm"
        onClick={props.onClose}
      />
      <aside
        role="dialog"
        aria-modal="true"
        aria-label="Trigger deliveries"
        className="absolute inset-y-0 right-0 flex w-full max-w-3xl flex-col border-l bg-background shadow-2xl"
      >
        <div className="flex items-start justify-between border-b px-5 py-4">
          <div>
            <h2 className="text-lg font-semibold">Deliveries</h2>
            <p className="text-xs text-muted-foreground">{props.trigger.name}</p>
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
              { value: "pending", label: "Pending" },
              { value: "delivering", label: "Delivering" },
              { value: "delivered", label: "Delivered" },
              { value: "failed", label: "Retrying" },
              { value: "dead", label: "Dead" },
            ]}
          />
          {busy ? <Loader2 className="h-4 w-4 animate-spin" /> : null}
        </div>
        <div className="min-h-0 flex-1 overflow-auto p-5">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Status</TableHead>
                <TableHead>Attempts</TableHead>
                <TableHead>Code</TableHead>
                <TableHead>Error</TableHead>
                <TableHead>Created</TableHead>
                <TableHead />
              </TableRow>
            </TableHeader>
            <TableBody>
              {deliveries.map((delivery) => (
                <TableRow key={delivery.id}>
                  <TableCell><StatusBadge status={delivery.status} /></TableCell>
                  <TableCell className="tabular-nums">{delivery.attempts}</TableCell>
                  <TableCell className="tabular-nums">{delivery.last_status_code ?? "—"}</TableCell>
                  <TableCell className="max-w-[240px] truncate text-xs text-muted-foreground" title={delivery.last_error ?? ""}>
                    {delivery.last_error ?? "—"}
                  </TableCell>
                  <TableCell className="text-muted-foreground">
                    {new Date(delivery.created_at).toLocaleString()}
                  </TableCell>
                  <TableCell>
                    {props.canEdit && (delivery.status === "failed" || delivery.status === "dead") ? (
                      <Button size="sm" variant="outline" onClick={() => void replay(delivery)}>
                        <RefreshCw className="h-4 w-4" />
                        Replay
                      </Button>
                    ) : null}
                  </TableCell>
                </TableRow>
              ))}
              {deliveries.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={6} className="py-10 text-center text-muted-foreground">
                    No deliveries yet.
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
