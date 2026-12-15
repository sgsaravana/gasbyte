import { useCallback, useEffect, useState } from "react";
import { Pencil, Play, Plus, ScrollText, Trash2 } from "lucide-react";
import {
  api,
  type EventTypeInfo,
  type SecretInfo,
  type TriggerSummary,
  type TriggerTestResult,
} from "../../api.ts";
import { SelectField } from "../../components/select-field.tsx";
import { Button } from "../../components/ui/button.tsx";
import { Switch } from "../../components/ui/switch.tsx";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../../components/ui/table.tsx";
import { Badge as UiBadge } from "../../components/ui/badge.tsx";
import { triggerDestination } from "./helpers.ts";
import TriggerDeliveriesDrawer from "./trigger-deliveries-drawer.tsx";
import { TriggerEditor } from "./trigger-editor.tsx";

export default function TriggersView(props: {
  secrets: SecretInfo[];
  canEdit: boolean;
  onError: (message: string) => void;
}) {
  const [triggers, setTriggers] = useState<TriggerSummary[]>([]);
  const [events, setEvents] = useState<EventTypeInfo[]>([]);
  const [editor, setEditor] = useState<{ trigger: TriggerSummary | null } | null>(null);
  const [deliveriesFor, setDeliveriesFor] = useState<TriggerSummary | null>(null);
  const [testResults, setTestResults] = useState<Record<string, TriggerTestResult>>({});
  const [busyId, setBusyId] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  const load = useCallback(async () => {
    try {
      const [triggerResponse, eventResponse] = await Promise.all([
        api<{ triggers: TriggerSummary[] }>("/triggers"),
        api<{ events: EventTypeInfo[] }>("/event-types"),
      ]);
      setTriggers(triggerResponse.triggers);
      setEvents(eventResponse.events);
      setLoading(false);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
      setLoading(false);
    }
  }, [props.onError]);

  useEffect(() => {
    void load();
  }, [load]);

  const toggle = async (trigger: TriggerSummary, enabled: boolean) => {
    setBusyId(trigger.id);
    try {
      await api(`/triggers/${trigger.id}`, {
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

  const test = async (trigger: TriggerSummary) => {
    setBusyId(trigger.id);
    try {
      const result = await api<TriggerTestResult>(`/triggers/${trigger.id}/test`, { method: "POST" });
      setTestResults((current) => ({ ...current, [trigger.id]: result }));
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusyId(null);
    }
  };

  const remove = async (trigger: TriggerSummary) => {
    if (!window.confirm(`Delete trigger "${trigger.name}" and its bindings?`)) return;
    setBusyId(trigger.id);
    try {
      await api(`/triggers/${trigger.id}`, { method: "DELETE" });
      await load();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusyId(null);
    }
  };

  return (
    <section>
      <div className="section-head">
        <div>
          <h2>Event triggers</h2>
          <p className="mt-1 text-sm text-muted-foreground">
            Reusable webhook sinks. Attach them to connections and choose which lifecycle events they receive.
          </p>
        </div>
        <Button disabled={!props.canEdit} onClick={() => setEditor({ trigger: null })}>
          <Plus className="h-4 w-4" />
          New trigger
        </Button>
      </div>

      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Name</TableHead>
            <TableHead>Kind</TableHead>
            <TableHead>Destination</TableHead>
            <TableHead>Used by</TableHead>
            <TableHead>Queue</TableHead>
            <TableHead>Last delivery</TableHead>
            <TableHead>Enabled</TableHead>
            <TableHead />
          </TableRow>
        </TableHeader>
        <TableBody>
          {triggers.map((trigger) => {
            const testResult = testResults[trigger.id];
            return (
              <TableRow key={trigger.id}>
                <TableCell>
                  <div className="font-medium">{trigger.name}</div>
                  {trigger.description ? (
                    <div className="max-w-[260px] truncate text-xs text-muted-foreground">{trigger.description}</div>
                  ) : null}
                  {testResult ? (
                    <div className={testResult.ok ? "text-xs text-success" : "text-xs text-destructive"}>
                      test {testResult.ok ? "ok" : "failed"}
                      {testResult.status_code === null ? "" : ` · HTTP ${testResult.status_code}`}
                      {` · ${testResult.duration_ms}ms`}
                    </div>
                  ) : null}
                </TableCell>
                <TableCell><UiBadge variant="secondary">{trigger.kind}</UiBadge></TableCell>
                <TableCell className="max-w-[220px] truncate font-mono text-xs" title={trigger.url}>
                  {triggerDestination(trigger)}
                </TableCell>
                <TableCell className="tabular-nums">{trigger.used_by}</TableCell>
                <TableCell className="tabular-nums text-muted-foreground">
                  {trigger.pending_deliveries} pending / {trigger.dead_deliveries} dead
                </TableCell>
                <TableCell className="text-muted-foreground">
                  {trigger.last_delivery_at ? new Date(trigger.last_delivery_at).toLocaleString() : "Never"}
                </TableCell>
                <TableCell>
                  <Switch
                    checked={trigger.enabled}
                    disabled={!props.canEdit || busyId === trigger.id}
                    onCheckedChange={(checked) => void toggle(trigger, checked === true)}
                  />
                </TableCell>
                <TableCell>
                  <div className="flex flex-nowrap gap-1">
                    <Button
                      size="icon"
                      variant="ghost"
                      title="Test"
                      aria-label={`Test ${trigger.name}`}
                      disabled={!props.canEdit || busyId === trigger.id}
                      onClick={() => void test(trigger)}
                    >
                      <Play className="h-4 w-4" />
                    </Button>
                    <Button
                      size="icon"
                      variant="ghost"
                      title="Deliveries"
                      aria-label={`Deliveries for ${trigger.name}`}
                      onClick={() => setDeliveriesFor(trigger)}
                    >
                      <ScrollText className="h-4 w-4" />
                    </Button>
                    <Button
                      size="icon"
                      variant="ghost"
                      title="Edit"
                      aria-label={`Edit ${trigger.name}`}
                      disabled={!props.canEdit}
                      onClick={() => setEditor({ trigger })}
                    >
                      <Pencil className="h-4 w-4" />
                    </Button>
                    <Button
                      size="icon"
                      variant="ghost"
                      title="Delete"
                      aria-label={`Delete ${trigger.name}`}
                      disabled={!props.canEdit || busyId === trigger.id}
                      onClick={() => void remove(trigger)}
                    >
                      <Trash2 className="h-4 w-4" />
                    </Button>
                  </div>
                </TableCell>
              </TableRow>
            );
          })}
          {!loading && triggers.length === 0 ? (
            <TableRow>
              <TableCell colSpan={8} className="py-10 text-center text-muted-foreground">
                No triggers yet. Create one to receive sync events.
              </TableCell>
            </TableRow>
          ) : null}
        </TableBody>
      </Table>

      {editor ? (
        <TriggerEditor
          key={editor.trigger?.id ?? "new"}
          trigger={editor.trigger}
          secrets={props.secrets}
          onClose={() => setEditor(null)}
          onSaved={load}
          onError={props.onError}
        />
      ) : null}

      {deliveriesFor ? (
        <TriggerDeliveriesDrawer
          trigger={deliveriesFor}
          canEdit={props.canEdit}
          onClose={() => setDeliveriesFor(null)}
          onError={props.onError}
        />
      ) : null}
    </section>
  );
}
