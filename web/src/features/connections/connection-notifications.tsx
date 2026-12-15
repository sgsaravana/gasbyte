import { useCallback, useEffect, useState } from "react";
import { Bell, ChevronDown, Eye, Pencil, Plus, Trash2, Webhook } from "lucide-react";
import {
  api,
  type EventTypeInfo,
  type InboundTrigger,
  type SecretInfo,
  type TriggerBinding,
  type TriggerSummary,
} from "../../api.ts";
import { SelectField } from "../../components/select-field.tsx";
import { Button } from "../../components/ui/button.tsx";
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
import { Badge as UiBadge } from "../../components/ui/badge.tsx";
import { parseObjectField } from "../shared/json-fields.ts";
import {
  BindingDetails,
  BindingPayloadFields,
  EventTypeCheckboxes,
  emptyPayloadDraft,
  hasCustomPayload,
  payloadDraftFromBinding,
  payloadFromDraft,
  type BindingPayloadDraft,
} from "../triggers/binding.tsx";
import { TriggerEditor } from "../triggers/trigger-editor.tsx";

export default function ConnectionNotifications(props: {
  connectionId: string;
  canEdit: boolean;
  onOpenTriggers: () => void;
  secrets: SecretInfo[];
  onError: (message: string) => void;
}) {
  const [bindings, setBindings] = useState<TriggerBinding[]>([]);
  const [triggers, setTriggers] = useState<TriggerSummary[]>([]);
  const [events, setEvents] = useState<EventTypeInfo[]>([]);
  const [inbound, setInbound] = useState<InboundTrigger[]>([]);
  const [inboundName, setInboundName] = useState("");
  const [inboundRate, setInboundRate] = useState("60");
  const [inboundToken, setInboundToken] = useState<{ name: string; token: string } | null>(null);
  const [selectedTrigger, setSelectedTrigger] = useState("");
  const [selectedEvents, setSelectedEvents] = useState<string[]>(["sync.failed"]);
  const [filterText, setFilterText] = useState("");
  const [busy, setBusy] = useState(false);
  const [editorOpen, setEditorOpen] = useState(false);
  const [openPanel, setOpenPanel] = useState<"notifications" | "inbound" | null>(null);
  const [addPayloadDraft, setAddPayloadDraft] = useState<BindingPayloadDraft>(emptyPayloadDraft);
  const [editingPayload, setEditingPayload] = useState<string | null>(null);
  const [editPayloadDraft, setEditPayloadDraft] = useState<BindingPayloadDraft>(emptyPayloadDraft);
  const [viewingDetails, setViewingDetails] = useState<string | null>(null);

  const load = useCallback(async () => {
    try {
      const [bindingResponse, eventResponse, inboundResponse] = await Promise.all([
        api<{ bindings: TriggerBinding[]; triggers: TriggerSummary[] }>(
          `/connections/${props.connectionId}/triggers`,
        ),
        api<{ events: EventTypeInfo[] }>("/event-types"),
        api<{ inbound: InboundTrigger[] }>(`/connections/${props.connectionId}/inbound-triggers`),
      ]);
      setBindings(bindingResponse.bindings);
      setTriggers(bindingResponse.triggers);
      setEvents(eventResponse.events);
      setInbound(inboundResponse.inbound);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    }
  }, [props.connectionId, props.onError]);

  useEffect(() => {
    void load();
  }, [load]);

  const save = async (next: TriggerBinding[]) => {
    setBusy(true);
    try {
      const response = await api<{ bindings: TriggerBinding[] }>(
        `/connections/${props.connectionId}/triggers`,
        { method: "PUT", body: JSON.stringify({ bindings: next }) },
      );
      setBindings(response.bindings);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  const addBinding = async () => {
    if (!selectedTrigger || selectedEvents.length === 0) return;
    let filters: Record<string, unknown> | undefined;
    let payload: TriggerBinding["payload"];
    try {
      filters = parseObjectField(filterText, "filters");
      payload = payloadFromDraft(addPayloadDraft, selectedEvents);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
      return;
    }
    const existing = bindings.find((binding) => binding.trigger_id === selectedTrigger);
    const next = existing
      ? bindings.map((binding) =>
          binding.trigger_id === selectedTrigger
            ? {
                ...binding,
                events: [...new Set([...binding.events, ...selectedEvents])],
                ...(filters ? { filters } : {}),
                ...(payload ? { payload } : {}),
              }
            : binding,
        )
      : [
          ...bindings,
          {
            trigger_id: selectedTrigger,
            events: selectedEvents,
            enabled: true,
            ...(filters ? { filters } : {}),
            ...(payload ? { payload } : {}),
          },
        ];
    await save(next);
    setSelectedTrigger("");
    setSelectedEvents(["sync.failed"]);
    setFilterText("");
    setAddPayloadDraft(emptyPayloadDraft());
  };

  const startEditPayload = (binding: TriggerBinding) => {
    setViewingDetails(null);
    setEditingPayload(binding.trigger_id);
    setEditPayloadDraft(payloadDraftFromBinding(binding));
  };

  const toggleDetails = (triggerId: string) => {
    setEditingPayload(null);
    setViewingDetails((current) => (current === triggerId ? null : triggerId));
  };

  const saveBindingPayload = async (binding: TriggerBinding) => {
    let payload: TriggerBinding["payload"];
    try {
      payload = payloadFromDraft(editPayloadDraft, binding.events);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
      return;
    }
    await save(
      bindings.map((item) => (item.trigger_id === binding.trigger_id ? { ...item, payload } : item)),
    );
    setEditingPayload(null);
  };

  const removeBinding = async (triggerId: string) => {
    const name = triggers.find((trigger) => trigger.id === triggerId)?.name ?? triggerId;
    if (!window.confirm(`Remove the notification for "${name}" from this connection?`)) return;
    await save(bindings.filter((binding) => binding.trigger_id !== triggerId));
  };

  const toggleBinding = async (triggerId: string, enabled: boolean) => {
    await save(bindings.map((binding) => (binding.trigger_id === triggerId ? { ...binding, enabled } : binding)));
  };

  const createInbound = async () => {
    if (!inboundName.trim()) return;
    setBusy(true);
    try {
      const response = await api<{ inbound: InboundTrigger; token: string }>(
        `/connections/${props.connectionId}/inbound-triggers`,
        {
          method: "POST",
          body: JSON.stringify({
            name: inboundName.trim(),
            rate_limit_per_minute: Number(inboundRate),
          }),
        },
      );
      setInboundToken({ name: response.inbound.name, token: response.token });
      setInboundName("");
      await load();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  const toggleInbound = async (item: InboundTrigger, enabled: boolean) => {
    setBusy(true);
    try {
      await api(`/inbound-triggers/${item.id}`, {
        method: "PATCH",
        body: JSON.stringify({ enabled }),
      });
      await load();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  const removeInbound = async (item: InboundTrigger) => {
    if (!window.confirm(`Delete inbound webhook "${item.name}"?`)) return;
    setBusy(true);
    try {
      await api(`/inbound-triggers/${item.id}`, { method: "DELETE" });
      await load();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  const triggerName = (id: string): string => triggers.find((trigger) => trigger.id === id)?.name ?? id;
  const eventLabel = (type: string): string => events.find((event) => event.type === type)?.type ?? type;

  return (
    <div className="border-t pt-5">
      <div className="section-head">
        <div>
          <h3>Advanced options</h3>
          <p className="mt-1 text-sm text-muted-foreground">
            Event notifications and inbound webhooks are optional. Open one to configure it.
          </p>
        </div>
      </div>

      <div className="row flex-wrap">
        <Button
          type="button"
          size="sm"
          variant={openPanel === "notifications" ? "secondary" : "outline"}
          aria-expanded={openPanel === "notifications"}
          onClick={() => setOpenPanel(openPanel === "notifications" ? null : "notifications")}
        >
          <Bell className="h-4 w-4" />
          Event notifications
          {bindings.length > 0 ? (
            <span className="rounded-full border px-2 py-0.5 text-xs font-semibold tabular-nums">
              {bindings.length}
            </span>
          ) : null}
          <ChevronDown
            className={`h-4 w-4 transition-transform ${openPanel === "notifications" ? "rotate-180" : ""}`}
          />
        </Button>
        <Button
          type="button"
          size="sm"
          variant={openPanel === "inbound" ? "secondary" : "outline"}
          aria-expanded={openPanel === "inbound"}
          onClick={() => setOpenPanel(openPanel === "inbound" ? null : "inbound")}
        >
          <Webhook className="h-4 w-4" />
          Inbound webhooks
          {inbound.length > 0 ? (
            <span className="rounded-full border px-2 py-0.5 text-xs font-semibold tabular-nums">
              {inbound.length}
            </span>
          ) : null}
          <ChevronDown className={`h-4 w-4 transition-transform ${openPanel === "inbound" ? "rotate-180" : ""}`} />
        </Button>
      </div>

      {openPanel === "notifications" ? (
        <div className="mt-4 rounded-xl border bg-background p-5">
          <div className="section-head">
            <div>
              <h4 className="text-base font-semibold">Event notifications</h4>
              <p className="mt-1 text-sm text-muted-foreground">
                Choose which triggers receive this connection's lifecycle events.
              </p>
            </div>
            <div className="section-actions">
              <Button variant="outline" size="sm" disabled={!props.canEdit} onClick={() => setEditorOpen(true)}>
                <Plus className="h-4 w-4" />
                New trigger
              </Button>
              <Button variant="outline" size="sm" onClick={props.onOpenTriggers}>
                <Webhook className="h-4 w-4" />
                Manage triggers
              </Button>
            </div>
          </div>

          <div className="grid gap-3">
            {bindings.map((binding) => (
              <div
                key={binding.trigger_id}
                className="flex flex-wrap items-start justify-between gap-3 rounded-xl border bg-card p-4"
              >
                <div className="min-w-0 flex-1">
                  <div className="font-medium">{triggerName(binding.trigger_id)}</div>
                  <div className="mt-2 flex flex-wrap gap-1">
                    {binding.events.map((event) => (
                      <UiBadge key={event} variant="secondary" className="font-mono text-[10px]">
                        {eventLabel(event)}
                      </UiBadge>
                    ))}
                  </div>
                  {binding.filters && Object.keys(binding.filters).length > 0 ? (
                    <div
                      className="mt-2 max-w-[420px] truncate font-mono text-[10px] text-muted-foreground"
                      title={JSON.stringify(binding.filters)}
                    >
                      filters: {JSON.stringify(binding.filters)}
                    </div>
                  ) : null}
                  {hasCustomPayload(binding) ? (
                    <div className="mt-2 text-[11px] text-muted-foreground">
                      Custom payload messages configured
                    </div>
                  ) : null}
                </div>
                <div className="flex flex-wrap items-center justify-end gap-1">
                  <Button
                    size="sm"
                    variant="outline"
                    aria-expanded={viewingDetails === binding.trigger_id}
                    onClick={() => toggleDetails(binding.trigger_id)}
                  >
                    <Eye className="h-4 w-4" />
                    View
                  </Button>
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={!props.canEdit}
                    aria-expanded={editingPayload === binding.trigger_id}
                    onClick={() => startEditPayload(binding)}
                  >
                    <Pencil className="h-4 w-4" />
                    Messages
                  </Button>
                  <Switch
                    checked={binding.enabled}
                    disabled={!props.canEdit || busy}
                    onCheckedChange={(checked) => void toggleBinding(binding.trigger_id, checked === true)}
                  />
                  <Button
                    size="icon"
                    variant="ghost"
                    title="Remove notification"
                    aria-label={`Remove notification for ${triggerName(binding.trigger_id)}`}
                    disabled={!props.canEdit || busy}
                    onClick={() => void removeBinding(binding.trigger_id)}
                  >
                    <Trash2 className="h-4 w-4" />
                  </Button>
                </div>
                {editingPayload === binding.trigger_id ? (
                  <div className="w-full border-t pt-3">
                    <BindingPayloadFields
                      events={binding.events}
                      draft={editPayloadDraft}
                      onChange={setEditPayloadDraft}
                    />
                    <div className="row mt-3">
                      <Button size="sm" disabled={busy} onClick={() => void saveBindingPayload(binding)}>
                        Save messages
                      </Button>
                      <Button size="sm" variant="ghost" onClick={() => setEditingPayload(null)}>
                        Cancel
                      </Button>
                    </div>
                  </div>
                ) : null}
                {viewingDetails === binding.trigger_id ? (
                  <div className="w-full border-t pt-3">
                    <BindingDetails
                      binding={binding}
                      trigger={triggers.find((trigger) => trigger.id === binding.trigger_id)}
                    />
                  </div>
                ) : null}
              </div>
            ))}
            {bindings.length === 0 ? (
              <div className="rounded-xl border border-dashed bg-card px-4 py-8 text-center text-sm text-muted-foreground">
                {triggers.length === 0
                  ? "No triggers yet. Create one to add notifications."
                  : "No notifications attached to this connection."}
              </div>
            ) : null}
          </div>

          {props.canEdit ? (
            triggers.length === 0 ? (
              <div className="row mt-3">
                <Button variant="outline" onClick={() => setEditorOpen(true)}>
                  <Plus className="h-4 w-4" />
                  Create trigger
                </Button>
              </div>
            ) : (
              <div className="mt-3 rounded-xl border bg-background p-4">
                <div className="mb-3 grid gap-3 sm:grid-cols-2">
                  <label className="config-field">
                    <span className="field-label">Trigger</span>
                    <SelectField
                      value={selectedTrigger}
                      onValueChange={setSelectedTrigger}
                      options={[
                        { value: "", label: "Select a trigger" },
                        ...triggers.map((trigger) => ({ value: trigger.id, label: trigger.name })),
                      ]}
                    />
                  </label>
                  <label className="config-field">
                    <span className="field-label">Event types</span>
                    <span className="field-hint">Start, success, and failure are the common choices.</span>
                  </label>
                </div>
                <EventTypeCheckboxes events={events} value={selectedEvents} onChange={setSelectedEvents} />
                <label className="config-field mt-3">
                  <span className="field-label">Filters (JSON, optional)</span>
                  <Textarea
                    value={filterText}
                    onChange={(event) => setFilterText(event.target.value)}
                    rows={3}
                    className="font-mono text-xs"
                    placeholder={'{"streams":["src.orders"],"error_classes":["source"]}'}
                  />
                  <span className="field-hint">
                    Match by stream, error class, or payload path; empty matches every event.
                  </span>
                </label>
                <details className="mt-3 rounded-lg border bg-background p-3">
                  <summary className="cursor-pointer select-none text-sm font-medium">
                    Payload messages (optional)
                  </summary>
                  <div className="mt-3">
                    <BindingPayloadFields
                      events={selectedEvents}
                      draft={addPayloadDraft}
                      onChange={setAddPayloadDraft}
                    />
                  </div>
                </details>
                <div className="row mt-3">
                  <Button disabled={busy || !selectedTrigger || selectedEvents.length === 0} onClick={() => void addBinding()}>
                    <Plus className="h-4 w-4" />
                    Add notification
                  </Button>
                </div>
              </div>
            )
          ) : null}
        </div>
      ) : null}

      {openPanel === "inbound" ? (
        <div className="mt-4 rounded-xl border bg-background p-5">
          <div className="section-head">
            <div>
              <h4 className="text-base font-semibold">Inbound webhooks</h4>
              <p className="mt-1 text-sm text-muted-foreground">
                Start this connection's sync from an authenticated POST request.
              </p>
            </div>
          </div>

          {inboundToken ? (
            <div className="mb-4 rounded-xl border border-warning/40 bg-warning/10 p-3">
              <div className="text-sm font-medium">Token for “{inboundToken.name}” (shown once)</div>
              <code className="mt-1 block break-all text-xs">{inboundToken.token}</code>
              <div className="mt-2 text-xs text-muted-foreground">
                POST /api/inbound/{inboundToken.name} with Authorization: Bearer &lt;token&gt;.
              </div>
              <div className="row mt-2">
                <Button
                  size="sm"
                  variant="outline"
                  onClick={() => void navigator.clipboard?.writeText(inboundToken.token)}
                >
                  Copy token
                </Button>
                <Button size="sm" variant="ghost" onClick={() => setInboundToken(null)}>
                  Dismiss
                </Button>
              </div>
            </div>
          ) : null}

          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Rate limit</TableHead>
                <TableHead>Last used</TableHead>
                <TableHead>Enabled</TableHead>
                <TableHead />
              </TableRow>
            </TableHeader>
            <TableBody>
              {inbound.map((item) => (
                <TableRow key={item.id}>
                  <TableCell>
                    <div className="font-medium">{item.name}</div>
                    <div className="font-mono text-[10px] text-muted-foreground">/api/inbound/{item.name}</div>
                  </TableCell>
                  <TableCell className="tabular-nums">{item.rate_limit_per_minute}/min</TableCell>
                  <TableCell className="text-muted-foreground">
                    {item.last_used_at ? new Date(item.last_used_at).toLocaleString() : "Never"}
                  </TableCell>
                  <TableCell>
                    <Switch
                      checked={item.enabled}
                      disabled={!props.canEdit || busy}
                      onCheckedChange={(checked) => void toggleInbound(item, checked === true)}
                    />
                  </TableCell>
                  <TableCell>
                    <Button
                      size="icon"
                      variant="ghost"
                      title="Delete"
                      aria-label={`Delete inbound webhook ${item.name}`}
                      disabled={!props.canEdit || busy}
                      onClick={() => void removeInbound(item)}
                    >
                      <Trash2 className="h-4 w-4" />
                    </Button>
                  </TableCell>
                </TableRow>
              ))}
              {inbound.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={5} className="py-8 text-center text-muted-foreground">
                    No inbound webhooks yet.
                  </TableCell>
                </TableRow>
              ) : null}
            </TableBody>
          </Table>

          {props.canEdit ? (
            <div className="mt-3 rounded-xl border bg-background p-4">
              <div className="grid gap-3 sm:grid-cols-3">
                <label className="config-field sm:col-span-2">
                  <span className="field-label">Name</span>
                  <Input
                    value={inboundName}
                    onChange={(event) => setInboundName(event.target.value)}
                    placeholder="nightly-orders"
                  />
                </label>
                <label className="config-field">
                  <span className="field-label">Rate limit / minute</span>
                  <Input
                    type="number"
                    min={1}
                    max={10000}
                    value={inboundRate}
                    onChange={(event) => setInboundRate(event.target.value)}
                  />
                </label>
              </div>
              <div className="row mt-3">
                <Button disabled={busy || !inboundName.trim()} onClick={() => void createInbound()}>
                  <Plus className="h-4 w-4" />
                  Create inbound webhook
                </Button>
              </div>
            </div>
          ) : null}
        </div>
      ) : null}

      {editorOpen ? (
        <TriggerEditor
          key="connection-new-trigger"
          trigger={null}
          secrets={props.secrets}
          onClose={() => setEditorOpen(false)}
          onSaved={load}
          onError={props.onError}
        />
      ) : null}
    </div>
  );
}
