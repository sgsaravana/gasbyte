import type { EventTypeInfo, TriggerBinding, TriggerSummary } from "../../api.ts";
import { Badge as UiBadge } from "../../components/ui/badge.tsx";
import { Checkbox } from "../../components/ui/checkbox.tsx";
import { Input } from "../../components/ui/input.tsx";
import { Textarea } from "../../components/ui/textarea.tsx";
import { asConfigRecord, parseObjectField } from "../shared/json-fields.ts";

export function EventTypeCheckboxes(props: {
  events: EventTypeInfo[];
  value: string[];
  onChange: (value: string[]) => void;
  disabled?: boolean;
}) {
  return (
    <div className="grid max-h-56 gap-2 overflow-auto rounded-lg border bg-background p-3 sm:grid-cols-2">
      {props.events.map((event) => (
        <label className="checkbox" key={event.type} title={event.description}>
          <Checkbox
            checked={props.value.includes(event.type)}
            disabled={props.disabled}
            onCheckedChange={(checked) => {
              const next = checked === true
                ? [...new Set([...props.value, event.type])]
                : props.value.filter((value) => value !== event.type);
              props.onChange(next);
            }}
          />
          <span className="font-mono text-xs">{event.type}</span>
        </label>
      ))}
    </div>
  );
}

export interface BindingPayloadDraft {
  messageKey: string;
  messages: Record<string, string>;
  varsText: string;
  advancedTemplates: Record<string, unknown>;
  advancedTemplate?: unknown;
}

export function emptyPayloadDraft(): BindingPayloadDraft {
  return {
    messageKey: "",
    messages: {},
    varsText: "",
    advancedTemplates: {},
    advancedTemplate: undefined,
  };
}

export function payloadDraftFromBinding(binding: TriggerBinding): BindingPayloadDraft {
  const payload = asConfigRecord(binding.payload);
  const templates = asConfigRecord(payload.templates);
  const messages: Record<string, string> = {};
  const advancedTemplates: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(templates)) {
    if (typeof value === "string") messages[key] = value;
    else advancedTemplates[key] = value;
  }
  const vars = asConfigRecord(payload.vars);
  return {
    messageKey: typeof payload.message_key === "string" ? payload.message_key : "",
    messages,
    varsText: Object.keys(vars).length > 0 ? JSON.stringify(vars, null, 2) : "",
    advancedTemplates,
    advancedTemplate: payload.template,
  };
}

export function payloadFromDraft(
  draft: BindingPayloadDraft,
  events: string[],
): TriggerBinding["payload"] | undefined {
  const templates: Record<string, unknown> = { ...draft.advancedTemplates };
  for (const key of [...events, "default"]) {
    const message = draft.messages[key]?.trim();
    if (message) templates[key] = message;
  }
  const vars = parseObjectField(draft.varsText, "payload variables");
  const payload: NonNullable<TriggerBinding["payload"]> = {};
  const messageKey = draft.messageKey.trim();
  if (messageKey) payload.message_key = messageKey;
  if (Object.keys(templates).length > 0) payload.templates = templates;
  if (draft.advancedTemplate !== undefined) payload.template = draft.advancedTemplate;
  if (vars && Object.keys(vars).length > 0) payload.vars = vars;
  if (
    payload.message_key === undefined &&
    payload.templates === undefined &&
    payload.template === undefined &&
    payload.vars === undefined
  ) {
    return undefined;
  }
  return payload;
}

export function hasCustomPayload(binding: TriggerBinding): boolean {
  const payload = asConfigRecord(binding.payload);
  return (
    payload.message_key !== undefined ||
    Object.keys(asConfigRecord(payload.templates)).length > 0 ||
    payload.template !== undefined ||
    Object.keys(asConfigRecord(payload.vars)).length > 0
  );
}

export function BindingPayloadFields(props: {
  events: string[];
  draft: BindingPayloadDraft;
  onChange: (draft: BindingPayloadDraft) => void;
}) {
  const setMessage = (key: string, value: string) => {
    props.onChange({ ...props.draft, messages: { ...props.draft.messages, [key]: value } });
  };
  const messageKey = props.draft.messageKey.trim() || "text";
  return (
    <div className="grid gap-3">
      <p className="text-xs text-muted-foreground">
        Each message is sent as <code>{`{"${messageKey}": "..."}`}</code>. Leave empty to use the
        trigger's default payload.
      </p>
      <label className="config-field">
        <span className="field-label">Message attribute</span>
        <Input
          value={props.draft.messageKey}
          onChange={(input) => props.onChange({ ...props.draft, messageKey: input.target.value })}
          placeholder="text"
        />
        <span className="field-hint">
          Top-level JSON key used for each message, for example <code>text</code> or{" "}
          <code>message</code>. Defaults to <code>text</code>.
        </span>
      </label>
      {props.events.map((event) => (
        <label className="config-field" key={event}>
          <span className="field-label font-mono text-xs">{event}</span>
          <Textarea
            rows={2}
            value={props.draft.messages[event] ?? ""}
            onChange={(input) => setMessage(event, input.target.value)}
            placeholder="{{connection.name}} {{event.type}} (job {{job.id}})"
          />
        </label>
      ))}
      <label className="config-field">
        <span className="field-label">Fallback message</span>
        <Textarea
          rows={2}
          value={props.draft.messages.default ?? ""}
          onChange={(input) => setMessage("default", input.target.value)}
          placeholder="{{connection.name}} {{event.type}}"
        />
        <span className="field-hint">
          Used when an event has no message of its own.
        </span>
      </label>
      <label className="config-field">
        <span className="field-label">Variables (JSON, optional)</span>
        <Textarea
          rows={3}
          className="font-mono text-xs"
          value={props.draft.varsText}
          onChange={(input) => props.onChange({ ...props.draft, varsText: input.target.value })}
          placeholder={'{"env":"prod","team":"data-ops"}'}
        />
        <span className="field-hint">
          Available: <code>{"{{connection.name}}"}</code>, <code>{"{{connection.id}}"}</code>,{" "}
          <code>{"{{event.type}}"}</code>, <code>{"{{job.id}}"}</code>,{" "}
          <code>{"{{job.duration_ms}}"}</code>, <code>{"{{job.duration}}"}</code>,{" "}
          <code>{"{{sync.records}}"}</code>, <code>{"{{error.message}}"}</code>, <code>{"{{vars.env}}"}</code>.
        </span>
      </label>
    </div>
  );
}

export function BindingDetails(props: {
  binding: TriggerBinding;
  trigger: TriggerSummary | undefined;
}) {
  const payload = asConfigRecord(props.binding.payload);
  const templates = asConfigRecord(payload.templates);
  const vars = asConfigRecord(payload.vars);
  const messageKey =
    typeof payload.message_key === "string" && payload.message_key.trim()
      ? payload.message_key.trim()
      : "text";
  const customMessages = Object.keys(templates).length > 0 || payload.template !== undefined;
  const extraKeys = Object.keys(templates).filter(
    (key) => key !== "default" && !props.binding.events.includes(key),
  );
  const triggerPayload = asConfigRecord(props.trigger?.config.payload);
  const triggerMode = typeof triggerPayload.mode === "string" ? triggerPayload.mode : "event";

  const renderValue = (value: unknown) =>
    typeof value === "string" ? (
      <div className="mt-1 whitespace-pre-wrap break-words text-sm">{value}</div>
    ) : (
      <pre className="mt-1 overflow-auto rounded-lg border bg-muted/40 p-3 font-mono text-xs">
        {JSON.stringify(value, null, 2)}
      </pre>
    );

  return (
    <div className="grid gap-4 text-sm">
      <div className="grid gap-3 sm:grid-cols-2">
        <div>
          <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">Trigger</div>
          <div className="mt-1 font-medium">{props.trigger?.name ?? props.binding.trigger_id}</div>
          {props.trigger ? (
            <div className="text-xs text-muted-foreground">
              {props.trigger.kind} · {props.trigger.enabled ? "enabled" : "disabled"}
            </div>
          ) : null}
        </div>
        <div>
          <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">Binding</div>
          <div className="mt-1 font-medium">{props.binding.enabled ? "Enabled" : "Disabled"}</div>
          <div className="text-xs text-muted-foreground">
            {customMessages ? "Custom payload messages" : "Using the trigger's default payload"}
          </div>
        </div>
      </div>

      <div>
        <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">Events</div>
        <div className="mt-1 flex flex-wrap gap-1">
          {props.binding.events.map((event) => (
            <UiBadge key={event} variant="secondary" className="font-mono text-[10px]">
              {event}
            </UiBadge>
          ))}
        </div>
      </div>

      {props.binding.filters && Object.keys(props.binding.filters).length > 0 ? (
        <div>
          <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">Filters</div>
          <pre className="mt-1 overflow-auto rounded-lg border bg-muted/40 p-3 font-mono text-xs">
            {JSON.stringify(props.binding.filters, null, 2)}
          </pre>
        </div>
      ) : null}

      <div>
        <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">
          Message attribute
        </div>
        <div className="mt-1">
          <code>{messageKey}</code>{" "}
          <span className="text-xs text-muted-foreground">
            top-level JSON field for message strings
          </span>
        </div>
      </div>

      <div>
        <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">Messages</div>
        <div className="mt-2 grid gap-2">
          {props.binding.events.map((event) => {
            const value = templates[event];
            return (
              <div key={event} className="rounded-lg border bg-background p-3">
                <div className="font-mono text-xs font-medium">{event}</div>
                {value === undefined ? (
                  <div className="mt-1 text-xs text-muted-foreground">
                    No exact message; uses a pattern, fallback, or trigger default.
                  </div>
                ) : (
                  renderValue(value)
                )}
              </div>
            );
          })}
          {templates.default !== undefined ? (
            <div className="rounded-lg border bg-background p-3">
              <div className="font-mono text-xs font-medium">default (fallback)</div>
              {renderValue(templates.default)}
            </div>
          ) : null}
          {extraKeys.map((key) => (
            <div key={key} className="rounded-lg border bg-background p-3">
              <div className="font-mono text-xs font-medium">{key} (pattern)</div>
              {renderValue(templates[key])}
            </div>
          ))}
        </div>
      </div>

      {Object.keys(vars).length > 0 ? (
        <div>
          <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">Variables</div>
          <pre className="mt-1 overflow-auto rounded-lg border bg-muted/40 p-3 font-mono text-xs">
            {JSON.stringify(vars, null, 2)}
          </pre>
        </div>
      ) : null}

      {!customMessages ? (
        <div className="rounded-lg border bg-muted/40 p-3">
          <div className="text-xs font-medium uppercase tracking-wide text-muted-foreground">
            Trigger default payload
          </div>
          <div className="mt-1 text-xs text-muted-foreground">
            {triggerMode === "template" ? "JSON template" : "Canonical event envelope"}
          </div>
          {triggerMode === "template" && triggerPayload.template !== undefined
            ? renderValue(triggerPayload.template)
            : null}
        </div>
      ) : null}
    </div>
  );
}
