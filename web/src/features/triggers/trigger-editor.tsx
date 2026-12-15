import { useState } from "react";
import { Loader2, X } from "lucide-react";
import { api, type SecretInfo, type TriggerSummary } from "../../api.ts";
import { SelectField } from "../../components/select-field.tsx";
import { Button } from "../../components/ui/button.tsx";
import { Checkbox } from "../../components/ui/checkbox.tsx";
import { Input } from "../../components/ui/input.tsx";
import { Textarea } from "../../components/ui/textarea.tsx";
import { asConfigRecord, configText, parseObjectField } from "../shared/json-fields.ts";

export function TriggerEditor(props: {
  trigger: TriggerSummary | null;
  secrets: SecretInfo[];
  onClose: () => void;
  onSaved: () => Promise<void> | void;
  onError: (message: string) => void;
}) {
  const trigger = props.trigger;
  const config = trigger?.config ?? {};
  const token = asConfigRecord(config.token);
  const payload = asConfigRecord(config.payload);
  const [name, setName] = useState(trigger?.name ?? "");
  const [description, setDescription] = useState(trigger?.description ?? "");
  const [kind, setKind] = useState<TriggerSummary["kind"]>(trigger?.kind ?? "http");
  const [url, setUrl] = useState(trigger?.url ?? "");
  const [payloadFormat, setPayloadFormat] = useState<TriggerSummary["payload_format"]>(
    trigger?.payload_format ?? "cloudevents",
  );
  const [signingSecret, setSigningSecret] = useState(trigger?.secret_name ?? "");
  const [tokenSecret, setTokenSecret] = useState(typeof token.secret === "string" ? token.secret : "");
  const [tokenHeader, setTokenHeader] = useState(
    typeof token.header === "string" ? token.header : "Authorization",
  );
  const [tokenPrefix, setTokenPrefix] = useState(
    typeof token.prefix === "string" ? token.prefix : "Bearer ",
  );
  const [query, setQuery] = useState(configText(config.query));
  const [headers, setHeaders] = useState(configText(config.headers));
  const [storageConfig, setStorageConfig] = useState(configText(trigger?.config));
  const [payloadMode, setPayloadMode] = useState<"event" | "template">(
    payload.mode === "template" ? "template" : "event",
  );
  const [payloadTemplate, setPayloadTemplate] = useState(configText(payload.template));
  const [maxAttempts, setMaxAttempts] = useState(String(trigger?.max_attempts ?? 8));
  const [timeoutMs, setTimeoutMs] = useState(String(trigger?.timeout_ms ?? 10_000));
  const [allowPrivate, setAllowPrivate] = useState(trigger?.allow_private_network ?? false);
  const [enabled, setEnabled] = useState(trigger?.enabled ?? true);
  const [busy, setBusy] = useState(false);
  const isStorage = kind === "object_storage";

  const secretOptions = [
    { value: "", label: "None" },
    ...props.secrets.map((secret) => ({ value: secret.key, label: `${secret.name} (${secret.key})` })),
  ];

  const submit = async () => {
    setBusy(true);
    try {
      if (!name.trim()) throw new Error("name is required");
      if (!url.trim()) throw new Error("url is required");
      let requestConfig: Record<string, unknown>;
      if (isStorage) {
        requestConfig = parseObjectField(storageConfig, "storage configuration") ?? {};
      } else {
        requestConfig = {};
        if (tokenSecret) {
          requestConfig.token = {
            secret: tokenSecret,
            ...(tokenHeader.trim() ? { header: tokenHeader.trim() } : {}),
            prefix: tokenPrefix,
          };
        }
        const queryValue = parseObjectField(query, "query");
        if (queryValue) requestConfig.query = queryValue;
        const headerValue = parseObjectField(headers, "headers");
        if (headerValue) requestConfig.headers = headerValue;
        if (payloadMode === "template") {
          const template = parseObjectField(payloadTemplate, "payload template");
          if (!template) throw new Error("payload template is required in template mode");
          requestConfig.payload = { mode: "template", template };
        } else {
          requestConfig.payload = { mode: "event" };
        }
      }
      const body = {
        name: name.trim(),
        description: description.trim() || null,
        kind,
        url: url.trim(),
        config: requestConfig,
        payload_format: payloadFormat,
        secret_name: signingSecret || null,
        timeout_ms: Number(timeoutMs),
        max_attempts: Number(maxAttempts),
        allow_private_network: allowPrivate,
        enabled,
      };
      await api(trigger ? `/triggers/${trigger.id}` : "/triggers", {
        method: trigger ? "PATCH" : "POST",
        body: JSON.stringify(body),
      });
      await props.onSaved();
      props.onClose();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="fixed inset-0 z-50">
      <button
        type="button"
        aria-label="Close trigger editor"
        className="absolute inset-0 bg-foreground/30 backdrop-blur-sm"
        onClick={props.onClose}
      />
      <aside
        role="dialog"
        aria-modal="true"
        aria-label={trigger ? "Edit trigger" : "New trigger"}
        className="absolute inset-y-0 right-0 flex w-full max-w-2xl flex-col border-l bg-background shadow-2xl"
      >
        <div className="flex items-start justify-between border-b px-5 py-4">
          <div>
            <h2 className="text-lg font-semibold">{trigger ? "Edit trigger" : "New trigger"}</h2>
            <p className="text-xs text-muted-foreground">Reusable sink for connection event bindings.</p>
          </div>
          <Button variant="ghost" size="icon" aria-label="Close" onClick={props.onClose}>
            <X className="h-4 w-4" />
          </Button>
        </div>
        <div className="min-h-0 flex-1 overflow-auto p-5">
          <div className="grid gap-4 sm:grid-cols-2">
            <label className="config-field sm:col-span-2">
              <span className="field-label">Name</span>
              <Input value={name} onChange={(event) => setName(event.target.value)} />
            </label>
            <label className="config-field sm:col-span-2">
              <span className="field-label">Description</span>
              <Input value={description} onChange={(event) => setDescription(event.target.value)} />
            </label>
            <label className="config-field">
              <span className="field-label">Kind</span>
              <SelectField
                value={kind}
                onValueChange={(value) => {
                  const next = value as TriggerSummary["kind"];
                  setKind(next);
                  if (next === "object_storage" && trigger?.kind !== "object_storage") {
                    setStorageConfig('{\n  "compression": "none"\n}');
                  }
                }}
                options={[
                  { value: "http", label: "HTTP webhook" },
                  { value: "chat", label: "Chat incoming webhook" },
                  { value: "incident", label: "Incident event API" },
                  { value: "object_storage", label: "Object storage archive" },
                ]}
              />
            </label>
            <label className="config-field">
              <span className="field-label">Payload format</span>
              <SelectField
                value={payloadFormat}
                onValueChange={(value) => setPayloadFormat(value as TriggerSummary["payload_format"])}
                options={[
                  { value: "cloudevents", label: "CloudEvents JSON" },
                  { value: "legacy_alert", label: "Legacy alert body" },
                ]}
              />
            </label>
            <label className="config-field sm:col-span-2">
              <span className="field-label">
                {isStorage ? "Destination (s3://bucket/prefix or gcs://bucket/prefix)" : "URL or secret reference"}
              </span>
              <Input
                value={url}
                onChange={(event) => setUrl(event.target.value)}
                placeholder={isStorage ? "s3://bucket/events" : "https://… or secret://key"}
              />
            </label>
            {isStorage ? (
              <>
                <div className="rounded-lg border bg-muted/30 p-3 text-xs text-muted-foreground sm:col-span-2">
                  Object storage triggers archive one JSONL object per event. Use the URL for the bucket and prefix,
                  and the JSON configuration for provider credentials and options.
                </div>
                <label className="config-field sm:col-span-2">
                  <span className="field-label">Storage configuration (JSON)</span>
                  <Textarea
                    value={storageConfig}
                    onChange={(event) => setStorageConfig(event.target.value)}
                    rows={8}
                    className="font-mono text-xs"
                    placeholder={'{"region":"us-east-1","compression":"none"}'}
                  />
                  <span className="field-hint">
                    S3: region, endpoint, force_path_style, access_key_id, secret_access_key, session_token.
                    GCS: project_id, credentials_json, key_file. Secret values may use secret://key.
                  </span>
                </label>
              </>
            ) : null}
            {!isStorage ? (
              <>
            <label className="config-field">
              <span className="field-label">Signing secret</span>
              <SelectField value={signingSecret} onValueChange={setSigningSecret} options={secretOptions} />
              <span className="field-hint">Optional HMAC-SHA256 key.</span>
            </label>
            <label className="config-field">
              <span className="field-label">Auth token secret</span>
              <SelectField value={tokenSecret} onValueChange={setTokenSecret} options={secretOptions} />
              <span className="field-hint">Optional; sent as a bearer token by default.</span>
            </label>
            <label className="config-field">
              <span className="field-label">Token header</span>
              <Input value={tokenHeader} onChange={(event) => setTokenHeader(event.target.value)} />
            </label>
            <label className="config-field">
              <span className="field-label">Token prefix</span>
              <Input value={tokenPrefix} onChange={(event) => setTokenPrefix(event.target.value)} />
            </label>
            <label className="config-field">
              <span className="field-label">Query parameters (JSON)</span>
              <Textarea value={query} onChange={(event) => setQuery(event.target.value)} rows={4} />
            </label>
            <label className="config-field">
              <span className="field-label">Headers (JSON)</span>
              <Textarea value={headers} onChange={(event) => setHeaders(event.target.value)} rows={4} />
            </label>
            <label className="config-field">
              <span className="field-label">Payload mode</span>
              <SelectField
                value={payloadMode}
                onValueChange={(value) => setPayloadMode(value as "event" | "template")}
                options={[
                  { value: "event", label: "Canonical event envelope" },
                  { value: "template", label: "JSON template" },
                ]}
              />
            </label>
              </>
            ) : null}
            <label className="config-field">
              <span className="field-label">Max attempts</span>
              <Input
                type="number"
                min={1}
                max={10}
                value={maxAttempts}
                onChange={(event) => setMaxAttempts(event.target.value)}
              />
            </label>
            <label className="config-field">
              <span className="field-label">Timeout (ms)</span>
              <Input
                type="number"
                min={1000}
                max={30000}
                value={timeoutMs}
                onChange={(event) => setTimeoutMs(event.target.value)}
              />
            </label>
            {!isStorage && payloadMode === "template" ? (
              <label className="config-field sm:col-span-2">
                <span className="field-label">Payload template (JSON)</span>
                <Textarea
                  value={payloadTemplate}
                  onChange={(event) => setPayloadTemplate(event.target.value)}
                  rows={8}
                  className="font-mono text-xs"
                />
              </label>
            ) : null}
            <label className="checkbox">
              <Checkbox checked={allowPrivate} onCheckedChange={(checked) => setAllowPrivate(checked === true)} />
              allow private network targets
            </label>
            <label className="checkbox">
              <Checkbox checked={enabled} onCheckedChange={(checked) => setEnabled(checked === true)} />
              enabled
            </label>
          </div>
          <div className="row mt-5">
            <Button disabled={busy} onClick={() => void submit()}>
              {busy ? <Loader2 className="h-4 w-4 animate-spin" /> : null}
              {trigger ? "Save trigger" : "Create trigger"}
            </Button>
            <Button variant="ghost" disabled={busy} onClick={props.onClose}>
              Cancel
            </Button>
          </div>
        </div>
      </aside>
    </div>
  );
}
