import { useState } from "react";
import { Play, X } from "lucide-react";
import {
  api,
  type PayloadTransform,
  type PayloadTransformMode,
  type TransformTestResult,
} from "../../api.ts";
import { SelectField } from "../../components/select-field.tsx";
import { Button } from "../../components/ui/button.tsx";
import { Checkbox } from "../../components/ui/checkbox.tsx";
import { Input } from "../../components/ui/input.tsx";
import { Textarea } from "../../components/ui/textarea.tsx";
import { parseObjectField } from "../shared/json-fields.ts";
import { TransformationDiagnosticsPanel } from "../shared/transformation-diagnostics.tsx";

function samplePayload(attributes: string[], mode: "row" | "batch"): string {
  const row = Object.fromEntries(attributes.map((attribute) => [attribute, ""]));
  return JSON.stringify(mode === "batch" ? [row] : row, null, 2);
}

export function TransformationEditor(props: {
  transformation: PayloadTransform | null;
  secrets: { key: string; name: string }[];
  onClose: () => void;
  onSaved: () => Promise<void> | void;
  onError: (message: string) => void;
}) {
  const transformation = props.transformation;
  const [name, setName] = useState(transformation?.name ?? "");
  const [description, setDescription] = useState(transformation?.description ?? "");
  const [url, setUrl] = useState(transformation?.url ?? "");
  const [headers, setHeaders] = useState(
    transformation ? JSON.stringify(transformation.headers ?? {}, null, 2) : "{}",
  );
  const [attributes, setAttributes] = useState((transformation?.attributes ?? []).join(", "));
  const [timeoutMs, setTimeoutMs] = useState(String(transformation?.timeout_ms ?? 10_000));
  const [maxAttempts, setMaxAttempts] = useState(String(transformation?.max_attempts ?? 3));
  const [maxConcurrency, setMaxConcurrency] = useState(String(transformation?.max_concurrency ?? 4));
  const [rateLimit, setRateLimit] = useState(
    transformation?.rate_limit_per_minute ? String(transformation.rate_limit_per_minute) : "",
  );
  const [idempotencyHeader, setIdempotencyHeader] = useState(
    transformation?.idempotency_header ?? "Idempotency-Key",
  );
  const [allowPrivate, setAllowPrivate] = useState(transformation?.allow_private_network ?? false);
  const [enabled, setEnabled] = useState(transformation?.enabled ?? true);
  const [busy, setBusy] = useState(false);
  const [testMode, setTestMode] = useState<"row" | "batch">("row");
  const [testPayload, setTestPayload] = useState(() =>
    samplePayload(transformation?.attributes ?? [], "row"),
  );
  const [testBusy, setTestBusy] = useState(false);
  const [testResult, setTestResult] = useState<TransformTestResult | null>(null);

  const attributeList = attributes
    .split(",")
    .map((attribute) => attribute.trim())
    .filter(Boolean);

  const submit = async () => {
    setBusy(true);
    try {
      if (!name.trim()) throw new Error("name is required");
      if (!url.trim()) throw new Error("url is required");
      const parsedHeaders = parseObjectField(headers, "headers") ?? {};
      for (const [header, value] of Object.entries(parsedHeaders)) {
        if (typeof value !== "string") {
          throw new Error(`header "${header}" must be a string`);
        }
      }
      if (attributeList.length === 0) throw new Error("provide at least one input attribute");
      const timeout = Number(timeoutMs);
      const attempts = Number(maxAttempts);
      const concurrency = Number(maxConcurrency);
      if (!Number.isInteger(timeout) || timeout < 1000 || timeout > 30_000) {
        throw new Error("timeout must be 1000-30000 ms");
      }
      if (!Number.isInteger(attempts) || attempts < 1 || attempts > 10) {
        throw new Error("max attempts must be 1-10");
      }
      if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > 32) {
        throw new Error("max concurrency must be 1-32");
      }
      let rateLimitValue: number | null = null;
      if (rateLimit.trim() !== "") {
        rateLimitValue = Number(rateLimit);
        if (!Number.isInteger(rateLimitValue) || rateLimitValue < 1 || rateLimitValue > 10_000) {
          throw new Error("rate limit must be 1-10000 requests per minute");
        }
      }
      const body = {
        name: name.trim(),
        description: description.trim() || null,
        url: url.trim(),
        headers: parsedHeaders,
        attributes: attributeList,
        timeout_ms: timeout,
        max_attempts: attempts,
        max_concurrency: concurrency,
        rate_limit_per_minute: rateLimitValue,
        idempotency_header: idempotencyHeader.trim(),
        allow_private_network: allowPrivate,
        enabled,
      };
      await api(transformation ? `/transformations/${transformation.id}` : "/transformations", {
        method: transformation ? "PATCH" : "POST",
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

  const runTest = async () => {
    if (!transformation) return;
    setTestBusy(true);
    setTestResult(null);
    try {
      const payload = JSON.parse(testPayload) as unknown;
      const result = await api<TransformTestResult>(`/transformations/${transformation.id}/test`, {
        method: "POST",
        body: JSON.stringify({ mode: testMode, payload }),
      });
      setTestResult(result);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setTestBusy(false);
    }
  };

  const changeTestMode = (mode: PayloadTransformMode): void => {
    const nextMode = mode === "batch" ? "batch" : "row";
    setTestMode(nextMode);
    setTestPayload(samplePayload(attributeList, nextMode));
    setTestResult(null);
  };

  return (
    <div className="fixed inset-0 z-50">
      <button
        type="button"
        aria-label="Close transformation editor"
        className="absolute inset-0 bg-foreground/30 backdrop-blur-sm"
        onClick={props.onClose}
      />
      <aside
        role="dialog"
        aria-modal="true"
        aria-label={transformation ? "Edit transformation" : "New transformation"}
        className="absolute inset-y-0 right-0 flex w-full max-w-2xl flex-col border-l bg-background shadow-2xl"
      >
        <div className="flex items-start justify-between border-b px-5 py-4">
          <div>
            <h2 className="text-lg font-semibold">
              {transformation ? "Edit transformation" : "New transformation"}
            </h2>
            <p className="text-xs text-muted-foreground">
              External API called during sync with mapped column values.
            </p>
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
            <label className="config-field sm:col-span-2">
              <span className="field-label">Endpoint URL</span>
              <Input
                value={url}
                placeholder="https://api.example.com/transform"
                onChange={(event) => setUrl(event.target.value)}
              />
              <span className="field-hint">
                Requests are POST with a JSON object (per-row) or array (per-batch). Redirects are not followed.
              </span>
            </label>
            <label className="config-field sm:col-span-2">
              <span className="field-label">Input attributes</span>
              <Input
                value={attributes}
                placeholder="email, phone, full_name"
                onChange={(event) => setAttributes(event.target.value)}
              />
              <span className="field-hint">
                Payload keys this transformation accepts. In mapped mode every attribute maps to a
                destination column. In entire-row mode you choose one attribute to hold the row object
                and fill the remaining attributes with dynamic row columns or fixed JSON values on the
                connection.
              </span>
            </label>
            <label className="config-field sm:col-span-2">
              <span className="field-label">Headers (JSON)</span>
              <Textarea
                value={headers}
                rows={3}
                onChange={(event) => setHeaders(event.target.value)}
              />
              <span className="field-hint">
                Values may reference secrets as{" "}
                <code className="font-mono">{`secret://${props.secrets[0]?.key ?? "key"}`}</code>. Content-Type
                is set automatically. Using workspace secrets or private networks requires admin.
              </span>
            </label>
            <label className="config-field">
              <span className="field-label">Timeout (ms)</span>
              <Input value={timeoutMs} inputMode="numeric" onChange={(event) => setTimeoutMs(event.target.value)} />
            </label>
            <label className="config-field">
              <span className="field-label">Max attempts</span>
              <Input value={maxAttempts} inputMode="numeric" onChange={(event) => setMaxAttempts(event.target.value)} />
            </label>
            <label className="config-field">
              <span className="field-label">Max concurrency</span>
              <Input
                value={maxConcurrency}
                inputMode="numeric"
                onChange={(event) => setMaxConcurrency(event.target.value)}
              />
              <span className="field-hint">Shared by this worker process across streams and jobs.</span>
            </label>
            <label className="config-field">
              <span className="field-label">Rate limit (requests/minute)</span>
              <Input
                value={rateLimit}
                inputMode="numeric"
                placeholder="unlimited"
                onChange={(event) => setRateLimit(event.target.value)}
              />
            </label>
            <label className="config-field sm:col-span-2">
              <span className="field-label">Idempotency header</span>
              <Input
                value={idempotencyHeader}
                placeholder="Idempotency-Key"
                onChange={(event) => setIdempotencyHeader(event.target.value)}
              />
              <span className="field-hint">
                Header receiving a deterministic hash of the request payload for safe retries. Leave empty to
                disable.
              </span>
            </label>
            <label className="flex items-center gap-2 text-sm">
              <Checkbox checked={allowPrivate} onCheckedChange={(value) => setAllowPrivate(value === true)} />
              Allow private-network endpoints (admin only)
            </label>
            <label className="flex items-center gap-2 text-sm">
              <Checkbox checked={enabled} onCheckedChange={(value) => setEnabled(value === true)} />
              Enabled
            </label>
          </div>

          {transformation ? (
            <div className="mt-6 rounded-lg border p-4">
              <div className="mb-2 text-sm font-medium">Test transformation</div>
              <p className="mb-3 text-xs text-muted-foreground">
                Sends one synchronous request (no retries, no rate limit) with sample values matching the
                declared attributes.
              </p>
              <div className="grid gap-3 sm:grid-cols-2">
                <label className="config-field">
                  <span className="field-label">Mode</span>
                  <SelectField
                    value={testMode}
                    onValueChange={(value) => changeTestMode(value as PayloadTransformMode)}
                    options={[
                      { value: "row", label: "Row (JSON object)" },
                      { value: "batch", label: "Batch (JSON array)" },
                    ]}
                  />
                </label>
              </div>
              <label className="config-field mt-3">
                <span className="field-label">Sample payload (JSON)</span>
                <Textarea
                  value={testPayload}
                  rows={6}
                  className="font-mono text-xs"
                  onChange={(event) => setTestPayload(event.target.value)}
                />
              </label>
              <div className="mt-2 flex items-center justify-end gap-2">
                <Button size="sm" variant="outline" disabled={testBusy} onClick={() => void runTest()}>
                  <Play className="h-3.5 w-3.5" />
                  {testBusy ? "Running…" : "Run test"}
                </Button>
              </div>
              {testResult ? (
                <div className="mt-3 rounded border bg-muted/30 p-3 text-xs">
                  {testResult.ok ? (
                    <>
                      <div className="mb-1 font-medium text-foreground">
                        HTTP {testResult.status_code} · {testResult.duration_ms} ms
                      </div>
                      <pre className="overflow-auto whitespace-pre-wrap font-mono">
                        {JSON.stringify(testResult.response, null, 2)}
                      </pre>
                    </>
                  ) : (
                    <>
                      <div className="text-destructive">{testResult.error ?? "test failed"}</div>
                      {testResult.diagnostics ? (
                        <TransformationDiagnosticsPanel diagnostics={testResult.diagnostics} />
                      ) : null}
                    </>
                  )}
                </div>
              ) : null}
            </div>
          ) : (
            <p className="mt-4 text-xs text-muted-foreground">
              Save the transformation before running a test request.
            </p>
          )}
        </div>
        <div className="flex items-center justify-end gap-2 border-t px-5 py-3">
          <Button variant="outline" disabled={busy} onClick={props.onClose}>
            Cancel
          </Button>
          <Button disabled={busy} onClick={() => void submit()}>
            {busy ? "Saving…" : transformation ? "Save changes" : "Create transformation"}
          </Button>
        </div>
      </aside>
    </div>
  );
}
