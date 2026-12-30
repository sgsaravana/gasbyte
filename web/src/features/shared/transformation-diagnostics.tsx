import type { TransformationDiagnostics } from "../../api.ts";

function formatDiagnosticBody(text: string | null): string {
  if (!text) return "";
  try {
    return JSON.stringify(JSON.parse(text), null, 2);
  } catch {
    return text;
  }
}

const FAILURE_LABELS: Record<string, string> = {
  http: "HTTP error response",
  timeout: "Request timed out",
  network: "Network request failed",
  invalid_response: "Response was not JSON",
  invalid_shape: "Response shape did not match the request",
  blocked: "Blocked outbound target",
  script: "Inline script failed",
};

export function TransformationDiagnosticsPanel(props: { diagnostics: TransformationDiagnostics }) {
  const d = props.diagnostics;
  const status =
    d.status_code === null
      ? null
      : `HTTP ${d.status_code}${d.status_text ? ` ${d.status_text}` : ""}`;
  return (
    <div className="mt-2 space-y-2 rounded-md border border-destructive/30 bg-destructive/5 p-3 text-xs">
      <div className="font-medium text-destructive">Diagnostics</div>
      <dl className="grid grid-cols-[max-content_minmax(0,1fr)] gap-x-3 gap-y-1">
        <dt className="text-muted-foreground">Failure</dt>
        <dd>{FAILURE_LABELS[d.failure_kind] ?? d.failure_kind}</dd>
        <dt className="text-muted-foreground">{d.endpoint.startsWith("inline:") ? "Runtime" : "Endpoint"}</dt>
        <dd className="break-all font-mono">
          {d.endpoint.startsWith("inline:") ? d.endpoint : `POST ${d.endpoint}`}
        </dd>
        {status ? (
          <>
            <dt className="text-muted-foreground">Status</dt>
            <dd>{status}</dd>
          </>
        ) : null}
        <dt className="text-muted-foreground">Attempts</dt>
        <dd>
          {d.attempts} · {d.duration_ms} ms
        </dd>
        <dt className="text-muted-foreground">Retryable</dt>
        <dd>{d.retryable ? "yes" : "no"}</dd>
        {d.request_id ? (
          <>
            <dt className="text-muted-foreground">Request ID</dt>
            <dd className="break-all font-mono">{d.request_id}</dd>
          </>
        ) : null}
        {d.retry_after ? (
          <>
            <dt className="text-muted-foreground">Retry-After</dt>
            <dd className="font-mono">{d.retry_after}</dd>
          </>
        ) : null}
        {d.content_type ? (
          <>
            <dt className="text-muted-foreground">Content-Type</dt>
            <dd className="break-all font-mono">{d.content_type}</dd>
          </>
        ) : null}
        {d.cause ? (
          <>
            <dt className="text-muted-foreground">Cause</dt>
            <dd className="break-all font-mono">{d.cause}</dd>
          </>
        ) : null}
      </dl>
      {d.request_body !== null && d.request_body !== "" ? (
        <div>
          <div className="mb-1 font-medium">
            Outgoing request body{d.request_body_truncated ? " (truncated)" : ""}
          </div>
          <pre className="max-h-48 overflow-auto whitespace-pre-wrap break-all rounded bg-background p-2 font-mono">
            {formatDiagnosticBody(d.request_body)}
          </pre>
        </div>
      ) : null}
      {d.response_body !== null && d.response_body !== "" ? (
        <div>
          <div className="mb-1 font-medium">
            Response body{d.response_body_truncated ? " (truncated)" : ""}
          </div>
          <pre className="max-h-48 overflow-auto whitespace-pre-wrap break-all rounded bg-background p-2 font-mono">
            {formatDiagnosticBody(d.response_body)}
          </pre>
        </div>
      ) : null}
    </div>
  );
}
