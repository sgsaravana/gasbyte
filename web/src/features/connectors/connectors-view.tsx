import { useEffect, useRef, useState } from "react";
import { PlugZap, Trash2 } from "lucide-react";
import { api, type CertifyResult, type ConnectorSpec } from "../../api.ts";
import { connectorLabel } from "../../config-form.ts";
import { Button } from "../../components/ui/button.tsx";
import { Checkbox } from "../../components/ui/checkbox.tsx";
import { Textarea } from "../../components/ui/textarea.tsx";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../../components/ui/table.tsx";
import { StatusBadge } from "../shared/status-badge.tsx";

const SAMPLE_MANIFEST = `manifest_version: "1"
name: source-example
version: "1.0.0"
description: Example REST connector
connection_specification:
  type: object
  properties:
    base_url: {type: string}
    token: {type: string}
  required: [base_url, token]
auth:
  type: bearer
  token: "{{ config.token }}"
streams:
  - name: users
    namespace: demo
    path: /users
    records: "$.data[*]"
    primary_key: [id]
    cursor: {field: updated_at, param: updated_since, type: date-time}
    pagination: {type: page, param: page, size_param: per_page, size: 2, start: 1}
`;

export default function Connectors(props: {
  connectors: ConnectorSpec[];
  onChanged: () => Promise<void>;
  onError: (message: string) => void;
}) {
  const [manifest, setManifest] = useState(SAMPLE_MANIFEST);
  const [config, setConfig] = useState('{\n  "base_url": "https://api.example.com",\n  "token": "secret"\n}');
  const [selected, setSelected] = useState<string | null>(null);
  const [actorType, setActorType] = useState<"source" | "destination">("source");
  const [result, setResult] = useState<CertifyResult | null>(null);
  const [force, setForce] = useState(false);
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState<string | null>(null);
  const selectedRef = useRef<string | null>(null);

  useEffect(() => {
    selectedRef.current = selected;
  }, [selected]);

  const visible = props.connectors.filter((connector) => connector.actorType === actorType);
  const fail = (caught: unknown) => props.onError(caught instanceof Error ? caught.message : String(caught));

  const loadConnector = async (name: string) => {
    setSelected(name);
    setResult(null);
    setMessage(null);
    try {
      const response = await api<{ spec: ConnectorSpec; manifest: unknown; builtin: boolean }>(
        `/connectors/${encodeURIComponent(name)}`,
      );
      setManifest(response.manifest ? JSON.stringify(response.manifest, null, 2) : JSON.stringify(response.spec, null, 2));
    } catch (caught) {
      fail(caught);
    }
  };

  const save = async () => {
    setBusy(true);
    try {
      const response = await api<{ connector: ConnectorSpec; breaking: boolean }>("/connectors", {
        method: "POST",
        body: JSON.stringify({ manifest, force }),
      });
      setSelected(response.connector.name);
      setMessage(`saved ${response.connector.name} v${response.connector.version}${response.breaking ? " (breaking)" : ""}`);
      await props.onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      setBusy(false);
    }
  };

  const test = async () => {
    if (!selected) {
      props.onError("select or save a connector first");
      return;
    }
    setBusy(true);
    setResult(null);
    try {
      const parsed = JSON.parse(config) as Record<string, unknown>;
      const response = await api<CertifyResult>(`/connectors/${encodeURIComponent(selected)}/test`, {
        method: "POST",
        body: JSON.stringify({ config: parsed }),
      });
      setResult(response);
    } catch (caught) {
      fail(caught);
    } finally {
      setBusy(false);
    }
  };

  const remove = async (name: string) => {
    if (!name) return;
    setBusy(true);
    try {
      await api(`/connectors/${encodeURIComponent(name)}`, { method: "DELETE" });
      if (selectedRef.current === name) {
        setSelected(null);
        setManifest(SAMPLE_MANIFEST);
        setResult(null);
      }
      await props.onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      setBusy(false);
    }
  };

  return (
    <section className="connectors-layout">
      <div>
        <div className="section-head">
          <div>
            <h2>Connectors</h2>
            <p className="mt-1 text-sm text-muted-foreground">
              Built-in and custom connector manifests.
            </p>
          </div>
          <div className="segmented">
            <Button
              variant={actorType === "source" ? "default" : "ghost"}
              size="sm"
              aria-pressed={actorType === "source"}
              onClick={() => {
                setActorType("source");
                setSelected(null);
                setResult(null);
              }}
            >
              Sources
            </Button>
            <Button
              variant={actorType === "destination" ? "default" : "ghost"}
              size="sm"
              aria-pressed={actorType === "destination"}
              onClick={() => {
                setActorType("destination");
                setSelected(null);
                setResult(null);
              }}
            >
              Destinations
            </Button>
          </div>
        </div>
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Name</TableHead>
              <TableHead>Version</TableHead>
              <TableHead>Support</TableHead>
              <TableHead />
            </TableRow>
          </TableHeader>
          <TableBody>
            {visible.map((connector) => (
              <TableRow
                key={connector.name}
                data-state={connector.name === selected ? "selected" : undefined}
                className="cursor-pointer"
                onClick={() => void loadConnector(connector.name)}
              >
                <TableCell>
                  <div className="font-medium">{connectorLabel(connector.name)}</div>
                  <div className="text-xs text-muted-foreground">{connector.description ?? ""}</div>
                </TableCell>
                <TableCell className="font-mono text-xs">{connector.version}</TableCell>
                <TableCell>
                  <StatusBadge status={connector.supportLevel ?? "certified"} />
                </TableCell>
                <TableCell>
                  {connector.supportLevel === "custom" ? (
                    <Button
                      variant="ghost"
                      size="icon"
                      className="text-destructive hover:text-destructive"
                      aria-label={`Delete ${connector.name}`}
                      disabled={busy}
                      onClick={(event) => {
                        event.stopPropagation();
                        void remove(connector.name);
                      }}
                    >
                      <Trash2 className="h-4 w-4" />
                    </Button>
                  ) : null}
                </TableCell>
              </TableRow>
            ))}
            {visible.length === 0 ? (
              <TableRow>
                <TableCell colSpan={4} className="py-10 text-center text-muted-foreground">
                  No {actorType} connectors.
                </TableCell>
              </TableRow>
            ) : null}
          </TableBody>
        </Table>
      </div>

      <div className="builder">
        <div className="section-head">
          <h3>Manifest</h3>
          {message ? <span className="muted small">{message}</span> : null}
        </div>
        <Textarea
          className="manifest-editor"
          value={manifest}
          onChange={(event) => setManifest(event.target.value)}
          spellCheck={false}
        />
        <div className="row">
          <label className="checkbox">
            <Checkbox checked={force} onCheckedChange={(checked) => setForce(checked === true)} />
            force breaking / same-version update
          </label>
          <Button disabled={busy} onClick={() => void save()}>
            Save connector
          </Button>
          <Button variant="outline" disabled={busy || !selected} onClick={() => void test()}>
            <PlugZap className="h-4 w-4" />
            Test
          </Button>
          <Button
            disabled={busy || !selected}
            variant="ghost"
            className="text-destructive hover:text-destructive"
            onClick={() => {
              if (selected) void remove(selected);
            }}
          >
            <Trash2 className="h-4 w-4" />
            Delete
          </Button>
        </div>

        <h3>Test config</h3>
        <Textarea rows={5} value={config} onChange={(event) => setConfig(event.target.value)} spellCheck={false} />
        {result ? (
          <div className="diff">
            <div className="row">
              <strong>Certification:</strong> <StatusBadge status={result.ok ? "succeeded" : "failed"} />
            </div>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Check</TableHead>
                  <TableHead>Result</TableHead>
                  <TableHead>Detail</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {result.checks.map((check) => (
                  <TableRow key={check.name}>
                    <TableCell>{check.name}</TableCell>
                    <TableCell>{check.ok ? "pass" : "fail"}</TableCell>
                    <TableCell className="muted small">{check.detail}</TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
        ) : null}
      </div>
    </section>
  );
}
