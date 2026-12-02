import { useCallback, useEffect, useRef, useState } from "react";
import type {
  Catalog,
  CertifyResult,
  ConnectionBundle,
  ConnectionDetailRow,
  ConnectionSummary,
  Schedule,
  SchemaEvaluation,
  StreamConfigRow,
  ConfigSchema,
  ConnectorSpec,
  DestinationRow,
  Job,
  LogLine,
  SecretInfo,
  SecretKind,
  SourceRow,
  StreamSchema,
} from "./api.ts";
import { Unauthorized, api, getToken, setToken } from "./api.ts";
import { DELETE_MODES, READ_MODES, WRITE_MODES, modeLabel } from "./stream-modes.ts";
import {
  SECRET_PREFIX,
  configFromForm,
  connectorLabel,
  defaultFormValues,
  formValuesFromConfig,
  schemaType,
  splitConnectionUrl,
} from "./config-form.ts";

type Tab = "connections" | "sources" | "destinations" | "connectors" | "jobs" | "secrets";

interface StreamChoice {
  enabled: boolean;
  read: string;
  write: string;
  cursor: string;
  pk: string;
}

function keyOf(stream: { namespace: string; name: string }): string {
  return `${stream.namespace}.${stream.name}`;
}

function flattenPk(primaryKey: string[][]): string {
  return (primaryKey[0] ?? []).join(",");
}

function Badge({ status, label, title }: { status: string; label?: string; title?: string }) {
  return (
    <span className={`badge badge-${status}`} title={title}>
      {label ?? status}
    </span>
  );
}

function PencilIcon() {
  return (
    <svg viewBox="0 0 24 24" aria-hidden="true">
      <path d="M12 20h9" />
      <path d="M16.5 3.5a2.12 2.12 0 0 1 3 3L7 19l-4 1 1-4Z" />
    </svg>
  );
}

function TrashIcon() {
  return (
    <svg viewBox="0 0 24 24" aria-hidden="true">
      <path d="M3 6h18" />
      <path d="M8 6V4h8v2" />
      <path d="m19 6-1 14H6L5 6" />
      <path d="M10 11v6" />
      <path d="M14 11v6" />
    </svg>
  );
}

export function App() {
  const [authed, setAuthed] = useState(false);
  const [token, setTokenValue] = useState(getToken());
  const [tab, setTab] = useState<Tab>("connections");
  const [sources, setSources] = useState<SourceRow[]>([]);
  const [destinations, setDestinations] = useState<DestinationRow[]>([]);
  const [connections, setConnections] = useState<ConnectionSummary[]>([]);
  const [connectors, setConnectors] = useState<ConnectorSpec[]>([]);
  const [secrets, setSecrets] = useState<SecretInfo[]>([]);
  const [jobs, setJobs] = useState<Job[]>([]);
  const [activeJob, setActiveJob] = useState<string | null>(null);
  const [selectedConnection, setSelectedConnection] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [showNew, setShowNew] = useState(false);

  const load = useCallback(async () => {
    const [sourceResponse, destinationResponse, connectionResponse, connectorResponse, jobResponse, secretResponse] =
      await Promise.all([
        api<{ sources: SourceRow[] }>("/sources"),
        api<{ destinations: DestinationRow[] }>("/destinations"),
        api<{ connections: ConnectionSummary[] }>("/connections"),
        api<{ connectors: ConnectorSpec[] }>("/connectors"),
        api<{ jobs: Job[] }>("/jobs?limit=50"),
        api<{ secrets: SecretInfo[] }>("/secrets"),
      ]);
    setSources(sourceResponse.sources);
    setDestinations(destinationResponse.destinations);
    setConnections(connectionResponse.connections);
    setConnectors(connectorResponse.connectors);
    setJobs(jobResponse.jobs);
    setSecrets(secretResponse.secrets);
  }, []);

  const start = useCallback(async () => {
    try {
      await load();
      setAuthed(true);
      setError(null);
    } catch (caught) {
      if (caught instanceof Unauthorized) {
        setAuthed(false);
        return;
      }
      setError(caught instanceof Error ? caught.message : String(caught));
    }
  }, [load]);

  useEffect(() => {
    if (getToken()) void start();
  }, [start]);

  useEffect(() => {
    if (!authed) return;
    const timer = setInterval(() => {
      void api<{ jobs: Job[] }>("/jobs?limit=50").then((response) => setJobs(response.jobs)).catch(() => undefined);
    }, 3000);
    return () => clearInterval(timer);
  }, [authed]);

  const runSync = async (connection: ConnectionSummary) => {
    try {
      const response = await api<{ job: Job }>(`/connections/${connection.id}/sync`, { method: "POST" });
      setActiveJob(response.job.id);
      setTab("jobs");
      setError(null);
      const refreshed = await api<{ jobs: Job[] }>("/jobs?limit=50");
      setJobs(refreshed.jobs);
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : String(caught));
    }
  };

  if (!authed) {
    return (
      <div className="gate">
        <div className="gate-card">
          <h1>Gasbyte</h1>
          <p className="muted">Paste the API token printed by the API on first start (or set GASBYTE_API_TOKEN).</p>
          <form
            onSubmit={(event) => {
              event.preventDefault();
              setToken(token.trim());
              void start();
            }}
          >
            <input
              type="password"
              value={token}
              onChange={(event) => setTokenValue(event.target.value)}
              placeholder="API token"
              autoFocus
            />
            <button type="submit" className="primary">Connect</button>
          </form>
          {error ? <p className="error">{error}</p> : null}
        </div>
      </div>
    );
  }

  return (
    <div className="app">
      <header>
        <div className="brand">
          Gasbyte <span className="muted">v{__APP_VERSION__}</span>
        </div>
        <nav>
          {(["connections", "sources", "destinations", "connectors", "secrets", "jobs"] as Tab[]).map((name) => (
            <button key={name} className={tab === name ? "active" : ""} onClick={() => setTab(name)}>
              {name}
            </button>
          ))}
        </nav>
        <button
          className="ghost"
          onClick={() => {
            setToken("");
            setAuthed(false);
          }}
        >
          Sign out
        </button>
      </header>

      {error ? (
        <div className="banner error-banner">
          {error}
          <button className="ghost" onClick={() => setError(null)}>
            dismiss
          </button>
        </div>
      ) : null}

      <main>
        {tab === "connections" ? (
          selectedConnection ? (
            <ConnectionDetail
              id={selectedConnection}
              onClose={() => setSelectedConnection(null)}
              onChanged={load}
              onError={setError}
            />
          ) : showNew ? (
            <section>
              <div className="section-head">
                <h2>New connection</h2>
                <button type="button" className="ghost" onClick={() => setShowNew(false)}>
                  Back to connections
                </button>
              </div>
              <NewConnection
                sources={sources}
                destinations={destinations}
                onCreated={async () => {
                  setShowNew(false);
                  await load();
                }}
                onError={setError}
              />
            </section>
          ) : (
            <section>
              <div className="section-head">
                <h2>Connections</h2>
                <button onClick={() => setShowNew(true)}>New connection</button>
              </div>
              <table>
                <thead>
                  <tr>
                    <th>Name</th>
                    <th>Source</th>
                    <th>Destination</th>
                    <th>Streams</th>
                    <th>Status</th>
                    <th />
                  </tr>
                </thead>
                <tbody>
                  {connections.map((connection) => (
                    <tr key={connection.id} onClick={() => setSelectedConnection(connection.id)}>
                      <td>{connection.name}</td>
                      <td>{connection.source_name}</td>
                      <td>{connection.destination_name}</td>
                      <td>{connection.stream_count}</td>
                      <td>{connection.status}</td>
                      <td>
                        <button
                          className="primary"
                          onClick={(event) => {
                            event.stopPropagation();
                            void runSync(connection);
                          }}
                        >
                          Run sync now
                        </button>
                      </td>
                    </tr>
                  ))}
                  {connections.length === 0 ? (
                    <tr>
                      <td colSpan={6} className="muted">
                        No connections yet.
                      </td>
                    </tr>
                  ) : null}
                </tbody>
              </table>
            </section>
          )
        ) : null}

        {tab === "connectors" ? (
          <Connectors connectors={connectors} onChanged={load} onError={setError} />
        ) : null}

        {tab === "sources" || tab === "destinations" ? (
          <Endpoints
            kind={tab}
            connectors={connectors.filter((connector) => connector.actorType === (tab === "sources" ? "source" : "destination"))}
            rows={tab === "sources" ? sources : destinations}
            secrets={secrets}
            onOpenSecrets={() => setTab("secrets")}
            onChanged={load}
            onError={setError}
          />
        ) : null}

        {tab === "secrets" ? (
          <Secrets secrets={secrets} onChanged={load} onError={setError} />
        ) : null}

        {tab === "jobs" ? (
          <section className="jobs-layout">
            <div>
              <div className="section-head">
                <h2>Jobs</h2>
              </div>
              <table>
                <thead>
                  <tr>
                    <th>Connection</th>
                    <th>Status</th>
                    <th>Attempts</th>
                    <th>Created</th>
                  </tr>
                </thead>
                <tbody>
                  {jobs.map((job) => (
                    <tr
                      key={job.id}
                      className={job.id === activeJob ? "selected" : ""}
                      onClick={() => setActiveJob(job.id)}
                    >
                      <td>{job.connection_name ?? job.id.slice(0, 8)}</td>
                      <td>
                        <Badge status={job.status} />
                        {job.error_message ? <div className="error small">{job.error_message}</div> : null}
                      </td>
                      <td>{job.attempts}</td>
                      <td className="muted small">{new Date(job.created_at).toLocaleString()}</td>
                    </tr>
                  ))}
                  {jobs.length === 0 ? (
                    <tr>
                      <td colSpan={4} className="muted">
                        No jobs yet.
                      </td>
                    </tr>
                  ) : null}
                </tbody>
              </table>
            </div>
            <div className="logs-panel">
              {activeJob ? <JobLogs jobId={activeJob} /> : <p className="muted">Select a job to view logs.</p>}
            </div>
          </section>
        ) : null}
      </main>
    </div>
  );
}

function NewConnection(props: {
  sources: SourceRow[];
  destinations: DestinationRow[];
  onCreated: () => Promise<void>;
  onError: (message: string) => void;
}) {
  const [name, setName] = useState("");
  const [sourceId, setSourceId] = useState("");
  const [destinationId, setDestinationId] = useState("");
  const [catalog, setCatalog] = useState<Catalog | null>(null);
  const [choices, setChoices] = useState<Record<string, StreamChoice>>({});
  const [busy, setBusy] = useState(false);
  const [schemaPolicy, setSchemaPolicy] = useState<ConnectionDetailRow["schema_policy"]>("manual");
  const [schedule, setSchedule] = useState<Schedule>({ type: "manual" });

  const discover = async () => {
    if (!sourceId) return;
    setBusy(true);
    try {
      const response = await api<{ catalog: Catalog }>(`/sources/${sourceId}/discover`, { method: "POST" });
      setCatalog(response.catalog);
      const next: Record<string, StreamChoice> = {};
      for (const stream of response.catalog.streams) {
        next[keyOf(stream)] = {
          enabled: false,
          read: stream.supportedReadModes[0] ?? "full_refresh",
          write: "append",
          cursor: stream.cursorFields[0] ?? "",
          pk: flattenPk(stream.primaryKey),
        };
      }
      setChoices(next);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  const selected = Object.values(choices).filter((choice) => choice.enabled).length;

  const submit = async () => {
    setBusy(true);
    try {
      const streams = (catalog?.streams ?? [])
        .filter((stream) => choices[keyOf(stream)]?.enabled)
        .map((stream) => {
          const choice = choices[keyOf(stream)]!;
          return {
            namespace: stream.namespace,
            stream: stream.name,
            read: choice.read,
            write: choice.write,
            ...(choice.read === "incremental" ? { cursor: choice.cursor || null } : {}),
            ...(choice.pk.trim() ? { primaryKeys: choice.pk.split(",").map((field) => field.trim()).filter(Boolean) } : {}),
          };
        });
      if (!name || !sourceId || !destinationId || streams.length === 0) {
        throw new Error("name, source, destination and at least one stream are required");
      }
      await api("/connections", {
        method: "POST",
        body: JSON.stringify({ name, source: sourceId, destination: destinationId, streams, schemaPolicy, schedule }),
      });
      await props.onCreated();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="card">
      <div className="grid-3">
        <label>
          Name
          <input value={name} onChange={(event) => setName(event.target.value)} placeholder="postgres-to-warehouse" />
        </label>
        <label>
          Source
          <select
            value={sourceId}
            onChange={(event) => {
              setSourceId(event.target.value);
              setCatalog(null);
            }}
          >
            <option value="">select source</option>
            {props.sources.map((source) => (
              <option key={source.id} value={source.id}>
                {source.name} ({connectorLabel(source.connector)})
              </option>
            ))}
          </select>
        </label>
        <label>
          Destination
          <select value={destinationId} onChange={(event) => setDestinationId(event.target.value)}>
            <option value="">select destination</option>
            {props.destinations.map((destination) => (
              <option key={destination.id} value={destination.id}>
                {destination.name} ({connectorLabel(destination.connector)})
              </option>
            ))}
          </select>
        </label>
      </div>
      <div className="grid-2">
        <label>
          Schema policy
          <select
            value={schemaPolicy}
            onChange={(event) => setSchemaPolicy(event.target.value as ConnectionDetailRow["schema_policy"])}
          >
            <option value="manual">manual approval</option>
            <option value="propagate_fields">propagate field changes</option>
            <option value="propagate_all">propagate fields and streams</option>
            <option value="pause">pause on any change</option>
          </select>
        </label>
      </div>
      <ScheduleEditor value={schedule} onChange={setSchedule} />
      <div className="row">
        <button disabled={!sourceId || busy} onClick={() => void discover()}>
          {busy ? "Loading…" : "Discover streams"}
        </button>
        {catalog ? <span className="muted">{catalog.streams.length} streams found</span> : null}
      </div>
      {catalog ? (
        <StreamPicker streams={catalog.streams} choices={choices} setChoices={setChoices} />
      ) : (
        <p className="muted">Choose a source, then discover its streams.</p>
      )}
      <div className="row">
        <button className="primary" disabled={busy || selected === 0} onClick={() => void submit()}>
          Create connection ({selected} streams)
        </button>
      </div>
    </div>
  );
}

function StreamPicker(props: {
  streams: StreamSchema[];
  choices: Record<string, StreamChoice>;
  setChoices: (update: (previous: Record<string, StreamChoice>) => Record<string, StreamChoice>) => void;
}) {
  const update = (key: string, patch: Partial<StreamChoice>) => {
    props.setChoices((previous) => ({ ...previous, [key]: { ...previous[key]!, ...patch } }));
  };
  return (
    <div className="stream-picker">
      <div className="streams">
        <table>
          <thead>
            <tr>
              <th />
              <th>Stream</th>
              <th>Read</th>
              <th>Write</th>
              <th>Cursor</th>
              <th>Primary key</th>
            </tr>
          </thead>
          <tbody>
            {props.streams.map((stream) => {
              const key = keyOf(stream);
              const choice = props.choices[key]!;
              return (
                <tr key={key}>
                  <td>
                    <input
                      type="checkbox"
                      checked={choice.enabled}
                      onChange={(event) => update(key, { enabled: event.target.checked })}
                    />
                  </td>
                  <td>{key}</td>
                  <td>
                    <select value={choice.read} onChange={(event) => update(key, { read: event.target.value })}>
                      {stream.supportedReadModes.map((mode) => (
                        <option key={mode} value={mode}>
                          {modeLabel(READ_MODES, mode)}
                        </option>
                      ))}
                    </select>
                  </td>
                  <td>
                    <select value={choice.write} onChange={(event) => update(key, { write: event.target.value })}>
                      {WRITE_MODES.map((mode) => (
                        <option key={mode.value} value={mode.value}>
                          {mode.label}
                        </option>
                      ))}
                    </select>
                  </td>
                  <td>
                    <select value={choice.cursor} onChange={(event) => update(key, { cursor: event.target.value })}>
                      <option value="">None</option>
                      {stream.cursorFields.map((field) => (
                        <option key={field} value={field}>
                          {field}
                        </option>
                      ))}
                    </select>
                  </td>
                  <td>
                    <input value={choice.pk} onChange={(event) => update(key, { pk: event.target.value })} />
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
      <ModeGuide />
    </div>
  );
}

function ModeGuide({ includeDelete = false }: { includeDelete?: boolean }) {
  const sections = [
    { title: "Read modes", options: READ_MODES },
    { title: "Write modes", options: WRITE_MODES },
    ...(includeDelete ? [{ title: "Delete modes", options: DELETE_MODES }] : []),
  ];

  return (
    <div className="mode-guide">
      <div className="mode-guide-intro">
        <h4>Stream mode guide</h4>
        <p className="muted small">
          Read mode controls how data leaves the source. Write mode controls how it lands in the destination.
          Available read modes depend on the source connector.
        </p>
      </div>
      {sections.map((section) => (
        <section key={section.title}>
          <h5>{section.title}</h5>
          <dl>
            {section.options.map((option) => (
              <div key={option.value}>
                <dt>{option.label}</dt>
                <dd>{option.description}</dd>
              </div>
            ))}
          </dl>
        </section>
      ))}
      <section>
        <h5>Cursor and primary key</h5>
        <dl>
          <div>
            <dt>Cursor</dt>
            <dd>The column used by incremental reads to remember the last processed value.</dd>
          </div>
          <div>
            <dt>Primary key</dt>
            <dd>Comma-separated columns used to identify rows for dedupe, upsert, and delete handling.</dd>
          </div>
        </dl>
      </section>
    </div>
  );
}

function SecretSelect(props: {
  secrets: SecretInfo[];
  value: unknown;
  onChange: (value: string) => void;
}) {
  if (props.secrets.length === 0) return null;
  const current = typeof props.value === "string" && props.value.startsWith(SECRET_PREFIX) ? props.value : "";
  const known = new Set(props.secrets.map((secret) => `${SECRET_PREFIX}${secret.name}`));
  return (
    <select className="secret-picker" value={current} onChange={(event) => props.onChange(event.target.value)}>
      <option value="">use inline value</option>
      {current && !known.has(current) ? <option value={current}>{current}</option> : null}
      {props.secrets.map((secret) => (
        <option key={secret.name} value={`${SECRET_PREFIX}${secret.name}`}>
          secret: {secret.name} ({secret.kind})
        </option>
      ))}
    </select>
  );
}

function ConfigField(props: {
  name: string;
  schema: ConfigSchema;
  value: unknown;
  required: boolean;
  secrets: SecretInfo[];
  onChange: (value: unknown) => void;
}) {
  const { name, schema, value, required, secrets, onChange } = props;
  const type = schemaType(schema);
  const label = `${schema.title ?? name.replaceAll("_", " ")}${required ? " *" : ""}`;
  const hint = schema.description ? <span className="muted small">{schema.description}</span> : null;

  if (type === "boolean") {
    return (
      <label className="config-checkbox">
        <span>
          <input type="checkbox" checked={value === true} onChange={(event) => onChange(event.target.checked)} /> {label}
        </span>
        {hint}
      </label>
    );
  }

  if (Array.isArray(schema.enum)) {
    return (
      <label>
        {label}
        <select value={String(value ?? "")} onChange={(event) => onChange(event.target.value)}>
          <option value="">select…</option>
          {schema.enum.map((option) => (
            <option key={String(option)} value={String(option)}>
              {String(option)}
            </option>
          ))}
        </select>
        {hint}
      </label>
    );
  }

  if (type === "object") {
    return (
      <label>
        {label}
        <textarea
          rows={4}
          value={String(value ?? "")}
          onChange={(event) => onChange(event.target.value)}
          placeholder="{}"
        />
        {hint}
      </label>
    );
  }

  if (type === "array") {
    return (
      <label>
        {label}
        <input
          value={String(value ?? "")}
          onChange={(event) => onChange(event.target.value)}
          placeholder="comma-separated values"
        />
        {hint}
      </label>
    );
  }

  return (
    <label>
      {label}
      <input
        type={schema.format === "password" ? "password" : type === "integer" || type === "number" ? "number" : "text"}
        value={String(value ?? "")}
        onChange={(event) => onChange(event.target.value)}
        autoComplete="off"
        spellCheck={false}
      />
      <SecretSelect secrets={secrets} value={value} onChange={onChange} />
      {hint}
    </label>
  );
}

function DynamicConfigForm(props: {
  schema: ConfigSchema;
  values: Record<string, unknown>;
  secrets: SecretInfo[];
  onChange: (values: Record<string, unknown>) => void;
}) {
  const { schema, values, secrets, onChange } = props;
  const properties = Object.entries(schema.properties ?? {});
  const [urlError, setUrlError] = useState<string | null>(null);

  if (properties.length === 0) {
    return <p className="muted">This connector has no configuration fields.</p>;
  }

  const splitUrl = () => {
    try {
      onChange(splitConnectionUrl(schema, values));
      setUrlError(null);
    } catch {
      setUrlError("Enter a complete URL such as postgres://user:pass@host:5432/db.");
    }
  };

  return (
    <div className="config-fields">
      {properties.map(([name, property]) => (
        <div className="config-field" key={name}>
          <ConfigField
            name={name}
            schema={property}
            value={values[name]}
            required={schema.required?.includes(name) ?? false}
            secrets={secrets}
            onChange={(value) => onChange({ ...values, [name]: value })}
          />
          {name === "url" && schema.properties?.host ? (
            <button type="button" className="ghost small" onClick={splitUrl}>
              Split URL into fields
            </button>
          ) : null}
        </div>
      ))}
      {urlError ? <p className="error small">{urlError}</p> : null}
    </div>
  );
}

function Secrets(props: {
  secrets: SecretInfo[];
  onChanged: () => Promise<void>;
  onError: (message: string) => void;
}) {
  const [name, setName] = useState("");
  const [value, setValue] = useState("");
  const [kind, setKind] = useState<SecretKind>("string");
  const [busy, setBusy] = useState(false);

  const create = async () => {
    setBusy(true);
    try {
      if (!/^[A-Za-z0-9_.-]+$/.test(name)) {
        throw new Error("secret names may contain letters, numbers, dot, dash and underscore");
      }
      if (!value) throw new Error("secret value is empty");
      if (kind === "number" && !Number.isFinite(Number(value))) {
        throw new Error("number secrets require a numeric value");
      }
      if (kind === "json") {
        try {
          JSON.parse(value);
        } catch {
          throw new Error("json secrets require valid JSON");
        }
      }
      await api("/secrets", { method: "POST", body: JSON.stringify({ name, value, kind }) });
      setName("");
      setValue("");
      setKind("string");
      await props.onChanged();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  const remove = async (secret: string) => {
    try {
      await api(`/secrets/${encodeURIComponent(secret)}`, { method: "DELETE" });
      await props.onChanged();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    }
  };

  return (
    <section>
      <div className="section-head">
        <h2>Secrets</h2>
        <span className="muted small">Encrypted at rest. Values are never displayed after creation.</span>
      </div>
      <table>
        <thead>
          <tr>
            <th>Name</th>
            <th>Type</th>
            <th>Reference</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {props.secrets.map((secret) => (
            <tr key={secret.name}>
              <td>{secret.name}</td>
              <td><span className="badge">{secret.kind}</span></td>
              <td className="mono small">{`secret://${secret.name}`}</td>
              <td>
                <button className="ghost" onClick={() => void remove(secret.name)}>
                  Delete
                </button>
              </td>
            </tr>
          ))}
          {props.secrets.length === 0 ? (
            <tr>
              <td colSpan={4} className="muted">
                No secrets yet.
              </td>
            </tr>
          ) : null}
        </tbody>
      </table>

      <div className="card">
        <h3>Add secret</h3>
        <div className="grid-2">
          <label>
            Name
            <input value={name} onChange={(event) => setName(event.target.value)} placeholder="gcp-bigquery" />
          </label>
          <label>
            Type
            <select value={kind} onChange={(event) => setKind(event.target.value as SecretKind)}>
              <option value="string">string</option>
              <option value="number">number</option>
              <option value="json">json</option>
            </select>
          </label>
        </div>
        <label>
          Value
          <textarea
            rows={5}
            value={value}
            onChange={(event) => setValue(event.target.value)}
            placeholder={
              kind === "json"
                ? "Paste a JSON object or array"
                : kind === "number"
                  ? "Paste a numeric value"
                  : "Paste a password, token, URL, or other secret"
            }
            autoComplete="off"
            spellCheck={false}
          />
        </label>
        <p className="muted small">
          Select a secret from any configuration field that supports it, or enter <code>secret://name</code> directly.
        </p>
        <button className="primary" disabled={busy || !name || !value} onClick={() => void create()}>
          Save secret
        </button>
      </div>
    </section>
  );
}

function Endpoints(props: {
  kind: "sources" | "destinations";
  connectors: ConnectorSpec[];
  rows: Array<SourceRow | DestinationRow>;
  secrets: SecretInfo[];
  onOpenSecrets: () => void;
  onChanged: () => Promise<void>;
  onError: (message: string) => void;
}) {
  const [name, setName] = useState("");
  const [connector, setConnector] = useState(props.connectors[0]?.name ?? "");
  const [values, setValues] = useState<Record<string, unknown>>(() =>
    defaultFormValues(props.connectors[0]?.connectionSpecification ?? {}),
  );
  const [editing, setEditing] = useState<SourceRow | DestinationRow | null>(null);
  const [formRequested, setFormRequested] = useState(false);
  const [emptyDismissed, setEmptyDismissed] = useState(false);
  const [testResult, setTestResult] = useState<CertifyResult | null>(null);
  const [busy, setBusy] = useState(false);
  const [testing, setTesting] = useState(false);
  const formOpen = formRequested || (props.rows.length === 0 && !emptyDismissed);
  const selected = props.connectors.find((item) => item.name === connector);
  const schema = selected?.connectionSpecification ?? { type: "object", properties: {} };
  const singular = props.kind === "sources" ? "source" : "destination";

  useEffect(() => {
    const first = props.connectors[0];
    setEditing(null);
    setName("");
    setConnector(first?.name ?? "");
    setValues(defaultFormValues(first?.connectionSpecification ?? {}));
    setTestResult(null);
    setFormRequested(false);
    setEmptyDismissed(false);
  }, [props.kind]);

  useEffect(() => {
    if (props.rows.length > 0) setEmptyDismissed(false);
  }, [props.rows.length]);

  useEffect(() => {
    if (editing) return;
    if (props.connectors.some((item) => item.name === connector)) return;
    const first = props.connectors[0];
    if (!first) return;
    setConnector(first.name);
    setValues(defaultFormValues(first.connectionSpecification));
  }, [props.connectors, connector, editing]);

  useEffect(() => {
    setTestResult(null);
  }, [name, connector, values]);

  const openCreate = () => {
    const first = props.connectors[0];
    setEditing(null);
    setName("");
    setConnector(first?.name ?? "");
    setValues(defaultFormValues(first?.connectionSpecification ?? {}));
    setTestResult(null);
    setFormRequested(true);
    setEmptyDismissed(false);
  };

  const openEdit = (row: SourceRow | DestinationRow) => {
    const item = props.connectors.find((candidate) => candidate.name === row.connector);
    setEditing(row);
    setName(row.name);
    setConnector(row.connector);
    setValues(formValuesFromConfig(item?.connectionSpecification ?? {}, row.config));
    setTestResult(null);
    setFormRequested(true);
    setEmptyDismissed(false);
  };

  const closeForm = () => {
    setFormRequested(false);
    setEditing(null);
    setTestResult(null);
    setEmptyDismissed(true);
  };

  const check = async () => {
    setTesting(true);
    try {
      if (!connector) throw new Error("select a connector first");
      const parsed = configFromForm(schema, values);
      if (Object.keys(parsed).length === 0) throw new Error("configure at least one field");
      const result = await api<CertifyResult>(`/connectors/${encodeURIComponent(connector)}/check`, {
        method: "POST",
        body: JSON.stringify({ config: parsed }),
      });
      setTestResult(result);
    } catch (caught) {
      setTestResult({
        name: connector,
        ok: false,
        checks: [{ name: "config", ok: false, detail: caught instanceof Error ? caught.message : String(caught) }],
      });
    } finally {
      setTesting(false);
    }
  };

  const submit = async () => {
    setBusy(true);
    try {
      const parsed = configFromForm(schema, values);
      if (Object.keys(parsed).length === 0) throw new Error("configure at least one field");
      const response = await api<{ source?: SourceRow; destination?: DestinationRow }>(
        editing ? `/${props.kind}/${editing.id}` : `/${props.kind}`,
        {
          method: editing ? "PUT" : "POST",
          body: JSON.stringify({ name, connector, config: parsed, check: true }),
        },
      );
      const saved = response.source ?? response.destination;
      await props.onChanged();
      if (saved && saved.last_check_ok === false) {
        setEditing(saved);
        setTestResult({
          name: saved.connector,
          ok: false,
          checks: [
            {
              name: "check",
              ok: false,
              detail: saved.last_check_message ?? "connection check failed",
            },
          ],
        });
        return;
      }
      setFormRequested(false);
      setEditing(null);
      setTestResult(null);
      setEmptyDismissed(false);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  const remove = async (id: string) => {
    try {
      await api(`/${props.kind}/${id}`, { method: "DELETE" });
      setEmptyDismissed(false);
      if (editing?.id === id) {
        setEditing(null);
        setFormRequested(false);
      }
      await props.onChanged();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    }
  };

  const checkBadge = (row: SourceRow | DestinationRow) => {
    if (row.last_check_ok === true) {
      return <Badge status="succeeded" label="working" title={row.last_check_message ?? "last check succeeded"} />;
    }
    if (row.last_check_ok === false) {
      return <Badge status="failed" label="failed" title={row.last_check_message ?? "last check failed"} />;
    }
    return <Badge status="pending" label="not tested" title="Test the connection to verify it" />;
  };

  return (
    <section>
      {!formOpen ? (
        <>
          <div className="section-head">
            <h2>{props.kind === "sources" ? "Sources" : "Destinations"}</h2>
            <div className="section-actions">
              <button className="ghost" onClick={props.onOpenSecrets}>
                Manage secrets
              </button>
              <button className="primary" onClick={openCreate}>
                Add {singular}
              </button>
            </div>
          </div>
          <table>
            <thead>
              <tr>
                <th>Name</th>
                <th>Connector</th>
                <th>Connection</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {props.rows.map((row) => (
                <tr key={row.id}>
                  <td>{row.name}</td>
                  <td>{connectorLabel(row.connector)}</td>
                  <td>{checkBadge(row)}</td>
                  <td>
                    <div className="row-actions">
                      <button
                        type="button"
                        className="icon-button"
                        title={`Edit ${row.name}`}
                        aria-label={`Edit ${row.name}`}
                        onClick={() => openEdit(row)}
                      >
                        <PencilIcon />
                      </button>
                      <button
                        type="button"
                        className="icon-button danger"
                        title={`Delete ${row.name}`}
                        aria-label={`Delete ${row.name}`}
                        onClick={() => void remove(row.id)}
                      >
                        <TrashIcon />
                      </button>
                    </div>
                  </td>
                </tr>
              ))}
              {props.rows.length === 0 ? (
                <tr>
                  <td colSpan={4} className="muted">
                    No {props.kind} yet.
                  </td>
                </tr>
              ) : null}
            </tbody>
          </table>
        </>
      ) : null}

      {formOpen ? (
        <>
          <div className="section-head">
            <h2>{editing ? `Edit ${singular}` : `Add ${singular}`}</h2>
            <button type="button" className="ghost" onClick={closeForm}>
              Back to {props.kind}
            </button>
          </div>
          <div className="card">
          {editing?.last_check_message ? <p className="muted small">{editing.last_check_message}</p> : null}
          <div className="grid-2">
            <label>
              Name
              <input value={name} onChange={(event) => setName(event.target.value)} />
            </label>
            <label>
              Connector
              <select
                value={connector}
                onChange={(event) => {
                  const next = props.connectors.find((item) => item.name === event.target.value);
                  setConnector(event.target.value);
                  setValues(defaultFormValues(next?.connectionSpecification ?? {}));
                }}
              >
                {props.connectors.map((item) => (
                  <option key={item.name} value={item.name}>
                    {connectorLabel(item.name)}
                  </option>
                ))}
              </select>
            </label>
          </div>
          {selected?.description ? <p className="muted small">{selected.description}</p> : null}
          <DynamicConfigForm
            schema={schema}
            values={values}
            secrets={props.secrets}
            onChange={setValues}
          />
          <p className="muted small">
            Reference a saved secret by selecting it under a field; it is submitted as <code>secret://name</code>.
          </p>
          <div className="row">
            <button type="button" disabled={busy || testing || !connector} onClick={() => void check()}>
              {testing ? "Testing…" : "Test connection"}
            </button>
            <button
              type="button"
              className="primary"
              disabled={busy || testing || !name || !connector}
              onClick={() => void submit()}
            >
              {editing ? "Save changes" : `Create ${singular}`}
            </button>
          </div>
          {testResult ? (
            <div className={`test-result ${testResult.ok ? "ok" : "failed"}`}>
              <strong>{testResult.ok ? "Connection working" : "Connection failed"}</strong>
              <ul className="check-list">
                {testResult.checks.map((item) => (
                  <li key={item.name} className={item.ok ? "muted" : "error"}>
                    {item.name}: {item.detail}
                  </li>
                ))}
              </ul>
            </div>
          ) : null}
          </div>
        </>
      ) : null}
    </section>
  );
}

function JobLogs({ jobId }: { jobId: string }) {
  const [lines, setLines] = useState<LogLine[]>([]);
  const [status, setStatus] = useState("");
  const bottom = useRef<HTMLDivElement>(null);

  useEffect(() => {
    setLines([]);
    setStatus("");
    let after = 0;
    let stopped = false;
    let timer: ReturnType<typeof setInterval> | undefined;

    const tick = async () => {
      try {
        const [logResponse, jobResponse] = await Promise.all([
          api<{ logs: LogLine[] }>(`/jobs/${jobId}/logs?after=${after}&limit=500`),
          api<{ job: Job }>(`/jobs/${jobId}`),
        ]);
        if (stopped) return;
        if (logResponse.logs.length > 0) {
          after = logResponse.logs[logResponse.logs.length - 1]!.id;
          setLines((previous) => [...previous, ...logResponse.logs]);
        }
        setStatus(jobResponse.job.status);
        if (["succeeded", "failed", "cancelled"].includes(jobResponse.job.status) && logResponse.logs.length === 0) {
          clearInterval(timer);
        }
      } catch {
        // transient
      }
    };
    void tick();
    timer = setInterval(() => void tick(), 1000);
    return () => {
      stopped = true;
      clearInterval(timer);
    };
  }, [jobId]);

  useEffect(() => {
    bottom.current?.scrollIntoView({ block: "end" });
  }, [lines]);

  return (
    <div>
      <div className="section-head">
        <h2>
          Logs <Badge status={status || "pending"} />
        </h2>
        <span className="muted mono small">{jobId}</span>
      </div>
      <pre className="logs">
        {lines.map((line) => (
          <div key={line.id}>
            <span className="muted">{new Date(line.ts).toLocaleTimeString()}</span>{" "}
            <span className={`level-${line.level}`}>{line.level}</span> {line.message}
          </div>
        ))}
        {lines.length === 0 ? <span className="muted">Waiting for logs…</span> : null}
        <div ref={bottom} />
      </pre>
    </div>
  );
}

function ScheduleEditor(props: { value: Schedule; onChange: (value: Schedule) => void }) {
  const { value, onChange } = props;
  return (
    <div className="grid-3">
      <label>
        Schedule
        <select
          value={value.type}
          onChange={(event) => {
            const mode = event.target.value;
            if (mode === "manual") onChange({ type: "manual" });
            else if (mode === "interval") onChange({ type: "interval", minutes: 15 });
            else onChange({ type: "cron", expression: "*/15 * * * *", timezone: "UTC" });
          }}
        >
          <option value="manual">manual</option>
          <option value="interval">interval</option>
          <option value="cron">cron</option>
        </select>
      </label>
      {value.type === "interval" ? (
        <label>
          Every (minutes)
          <input
            type="number"
            min={1}
            value={value.minutes}
            onChange={(event) => onChange({ type: "interval", minutes: Math.max(1, Number(event.target.value) || 1) })}
          />
        </label>
      ) : null}
      {value.type === "cron" ? (
        <>
          <label>
            Cron expression
            <input
              value={value.expression}
              onChange={(event) => onChange({ type: "cron", expression: event.target.value, timezone: value.timezone })}
            />
          </label>
          <label>
            Timezone
            <input
              value={value.timezone}
              onChange={(event) => onChange({ type: "cron", expression: value.expression, timezone: event.target.value })}
            />
          </label>
        </>
      ) : null}
    </div>
  );
}

function ConnectionDetail(props: {
  id: string;
  onClose: () => void;
  onChanged: () => Promise<void>;
  onError: (message: string) => void;
}) {
  const { id, onClose, onChanged, onError } = props;
  const [bundle, setBundle] = useState<ConnectionBundle | null>(null);
  const [evaluation, setEvaluation] = useState<SchemaEvaluation | null>(null);
  const [busy, setBusy] = useState(false);
  const [status, setStatus] = useState<"active" | "paused">("active");
  const [policy, setPolicy] = useState<ConnectionDetailRow["schema_policy"]>("manual");
  const [schedule, setSchedule] = useState<Schedule>({ type: "manual" });
  const [autoBackfill, setAutoBackfill] = useState(false);

  const load = useCallback(async () => {
    const next = await api<ConnectionBundle>(`/connections/${id}`);
    setBundle(next);
    setStatus(next.connection.status);
    setPolicy(next.connection.schema_policy);
    setSchedule(next.connection.schedule);
    setAutoBackfill(next.connection.auto_backfill);
  }, [id]);

  useEffect(() => {
    setEvaluation(null);
    void load().catch((caught) => onError(caught instanceof Error ? caught.message : String(caught)));
  }, [load, onError]);

  const fail = (caught: unknown) => onError(caught instanceof Error ? caught.message : String(caught));

  const saveSettings = async () => {
    setBusy(true);
    try {
      await api(`/connections/${id}`, {
        method: "PATCH",
        body: JSON.stringify({ status, schemaPolicy: policy, schedule, autoBackfill }),
      });
      await load();
      await onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      setBusy(false);
    }
  };

  const refreshSchema = async () => {
    setBusy(true);
    try {
      const result = await api<SchemaEvaluation>(`/connections/${id}/discover`, { method: "POST" });
      setEvaluation(result);
      await load();
      await onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      setBusy(false);
    }
  };

  const applySchema = async () => {
    setBusy(true);
    try {
      await api(`/connections/${id}/schema/apply`, {
        method: "POST",
        body: JSON.stringify({ includeNewStreams: false }),
      });
      setEvaluation(null);
      await load();
      await onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      setBusy(false);
    }
  };

  if (!bundle) {
    return (
      <section>
        <div className="section-head">
          <h2>Connection</h2>
          <button type="button" className="ghost" onClick={onClose}>
            Back to connections
          </button>
        </div>
        <div className="card">
          <p className="muted">Loading connection…</p>
        </div>
      </section>
    );
  }

  return (
    <div className="card detail">
      <div className="section-head">
        <h3>
          {bundle.connection.name} <Badge status={bundle.connection.status} />
        </h3>
        <div className="section-actions">
          <span className="muted small">
            {bundle.source.name} → {bundle.destination.name}
            {bundle.connection.next_run_at
              ? ` · next run ${new Date(bundle.connection.next_run_at).toLocaleString()}`
              : " · manual schedule"}
          </span>
          <button type="button" className="ghost" onClick={onClose}>
            Back to connections
          </button>
        </div>
      </div>

      <div className="grid-3">
        <label>
          Status
          <select value={status} onChange={(event) => setStatus(event.target.value as "active" | "paused")}>
            <option value="active">active</option>
            <option value="paused">paused</option>
          </select>
        </label>
        <label>
          Schema policy
          <select
            value={policy}
            onChange={(event) => setPolicy(event.target.value as ConnectionDetailRow["schema_policy"])}
          >
            <option value="manual">manual approval</option>
            <option value="propagate_fields">propagate field changes</option>
            <option value="propagate_all">propagate fields and streams</option>
            <option value="pause">pause on any change</option>
          </select>
        </label>
        <label className="checkbox">
          <input
            type="checkbox"
            checked={autoBackfill}
            onChange={(event) => setAutoBackfill(event.target.checked)}
          />
          backfill new columns
        </label>
      </div>
      <ScheduleEditor value={schedule} onChange={setSchedule} />
      <div className="row">
        <button className="primary" disabled={busy} onClick={() => void saveSettings()}>
          Save settings
        </button>
        <button disabled={busy} onClick={() => void refreshSchema()}>
          Refresh schema
        </button>
        {bundle.connection.pending_catalog ? (
          <button className="primary" disabled={busy} onClick={() => void applySchema()}>
            Apply pending changes
          </button>
        ) : null}
      </div>

      {evaluation ? (
        <div className="diff">
          <div className="row">
            <strong>Schema check:</strong> <Badge status={evaluation.status} />
            <span className="muted small">
              {evaluation.diff.changes.length} changes
              {evaluation.diff.breaking ? " (breaking)" : ""}
            </span>
            {evaluation.status === "pending" || evaluation.status === "paused" ? (
              <button disabled={busy} onClick={() => void applySchema()}>
                Apply
              </button>
            ) : null}
          </div>
          {evaluation.diff.changes.length > 0 ? (
            <table>
              <thead>
                <tr>
                  <th>Change</th>
                  <th>Stream</th>
                  <th>Field</th>
                  <th>Breaking</th>
                </tr>
              </thead>
              <tbody>
                {evaluation.diff.changes.map((change, index) => (
                  <tr key={`${change.kind}-${change.stream}-${change.field ?? index}`}>
                    <td>{change.kind}</td>
                    <td>{change.stream}</td>
                    <td>{change.field ?? ""}</td>
                    <td>{change.breaking ? "yes" : "no"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          ) : (
            <p className="muted small">Schema is up to date.</p>
          )}
          {evaluation.status === "paused" ? (
            <p className="error small">
              The connection is paused. Apply the schema, fix the stream cursor/primary key if needed, then set it active.
            </p>
          ) : null}
        </div>
      ) : null}

      <table>
        <thead>
          <tr>
            <th>On</th>
            <th>Stream</th>
            <th>Read</th>
            <th>Write</th>
            <th>Cursor</th>
            <th>Primary key</th>
            <th>Fields</th>
            <th>Hashed fields</th>
            <th>Delete mode</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {bundle.streams.map((row) => (
            <StreamEditorRow
              key={`${row.namespace}.${row.stream}`}
              connectionId={id}
              row={row}
              onSaved={async () => {
                await load();
                await onChanged();
              }}
              onError={onError}
            />
          ))}
        </tbody>
      </table>
      <ModeGuide includeDelete />
    </div>
  );
}

function StreamEditorRow(props: {
  connectionId: string;
  row: StreamConfigRow;
  onSaved: () => Promise<void>;
  onError: (message: string) => void;
}) {
  const { row } = props;
  const fields = Object.keys(row.schema.properties ?? {});
  const [selected, setSelected] = useState(row.selected);
  const [read, setRead] = useState(row.read_mode);
  const [write, setWrite] = useState(row.write_mode);
  const [cursor, setCursor] = useState(row.cursor_field ?? "");
  const [pk, setPk] = useState(row.primary_keys.join(","));
  const [fieldsSelected, setFieldsSelected] = useState(row.selected_fields?.join(",") ?? "");
  const [hashedFields, setHashedFields] = useState(row.hashed_fields.join(","));
  const [deleteMode, setDeleteMode] = useState(row.delete_mode);
  const [busy, setBusy] = useState(false);

  const save = async () => {
    setBusy(true);
    try {
      await api(`/connections/${props.connectionId}/streams/${row.namespace}/${row.stream}`, {
        method: "PATCH",
        body: JSON.stringify({
          selected,
          read,
          write,
          cursor: cursor || null,
          primaryKeys: pk.split(",").map((field) => field.trim()).filter(Boolean),
          selectedFields: fieldsSelected.trim()
            ? fieldsSelected.split(",").map((field) => field.trim()).filter(Boolean)
            : null,
          hashedFields: hashedFields
            .split(",")
            .map((field) => field.trim())
            .filter(Boolean),
          deleteMode,
        }),
      });
      await props.onSaved();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  return (
    <tr>
      <td>
        <input type="checkbox" checked={selected} onChange={(event) => setSelected(event.target.checked)} />
      </td>
      <td>
        {row.namespace}.{row.stream}
      </td>
      <td>
        <select value={read} onChange={(event) => setRead(event.target.value as StreamConfigRow["read_mode"])}>
          {READ_MODES.map((mode) => (
            <option key={mode.value} value={mode.value}>
              {mode.label}
            </option>
          ))}
        </select>
      </td>
      <td>
        <select value={write} onChange={(event) => setWrite(event.target.value as StreamConfigRow["write_mode"])}>
          {WRITE_MODES.map((mode) => (
            <option key={mode.value} value={mode.value}>
              {mode.label}
            </option>
          ))}
        </select>
      </td>
      <td>
        <select value={cursor} onChange={(event) => setCursor(event.target.value)}>
          <option value="">None</option>
          {fields.map((field) => (
            <option key={field} value={field}>
              {field}
            </option>
          ))}
        </select>
      </td>
      <td>
        <input value={pk} onChange={(event) => setPk(event.target.value)} />
      </td>
      <td>
        <input
          value={fieldsSelected}
          placeholder="all"
          onChange={(event) => setFieldsSelected(event.target.value)}
        />
      </td>
      <td>
        <input
          value={hashedFields}
          placeholder="none"
          onChange={(event) => setHashedFields(event.target.value)}
        />
      </td>
      <td>
        <select
          value={deleteMode}
          onChange={(event) => setDeleteMode(event.target.value as StreamConfigRow["delete_mode"])}
        >
          {DELETE_MODES.map((mode) => (
            <option key={mode.value} value={mode.value}>
              {mode.label}
            </option>
          ))}
        </select>
      </td>
      <td>
        <button disabled={busy} onClick={() => void save()}>
          Save
        </button>
      </td>
    </tr>
  );
}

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

function Connectors(props: {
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

  const remove = async () => {
    if (!selected) return;
    setBusy(true);
    try {
      await api(`/connectors/${encodeURIComponent(selected)}`, { method: "DELETE" });
      setSelected(null);
      setManifest(SAMPLE_MANIFEST);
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
          <h2>Connectors</h2>
          <div className="segmented">
            <button
              className={actorType === "source" ? "active" : ""}
              onClick={() => {
                setActorType("source");
                setSelected(null);
                setResult(null);
              }}
            >
              Sources
            </button>
            <button
              className={actorType === "destination" ? "active" : ""}
              onClick={() => {
                setActorType("destination");
                setSelected(null);
                setResult(null);
              }}
            >
              Destinations
            </button>
          </div>
        </div>
        <table>
          <thead>
            <tr>
              <th>Name</th>
              <th>Version</th>
              <th>Support</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {visible.map((connector) => (
              <tr
                key={connector.name}
                className={connector.name === selected ? "selected" : ""}
                onClick={() => void loadConnector(connector.name)}
              >
                <td>
                  {connectorLabel(connector.name)}
                  <div className="muted small">{connector.description ?? ""}</div>
                </td>
                <td>{connector.version}</td>
                <td>
                  <Badge status={connector.supportLevel ?? "certified"} />
                </td>
                <td>
                  {connector.supportLevel === "custom" ? (
                    <button
                      className="ghost"
                      onClick={(event) => {
                        event.stopPropagation();
                        setSelected(connector.name);
                        void remove();
                      }}
                    >
                      Delete
                    </button>
                  ) : null}
                </td>
              </tr>
            ))}
            {visible.length === 0 ? (
              <tr>
                <td colSpan={4} className="muted">
                  No {actorType} connectors.
                </td>
              </tr>
            ) : null}
          </tbody>
        </table>
      </div>

      <div className="builder">
        <div className="section-head">
          <h3>Manifest</h3>
          {message ? <span className="muted small">{message}</span> : null}
        </div>
        <textarea
          className="manifest-editor"
          value={manifest}
          onChange={(event) => setManifest(event.target.value)}
          spellCheck={false}
        />
        <div className="row">
          <label className="checkbox">
            <input type="checkbox" checked={force} onChange={(event) => setForce(event.target.checked)} />
            force breaking / same-version update
          </label>
          <button disabled={busy} onClick={() => void save()}>
            Save connector
          </button>
          <button disabled={busy || !selected} onClick={() => void test()}>
            Test
          </button>
          <button disabled={busy || !selected} className="ghost" onClick={() => void remove()}>
            Delete
          </button>
        </div>

        <h3>Test config</h3>
        <textarea rows={5} value={config} onChange={(event) => setConfig(event.target.value)} spellCheck={false} />
        {result ? (
          <div className="diff">
            <div className="row">
              <strong>Certification:</strong> <Badge status={result.ok ? "succeeded" : "failed"} />
            </div>
            <table>
              <thead>
                <tr>
                  <th>Check</th>
                  <th>Result</th>
                  <th>Detail</th>
                </tr>
              </thead>
              <tbody>
                {result.checks.map((check) => (
                  <tr key={check.name}>
                    <td>{check.name}</td>
                    <td>{check.ok ? "pass" : "fail"}</td>
                    <td className="muted small">{check.detail}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : null}
      </div>
    </section>
  );
}
