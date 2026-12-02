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
  ConnectorSpec,
  DestinationRow,
  Job,
  LogLine,
  SourceRow,
  StreamSchema,
} from "./api.ts";
import { Unauthorized, api, getToken, setToken } from "./api.ts";

type Tab = "connections" | "sources" | "destinations" | "connectors" | "jobs";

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

function Badge({ status }: { status: string }) {
  return <span className={`badge badge-${status}`}>{status}</span>;
}

export function App() {
  const [authed, setAuthed] = useState(false);
  const [token, setTokenValue] = useState(getToken());
  const [tab, setTab] = useState<Tab>("connections");
  const [sources, setSources] = useState<SourceRow[]>([]);
  const [destinations, setDestinations] = useState<DestinationRow[]>([]);
  const [connections, setConnections] = useState<ConnectionSummary[]>([]);
  const [connectors, setConnectors] = useState<ConnectorSpec[]>([]);
  const [jobs, setJobs] = useState<Job[]>([]);
  const [activeJob, setActiveJob] = useState<string | null>(null);
  const [selectedConnection, setSelectedConnection] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [showNew, setShowNew] = useState(false);

  const load = useCallback(async () => {
    const [sourceResponse, destinationResponse, connectionResponse, connectorResponse, jobResponse] =
      await Promise.all([
        api<{ sources: SourceRow[] }>("/sources"),
        api<{ destinations: DestinationRow[] }>("/destinations"),
        api<{ connections: ConnectionSummary[] }>("/connections"),
        api<{ connectors: ConnectorSpec[] }>("/connectors"),
        api<{ jobs: Job[] }>("/jobs?limit=50"),
      ]);
    setSources(sourceResponse.sources);
    setDestinations(destinationResponse.destinations);
    setConnections(connectionResponse.connections);
    setConnectors(connectorResponse.connectors);
    setJobs(jobResponse.jobs);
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
            <button type="submit">Connect</button>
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
          {(["connections", "sources", "destinations", "connectors", "jobs"] as Tab[]).map((name) => (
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
          <section>
            <div className="section-head">
              <h2>Connections</h2>
              <button onClick={() => setShowNew((value) => !value)}>{showNew ? "Cancel" : "New connection"}</button>
            </div>
            {showNew ? (
              <NewConnection
                sources={sources}
                destinations={destinations}
                onCreated={async () => {
                  setShowNew(false);
                  await load();
                }}
                onError={setError}
              />
            ) : null}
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
                  <tr
                    key={connection.id}
                    className={connection.id === selectedConnection ? "selected" : ""}
                    onClick={() => setSelectedConnection(connection.id)}
                  >
                    <td>{connection.name}</td>
                    <td>{connection.source_name}</td>
                    <td>{connection.destination_name}</td>
                    <td>{connection.stream_count}</td>
                    <td>{connection.status}</td>
                    <td>
                      <button
                        onClick={(event) => {
                          event.stopPropagation();
                          void runSync(connection);
                        }}
                      >
                        Run sync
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
            {selectedConnection ? (
              <ConnectionDetail id={selectedConnection} onChanged={load} onError={setError} />
            ) : null}
          </section>
        ) : null}

        {tab === "connectors" ? (
          <Connectors connectors={connectors} onChanged={load} onError={setError} />
        ) : null}

        {tab === "sources" || tab === "destinations" ? (
          <Endpoints
            kind={tab}
            connectors={connectors.filter((connector) => connector.actorType === (tab === "sources" ? "source" : "destination"))}
            rows={tab === "sources" ? sources : destinations}
            onChanged={load}
            onError={setError}
          />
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
                {source.name} ({source.connector})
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
                {destination.name} ({destination.connector})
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
        <button disabled={busy || selected === 0} onClick={() => void submit()}>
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
                        {mode}
                      </option>
                    ))}
                  </select>
                </td>
                <td>
                  <select value={choice.write} onChange={(event) => update(key, { write: event.target.value })}>
                    {["append", "overwrite", "append_deduped", "overwrite_deduped"].map((mode) => (
                      <option key={mode} value={mode}>
                        {mode}
                      </option>
                    ))}
                  </select>
                </td>
                <td>
                  <select value={choice.cursor} onChange={(event) => update(key, { cursor: event.target.value })}>
                    <option value="">none</option>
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
  );
}

function Endpoints(props: {
  kind: "sources" | "destinations";
  connectors: ConnectorSpec[];
  rows: Array<SourceRow | DestinationRow>;
  onChanged: () => Promise<void>;
  onError: (message: string) => void;
}) {
  const [name, setName] = useState("");
  const [connector, setConnector] = useState(props.connectors[0]?.name ?? "");
  const [config, setConfig] = useState('{\n  "url": "postgres://user:pass@localhost:5432/db",\n  "schemas": ["public"]\n}');
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    setConnector(props.connectors[0]?.name ?? "");
  }, [props.connectors]);

  const submit = async () => {
    setBusy(true);
    try {
      const parsed = JSON.parse(config) as Record<string, unknown>;
      await api(`/${props.kind}`, {
        method: "POST",
        body: JSON.stringify({ name, connector, config: parsed }),
      });
      setName("");
      await props.onChanged();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  const remove = async (id: string) => {
    try {
      await api(`/${props.kind}/${id}`, { method: "DELETE" });
      await props.onChanged();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    }
  };

  return (
    <section>
      <div className="section-head">
        <h2>{props.kind === "sources" ? "Sources" : "Destinations"}</h2>
      </div>
      <table>
        <thead>
          <tr>
            <th>Name</th>
            <th>Connector</th>
            <th>Config</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {props.rows.map((row) => (
            <tr key={row.id}>
              <td>{row.name}</td>
              <td>{row.connector}</td>
              <td className="mono small">{JSON.stringify(row.config)}</td>
              <td>
                <button className="ghost" onClick={() => void remove(row.id)}>
                  Delete
                </button>
              </td>
            </tr>
          ))}
          {props.rows.length === 0 ? (
            <tr>
              <td colSpan={4} className="muted">
                None yet.
              </td>
            </tr>
          ) : null}
        </tbody>
      </table>

      <div className="card">
        <h3>Add {props.kind === "sources" ? "source" : "destination"}</h3>
        <div className="grid-2">
          <label>
            Name
            <input value={name} onChange={(event) => setName(event.target.value)} />
          </label>
          <label>
            Connector
            <select value={connector} onChange={(event) => setConnector(event.target.value)}>
              {props.connectors.map((item) => (
                <option key={item.name} value={item.name}>
                  {item.name}
                </option>
              ))}
            </select>
          </label>
        </div>
        <label>
          Config JSON
          <textarea rows={6} value={config} onChange={(event) => setConfig(event.target.value)} />
        </label>
        <button disabled={busy || !name || !connector} onClick={() => void submit()}>
          Create
        </button>
      </div>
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
  onChanged: () => Promise<void>;
  onError: (message: string) => void;
}) {
  const { id, onChanged, onError } = props;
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

  if (!bundle) return <div className="card"><p className="muted">Loading connection…</p></div>;

  return (
    <div className="card detail">
      <div className="section-head">
        <h3>
          {bundle.connection.name} <Badge status={bundle.connection.status} />
        </h3>
        <span className="muted small">
          {bundle.source.name} → {bundle.destination.name}
          {bundle.connection.next_run_at
            ? ` · next run ${new Date(bundle.connection.next_run_at).toLocaleString()}`
            : " · manual schedule"}
        </span>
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
        <button disabled={busy} onClick={() => void saveSettings()}>
          Save settings
        </button>
        <button disabled={busy} onClick={() => void refreshSchema()}>
          Refresh schema
        </button>
        {bundle.connection.pending_catalog ? (
          <button disabled={busy} onClick={() => void applySchema()}>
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
          <option value="full_refresh">full_refresh</option>
          <option value="incremental">incremental</option>
          <option value="cdc">cdc</option>
        </select>
      </td>
      <td>
        <select value={write} onChange={(event) => setWrite(event.target.value as StreamConfigRow["write_mode"])}>
          <option value="append">append</option>
          <option value="overwrite">overwrite</option>
          <option value="append_deduped">append_deduped</option>
          <option value="overwrite_deduped">overwrite_deduped</option>
        </select>
      </td>
      <td>
        <select value={cursor} onChange={(event) => setCursor(event.target.value)}>
          <option value="">none</option>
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
          <option value="soft">soft</option>
          <option value="hard">hard</option>
          <option value="ignore">ignore</option>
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
  const [result, setResult] = useState<CertifyResult | null>(null);
  const [force, setForce] = useState(false);
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState<string | null>(null);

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
        </div>
        <table>
          <thead>
            <tr>
              <th>Name</th>
              <th>Type</th>
              <th>Version</th>
              <th>Support</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {props.connectors.map((connector) => (
              <tr
                key={connector.name}
                className={connector.name === selected ? "selected" : ""}
                onClick={() => void loadConnector(connector.name)}
              >
                <td>
                  {connector.name}
                  <div className="muted small">{connector.description ?? ""}</div>
                </td>
                <td>{connector.actorType}</td>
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
