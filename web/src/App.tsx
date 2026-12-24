import { Suspense, lazy, useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { ReactNode } from "react";
import type {
  AuthConfig,
  Catalog,
  CertifyResult,
  ConnectionDetailRow,
  ConnectionSummary,
  ConfigSchema,
  ConnectorOption,
  ConnectorSpec,
  DestinationRow,
  Identity,
  Schedule,
  SecretInfo,
  SecretKind,
  SourceRow,
} from "./api.ts";
import { Unauthorized, api, getToken, onUnauthorized, setToken } from "./api.ts";
import {
  SECRET_PREFIX,
  configFromForm,
  connectorLabel,
  defaultFormValues,
  formValuesFromConfig,
  schemaType,
  splitConnectionUrl,
} from "./config-form.ts";
import { RunSyncDialog } from "./components/run-sync-dialog.tsx";
import { Button } from "./components/ui/button.tsx";
import { Input } from "./components/ui/input.tsx";
import { Textarea } from "./components/ui/textarea.tsx";
import { Checkbox } from "./components/ui/checkbox.tsx";
import { MultiSelect } from "./components/multi-select.tsx";
import { Badge as UiBadge } from "./components/ui/badge.tsx";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "./components/ui/table.tsx";
import { Activity, ArrowLeft, Blocks, Cable, Cloud, Database, DatabaseZap, FileText, Globe, KeyRound, ListChecks, Loader2, LogOut, Pencil, Play, PlugZap, Plus, Radio, ScrollText, Search, Shuffle, Target, Trash2, UserRound, Webhook, X } from "lucide-react";
import { SelectField } from "./components/select-field.tsx";
import { Select, SelectContent, SelectItem, SelectTrigger } from "./components/ui/select.tsx";
import { ScheduleEditor } from "./features/shared/schedule-editor.tsx";
import { StatusBadge } from "./features/shared/status-badge.tsx";
import { StreamPicker } from "./features/shared/stream-picker.tsx";
import {
  defaultStreamChoice,
  keyOf,
  streamSelectionFor,
  validateStreamChoice,
  type StreamChoice,
} from "./features/shared/stream-selection.ts";
import { hashFromRoute, routeFromHash, type Tab } from "./routing.ts";

const ConnectionDetail = lazy(() => import("./features/connections/connection-detail.tsx"));
const JobsView = lazy(() => import("./features/jobs/jobs-view.tsx"));
const JobLogs = lazy(() => import("./features/jobs/job-logs.tsx"));
const TriggersView = lazy(() => import("./features/triggers/triggers-view.tsx"));
const TransformationsView = lazy(() => import("./features/transformations/transformations-view.tsx"));
const Connectors = lazy(() => import("./features/connectors/connectors-view.tsx"));
const AuditLog = lazy(() => import("./features/audit/audit-view.tsx"));

const SCHEDULE_TYPE_LABELS: Record<Schedule["type"], string> = {
  manual: "Manual",
  interval: "Interval",
  cron: "Cron",
};


function connectorIcon(name: string) {
  const base = name.replace(/^(source|destination)-/, "");
  if (base === "postgres-cdc" || base === "mysql-cdc") return Activity;
  if (base === "postgres" || base === "mysql") return Database;
  if (base === "bigquery") return Cloud;
  if (base === "http") return Globe;
  if (base === "singer") return Radio;
  if (base === "typeform") return FileText;
  return Blocks;
}

const CONNECTOR_ORDER: Record<string, number> = {
  "source-postgres": 0,
  "source-postgres-cdc": 1,
  "source-mysql": 2,
  "source-mysql-cdc": 3,
  "source-bigquery": 4,
  "source-http": 5,
  "source-singer": 6,
  "source-typeform": 7,
  "destination-postgres": 0,
  "destination-mysql": 1,
  "destination-bigquery": 2,
};

function orderConnectors(connectors: ConnectorSpec[]): ConnectorSpec[] {
  return [...connectors].sort(
    (left, right) => (CONNECTOR_ORDER[left.name] ?? 100) - (CONNECTOR_ORDER[right.name] ?? 100),
  );
}

function ConnectorPicker(props: {
  connectors: ConnectorSpec[];
  value: string;
  onChange: (value: string) => void;
}) {
  if (props.connectors.length === 0) {
    return <p className="muted small">No connectors are available for this role.</p>;
  }
  return (
    <div className="connector-picker" role="radiogroup" aria-label="Connector">
      {props.connectors.map((item) => {
        const Icon = connectorIcon(item.name);
        const selected = item.name === props.value;
        return (
          <button
            key={item.name}
            type="button"
            role="radio"
            aria-checked={selected}
            className={selected ? "connector-option selected" : "connector-option"}
            onClick={() => props.onChange(item.name)}
          >
            <Icon className="h-5 w-5" />
            <span className="connector-option-label">{connectorLabel(item.name)}</span>
            {item.supportLevel && item.supportLevel !== "certified" ? (
              <span className="connector-option-tag">{item.supportLevel}</span>
            ) : null}
          </button>
        );
      })}
    </div>
  );
}

function routeUrl(hash: string): string {
  return hash === "" ? `${window.location.pathname}${window.location.search}` : hash;
}

function FeatureLoading({ label }: { label: string }) {
  return (
    <div className="card">
      <p className="py-10 text-center text-muted-foreground">{label}</p>
    </div>
  );
}

export function App() {
  const [authed, setAuthed] = useState(false);
  const [authConfig, setAuthConfig] = useState<AuthConfig | null>(null);
  const [authChecked, setAuthChecked] = useState(false);
  const [token, setTokenValue] = useState(getToken());
  const initialRoute = useMemo(() => routeFromHash(window.location.hash), []);
  const [tab, setTab] = useState<Tab>(initialRoute.tab);
  const [sources, setSources] = useState<SourceRow[]>([]);
  const [destinations, setDestinations] = useState<DestinationRow[]>([]);
  const sourcesById = useMemo(() => new Map(sources.map((row) => [row.id, row])), [sources]);
  const destinationsById = useMemo(() => new Map(destinations.map((row) => [row.id, row])), [destinations]);
  const [connections, setConnections] = useState<ConnectionSummary[]>([]);
  const [connectors, setConnectors] = useState<ConnectorSpec[]>([]);
  const [secrets, setSecrets] = useState<SecretInfo[]>([]);
  const [identity, setIdentity] = useState<Identity | null>(null);
  const [activeJob, setActiveJob] = useState<string | null>(null);
  const [runSyncConnection, setRunSyncConnection] = useState<ConnectionSummary | null>(null);
  const [selectedConnection, setSelectedConnection] = useState<string | null>(initialRoute.connection);
  const [error, setError] = useState<string | null>(null);
  const [showNew, setShowNew] = useState(initialRoute.newConnection);
  const firstRouteSync = useRef(true);

  useEffect(() => {
    const apply = () => {
      const route = routeFromHash(window.location.hash);
      const canonical = hashFromRoute(route);
      if (window.location.hash !== canonical) window.history.replaceState(null, "", routeUrl(canonical));
      setTab(route.tab);
      setSelectedConnection(route.connection);
      setShowNew(route.newConnection);
    };
    apply();
    window.addEventListener("hashchange", apply);
    window.addEventListener("popstate", apply);
    return () => {
      window.removeEventListener("hashchange", apply);
      window.removeEventListener("popstate", apply);
    };
  }, []);

  useEffect(() => {
    const next = hashFromRoute({ tab, connection: selectedConnection, newConnection: showNew });
    if (window.location.hash === next) {
      firstRouteSync.current = false;
      return;
    }
    const url = routeUrl(next);
    if (firstRouteSync.current) {
      window.history.replaceState(null, "", url);
      firstRouteSync.current = false;
      return;
    }
    window.history.pushState(null, "", url);
  }, [tab, selectedConnection, showNew]);

  useEffect(() => {
    if (tab !== "dashboard") setActiveJob(null);
  }, [tab]);

  useEffect(() => {
    if (tab !== "connections") {
      setSelectedConnection(null);
      setShowNew(false);
    }
  }, [tab]);

  useEffect(() => {
    if (!activeJob) return;
    const close = (event: KeyboardEvent) => {
      if (event.key === "Escape") setActiveJob(null);
    };
    window.addEventListener("keydown", close);
    return () => window.removeEventListener("keydown", close);
  }, [activeJob]);

  useEffect(() => {
    if (!activeJob) return;
    const body = document.body;
    const root = document.documentElement;
    const previousBodyOverflow = body.style.overflow;
    const previousRootOverflow = root.style.overflow;
    const previousBodyOverscroll = body.style.overscrollBehavior;
    const previousRootOverscroll = root.style.overscrollBehavior;
    body.style.overflow = "hidden";
    root.style.overflow = "hidden";
    body.style.overscrollBehavior = "none";
    root.style.overscrollBehavior = "none";
    return () => {
      body.style.overflow = previousBodyOverflow;
      root.style.overflow = previousRootOverflow;
      body.style.overscrollBehavior = previousBodyOverscroll;
      root.style.overscrollBehavior = previousRootOverscroll;
    };
  }, [activeJob]);

  const load = useCallback(async () => {
    const [
      sourceResponse,
      destinationResponse,
      connectionResponse,
      connectorResponse,
      secretResponse,
      identityResponse,
    ] = await Promise.all([
      api<{ sources: SourceRow[] }>("/sources"),
      api<{ destinations: DestinationRow[] }>("/destinations"),
      api<{ connections: ConnectionSummary[] }>("/connections"),
      api<{ connectors: ConnectorSpec[] }>("/connectors"),
      api<{ secrets: SecretInfo[] }>("/secrets"),
      api<Identity>("/auth/me"),
    ]);
    setSources(sourceResponse.sources);
    setDestinations(destinationResponse.destinations);
    setConnections(connectionResponse.connections);
    setConnectors(connectorResponse.connectors);
    setSecrets(secretResponse.secrets);
    setIdentity(identityResponse);
  }, []);

  useEffect(() => {
    return onUnauthorized(() => {
      setToken("");
      setTokenValue("");
      setAuthed(false);
      setIdentity(null);
      setError((previous) => previous ?? "Your session is no longer valid. Sign in again.");
    });
  }, []);

  const start = useCallback(async () => {
    try {
      await load();
      setAuthed(true);
      setError(null);
    } catch (caught) {
      if (caught instanceof Unauthorized) {
        setAuthed(false);
        setIdentity(null);
        setError("Authentication failed. Check your credentials and try again.");
        return;
      }
      setError(caught instanceof Error ? caught.message : String(caught));
    }
  }, [load]);

  useEffect(() => {
    let cancelled = false;
    void api<AuthConfig>("/auth/config")
      .then((config) => {
        if (cancelled) return;
        setAuthConfig(config);
        setAuthChecked(true);
        if (!config.token_required || getToken()) void start();
      })
      .catch((caught) => {
        if (cancelled) return;
        setAuthChecked(true);
        setError(caught instanceof Error ? caught.message : String(caught));
      });
    return () => {
      cancelled = true;
    };
  }, [start]);

  if (!authChecked) {
    return (
      <div className="gate">
        <div className="gate-card">
          <h1>Gasbyte</h1>
          <p className="py-10 text-center text-muted-foreground">Connecting…</p>
        </div>
      </div>
    );
  }

  if (!authed) {
    if (authConfig?.mode === "proxy" || authConfig?.mode === "none") {
      return (
        <div className="gate">
          <div className="gate-card">
            <h1>Gasbyte</h1>
            <p className="py-10 text-center text-muted-foreground">
              {authConfig.mode === "proxy"
                ? "Authentication is handled by your ingress. Sign in there, then retry."
                : "Authentication is disabled, but the API rejected this request."}
            </p>
            {authConfig.mode === "proxy" && authConfig.identity_header ? (
              <p className="pb-4 text-center text-xs text-muted-foreground">
                Expected identity header: <code>{authConfig.identity_header}</code>
              </p>
            ) : null}
            {error ? <p className="pb-2 text-sm text-destructive">{error}</p> : null}
            <div className="flex justify-center">
              <Button
                variant="secondary"
                onClick={() => {
                  setError(null);
                  void start();
                }}
              >
                Retry
              </Button>
            </div>
          </div>
        </div>
      );
    }
    return (
      <div className="gate">
        <div className="gate-card">
          <h1>Gasbyte</h1>
          <p className="py-10 text-center text-muted-foreground">Paste the API token printed by the API on first start (or set GASBYTE_API_TOKEN).</p>
          <form
            className="flex gap-2"
            onSubmit={(event) => {
              event.preventDefault();
              const nextToken = token.trim();
              if (!nextToken) {
                setError("Enter an API token.");
                return;
              }
              setError(null);
              setToken(nextToken);
              void start();
            }}
          >
            <Input
              type="password"
              value={token}
              onChange={(event) => setTokenValue(event.target.value)}
              placeholder="API token"
              autoFocus
            />
            <Button type="submit">Connect</Button>
          </form>
          {error ? <p className="text-sm text-destructive">{error}</p> : null}
        </div>
      </div>
    );
  }

  const navItems: { name: Tab; label: string; icon: typeof Cable; badge?: string }[] = [
    { name: "dashboard", label: "Dashboard", icon: ListChecks },
    { name: "connections", label: "Connections", icon: Cable },
    { name: "sources", label: "Sources", icon: DatabaseZap },
    { name: "destinations", label: "Destinations", icon: Target },
    { name: "connectors", label: "Connectors", icon: Blocks },
    { name: "transformations", label: "Transformations", icon: Shuffle, badge: "beta" },
    { name: "triggers", label: "Triggers", icon: Webhook },
    { name: "secrets", label: "Secrets", icon: KeyRound },
  ];
  if (identity?.role === "admin") {
    navItems.push({ name: "audit", label: "Audit", icon: ScrollText });
  }

  const actor = identity?.actor ?? "";
  const tokenName = actor.startsWith("token:") ? actor.slice(6) : "";
  const displayName =
    identity?.mode === "proxy"
      ? actor
      : identity?.mode === "none"
        ? "Anonymous"
        : tokenName || (actor === "env-token" ? "Environment token" : "API token");
  const roleName = identity?.role ? `${identity.role.charAt(0).toUpperCase()}${identity.role.slice(1)}` : "";
  const authName =
    identity?.mode === "proxy" ? "Google SSO" : identity?.mode === "none" ? "Open access" : "API token";
  const initials = displayName
    .split(/[\s@._-]+/)
    .filter(Boolean)
    .slice(0, 2)
    .map((part) => part.charAt(0).toUpperCase())
    .join("");

  return (
    <div className="app">
      <header>
        <div className="brand">
          Gasbyte <span className="muted text-xs font-normal">v{__APP_VERSION__}</span>
        </div>
        <nav>
          {navItems.map(({ name, label, icon: Icon, badge }) => (
            <Button
              key={name}
              variant={tab === name ? "default" : "ghost"}
              className={`justify-start nav-tone-${name}`}
              aria-current={tab === name ? "page" : undefined}
              onClick={() => setTab(name)}
            >
              <span className="nav-label">
                <Icon className="nav-icon h-4 w-4" />
                {label}
              </span>
              {badge ? <span className="nav-badge">{badge}</span> : null}
            </Button>
          ))}
        </nav>
        <div className="sidebar-footer">
          {identity ? (
            <div className="user-panel" title={actor}>
              <span className="user-avatar" aria-hidden="true">
                {initials || <UserRound className="h-4 w-4" />}
              </span>
              <span className="user-meta">
                <span className="user-name">{displayName}</span>
                <span className="user-detail">
                  {authName}
                  {roleName ? ` · ${roleName}` : ""}
                </span>
              </span>
            </div>
          ) : null}
          {authConfig?.mode !== "none" && (authConfig?.mode === "token" || authConfig?.sign_out_url) ? (
            <Button
              variant="ghost"
              className="justify-start gap-2"
              onClick={() => {
                setToken("");
                setTokenValue("");
                setAuthed(false);
                setIdentity(null);
                setError(null);
                if (authConfig?.sign_out_url) window.location.assign(authConfig.sign_out_url);
              }}
            >
              <LogOut className="h-4 w-4" />
              Sign out
            </Button>
          ) : null}
        </div>
      </header>

      <main>
        {error ? (
          <div className="error-banner mb-4 flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-sm text-destructive">
            {error}
            <Button variant="ghost" size="sm" onClick={() => setError(null)}>
              Dismiss
            </Button>
          </div>
        ) : null}
        {tab === "connections" ? (
          selectedConnection ? (
            <Suspense fallback={<FeatureLoading label="Loading connection…" />}>
              <ConnectionDetail
                key={selectedConnection}
                id={selectedConnection}
                onClose={() => setSelectedConnection(null)}
                onChanged={load}
                onError={setError}
                canEdit={identity?.role === "admin" || identity?.role === "editor"}
                onOpenTriggers={() => setTab("triggers")}
                secrets={secrets}
              />
            </Suspense>
          ) : showNew ? (
            <section>
              <div className="section-head">
                <div>
                  <h2>New connection</h2>
                  <p className="mt-1 text-sm text-muted-foreground">
                    Choose a source and destination, then select the streams to sync.
                  </p>
                </div>
                <Button type="button" variant="ghost" onClick={() => setShowNew(false)}>
                  <ArrowLeft className="h-4 w-4" />
                  Back to connections
                </Button>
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
                <div>
                  <h2>Connections</h2>
                  <p className="mt-1 text-sm text-muted-foreground">
                    Manage source-to-destination pipelines and their sync schedules.
                  </p>
                </div>
                <Button onClick={() => setShowNew(true)}>
                  <Plus className="h-4 w-4" />
                  New connection
                </Button>
              </div>
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Name</TableHead>
                    <TableHead>Source</TableHead>
                    <TableHead>Destination</TableHead>
                    <TableHead>Streams</TableHead>
                    <TableHead title="Source batch size → destination batch size">Batch size</TableHead>
                    <TableHead>Trigger</TableHead>
                    <TableHead>Next run</TableHead>
                    <TableHead>Last run</TableHead>
                    <TableHead>Status</TableHead>
                    <TableHead />
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {connections.map((connection) => {
                    const source =
                      sourcesById.get(connection.source_id) ??
                      sources.find((row) => row.name === connection.source_name);
                    const destination =
                      destinationsById.get(connection.destination_id) ??
                      destinations.find((row) => row.name === connection.destination_name);
                    const sourceBatch = source ? endpointBatchSize(source, connectors) : "—";
                    const destinationBatch = destination ? endpointBatchSize(destination, connectors) : "—";
                    return (
                    <TableRow
                      key={connection.id}
                      className="cursor-pointer"
                      onClick={() => setSelectedConnection(connection.id)}
                    >
                      <TableCell className="font-medium">{connection.name}</TableCell>
                      <TableCell>{connection.source_name}</TableCell>
                      <TableCell>{connection.destination_name}</TableCell>
                      <TableCell className="tabular-nums">{connection.stream_count}</TableCell>
                      <TableCell className="tabular-nums whitespace-nowrap">
                        <span title="Source batch size">{sourceBatch}</span>
                        <span className="text-muted-foreground"> → </span>
                        <span title="Destination batch size">{destinationBatch}</span>
                      </TableCell>
                      <TableCell>{SCHEDULE_TYPE_LABELS[connection.schedule.type]}</TableCell>
                      <TableCell className="text-muted-foreground">
                        {connection.schedule.type === "manual"
                          ? ""
                          : connection.next_run_at
                            ? new Date(connection.next_run_at).toLocaleString()
                            : "—"}
                      </TableCell>
                      <TableCell className="text-muted-foreground">
                        {connection.last_run_at
                          ? new Date(connection.last_run_at).toLocaleString()
                          : "Not run yet"}
                      </TableCell>
                      <TableCell>
                        <StatusBadge status={connection.status} />
                      </TableCell>
                      <TableCell>
                        <Button
                          size="sm"
                          onClick={(event) => {
                            event.stopPropagation();
                            setRunSyncConnection(connection);
                          }}
                        >
                          <Play className="h-4 w-4" />
                          Run sync
                        </Button>
                      </TableCell>
                    </TableRow>
                    );
                  })}
                  {connections.length === 0 ? (
                    <TableRow>
                      <TableCell colSpan={10} className="py-10 text-center text-muted-foreground">
                        No connections yet.
                      </TableCell>
                    </TableRow>
                  ) : null}
                </TableBody>
              </Table>
            </section>
          )
        ) : null}

        {tab === "connectors" ? (
          <Suspense fallback={<FeatureLoading label="Loading connectors…" />}>
            <Connectors connectors={connectors} onChanged={load} onError={setError} />
          </Suspense>
        ) : null}

        {tab === "sources" || tab === "destinations" ? (
          <Endpoints
            kind={tab}
            connectors={orderConnectors(
              connectors.filter((connector) => connector.actorType === (tab === "sources" ? "source" : "destination")),
            )}
            rows={tab === "sources" ? sources : destinations}
            secrets={secrets}
            onOpenSecrets={() => setTab("secrets")}
            onChanged={load}
            onError={setError}
          />
        ) : null}

        {tab === "transformations" ? (
          <Suspense fallback={<FeatureLoading label="Loading transformations…" />}>
            <TransformationsView
              secrets={secrets}
              canEdit={identity?.role === "admin" || identity?.role === "editor"}
              onError={setError}
            />
          </Suspense>
        ) : null}

        {tab === "triggers" ? (
          <Suspense fallback={<FeatureLoading label="Loading triggers…" />}>
            <TriggersView
              secrets={secrets}
              canEdit={identity?.role === "admin" || identity?.role === "editor"}
              onError={setError}
            />
          </Suspense>
        ) : null}

        {tab === "secrets" ? (
          <Secrets secrets={secrets} canManage={identity?.role === "admin"} onChanged={load} onError={setError} />
        ) : null}

        {tab === "dashboard" ? (
          <Suspense fallback={<FeatureLoading label="Loading dashboard…" />}>
            <JobsView activeJob={activeJob} onSelectJob={setActiveJob} onError={setError} />
          </Suspense>
        ) : null}

        {tab === "audit" ? (
          <Suspense fallback={<FeatureLoading label="Loading audit log…" />}>
            <AuditLog onError={setError} />
          </Suspense>
        ) : null}

        {activeJob ? (
          <div className="fixed inset-0 z-50 overscroll-none">
            <button
              type="button"
              aria-label="Close job logs"
              className="absolute inset-0 bg-foreground/30 backdrop-blur-sm"
              onClick={() => setActiveJob(null)}
            />
            <aside
              role="dialog"
              aria-modal="true"
              aria-label="Job logs"
              className="absolute inset-y-0 right-0 flex w-full max-w-3xl flex-col overscroll-none border-l bg-background shadow-2xl animate-in slide-in-from-right duration-200"
            >
              <div className="flex items-start justify-between border-b px-5 py-4">
                <div>
                  <h2 className="text-lg font-semibold">Job logs</h2>
                  <p className="font-mono text-xs text-muted-foreground">{activeJob}</p>
                </div>
                <Button variant="ghost" size="icon" aria-label="Close logs" onClick={() => setActiveJob(null)}>
                  <X className="h-4 w-4" />
                </Button>
              </div>
              <div className="flex min-h-0 flex-1 flex-col overflow-hidden p-5">
                <Suspense fallback={<FeatureLoading label="Loading job logs…" />}>
                  <JobLogs jobId={activeJob} />
                </Suspense>
              </div>
            </aside>
          </div>
        ) : null}
        {runSyncConnection ? (
          <RunSyncDialog
            connection={runSyncConnection}
            onClose={() => setRunSyncConnection(null)}
            onStarted={(job) => {
              setRunSyncConnection(null);
              setActiveJob(job.id);
              setTab("dashboard");
              setError(null);
            }}
          />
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
        next[keyOf(stream)] = defaultStreamChoice(stream);
      }
      setChoices(next);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  const selected = Object.values(choices).filter((choice) => choice.enabled).length;
  const enabledStreams = (catalog?.streams ?? []).filter((stream) => choices[keyOf(stream)]?.enabled);
  const formErrors = [
    ...(catalog !== null && name.trim() === "" ? ["Name is required."] : []),
    ...(catalog !== null && destinationId === "" ? ["Destination is required."] : []),
    ...(catalog !== null && selected === 0 ? ["Select at least one stream."] : []),
    ...enabledStreams.flatMap((stream) =>
      validateStreamChoice(stream, choices[keyOf(stream)]!).map((message) => `${keyOf(stream)}: ${message}`),
    ),
  ];

  const submit = async () => {
    setBusy(true);
    try {
      if (formErrors.length > 0) {
        throw new Error(formErrors.join(" "));
      }
      const streams = (catalog?.streams ?? [])
        .filter((stream) => choices[keyOf(stream)]?.enabled)
        .map((stream) => streamSelectionFor(stream, choices[keyOf(stream)]!));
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
          <Input value={name} onChange={(event) => setName(event.target.value)} placeholder="postgres-to-warehouse" />
        </label>
        <label>
          Source
          <SelectField
            value={sourceId}
            onValueChange={(value) => {
              setSourceId(value);
              setCatalog(null);
            }}
            placeholder="Select source"
            options={props.sources.map((source) => ({
              value: source.id,
              label: `${source.name} (${connectorLabel(source.connector)})`,
            }))}
          />
        </label>
        <label>
          Destination
          <SelectField
            value={destinationId}
            onValueChange={setDestinationId}
            placeholder="Select destination"
            options={props.destinations.map((destination) => ({
              value: destination.id,
              label: `${destination.name} (${connectorLabel(destination.connector)})`,
            }))}
          />
        </label>
      </div>
      <div className="grid-2">
        <label>
          Schema policy
          <SelectField
            value={schemaPolicy}
            onValueChange={(value) => setSchemaPolicy(value as ConnectionDetailRow["schema_policy"])}
            options={[
              { value: "manual", label: "Manual approval" },
              { value: "propagate_fields", label: "Propagate field changes" },
              { value: "propagate_all", label: "Propagate fields and streams" },
              { value: "pause", label: "Pause on any change" },
            ]}
          />
        </label>
      </div>
      <ScheduleEditor value={schedule} onChange={setSchedule} />
      <div className="row">
        <Button disabled={!sourceId || busy} onClick={() => void discover()}>
          {busy ? <Loader2 className="h-4 w-4 animate-spin" /> : <Search className="h-4 w-4" />}
          {busy ? "Discovering…" : "Discover streams"}
        </Button>
        {catalog ? <span className="text-sm text-muted-foreground">{catalog.streams.length} streams found</span> : null}
      </div>
      {catalog ? (
        <StreamPicker
          streams={catalog.streams}
          choices={choices}
          setChoices={setChoices}
          busy={busy}
          previewSourceId={sourceId || undefined}
          columnFooterNote="Column settings apply when you create the connection."
        />
      ) : (
        <p className="py-10 text-center text-muted-foreground">Choose a source, then discover its streams.</p>
      )}
      {formErrors.length > 0 ? (
        <div className="error small">
          <p>Fix the following before creating the connection:</p>
          <ul className="ml-4 list-disc">
            {formErrors.map((message) => (
              <li key={message}>{message}</li>
            ))}
          </ul>
        </div>
      ) : null}
      <div className="row">
        <Button
          variant="default"
          disabled={busy || selected === 0 || formErrors.length > 0}
          onClick={() => void submit()}
        >
          Create connection ({selected} streams)
        </Button>
      </div>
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
  const known = new Set(props.secrets.map((secret) => `${SECRET_PREFIX}${secret.key}`));
  const options = props.secrets.map((secret) => ({
    value: `${SECRET_PREFIX}${secret.key}`,
    label: `${secret.name} (${secret.kind})`,
    description: `secret://${secret.key}${secret.description ? ` — ${secret.description}` : ""}`,
  }));
  if (current && !known.has(current)) options.unshift({ value: current, label: current, description: "" });
  const inlineValue = "__inline__";
  const secretKey = current.startsWith(SECRET_PREFIX) ? current.slice(SECRET_PREFIX.length) : "";
  const selectedSecret = props.secrets.find((secret) => `${SECRET_PREFIX}${secret.key}` === current);
  const selectedDescription = selectedSecret?.description ? ` — ${selectedSecret.description}` : "";
  return (
    <Select
      value={current || inlineValue}
      onValueChange={(value) => props.onChange(value === inlineValue ? "" : value)}
    >
      <SelectTrigger
        hideIndicator
        aria-label={secretKey ? `Using secret ${secretKey}` : "Use a saved secret"}
        title={
          secretKey
            ? `Using secret: ${selectedSecret?.name ?? secretKey} (secret://${secretKey})${selectedDescription}`
            : "Use a saved secret or inline value"
        }
        className={`h-9 w-9 shrink-0 justify-center p-0 ${
          current ? "border-primary/40 bg-primary/10 text-primary" : "text-muted-foreground"
        }`}
      >
        <KeyRound className="h-4 w-4" />
      </SelectTrigger>
      <SelectContent align="end" className="min-w-[320px] max-w-[420px]">
        <SelectItem value={inlineValue}>Use inline value</SelectItem>
        {options.map((option) => (
          <SelectItem key={option.value} value={option.value} className="items-start py-2">
            <span className="flex min-w-0 flex-col gap-0.5">
              <span className="truncate">{option.label}</span>
              {option.description ? (
                <span className="line-clamp-2 whitespace-normal break-words text-xs font-normal text-muted-foreground">
                  {option.description}
                </span>
              ) : null}
            </span>
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );
}

const FIELD_ACRONYMS: Record<string, string> = {
  api: "API",
  gcs: "GCS",
  http: "HTTP",
  https: "HTTPS",
  id: "ID",
  json: "JSON",
  sql: "SQL",
  url: "URL",
};

function humanizeFieldLabel(schema: ConfigSchema, name: string): string {
  const raw = schema.title ?? name.replaceAll("_", " ");
  return raw
    .split(/\s+/)
    .filter(Boolean)
    .map((word) => FIELD_ACRONYMS[word.toLowerCase()] ?? `${word.charAt(0).toUpperCase()}${word.slice(1)}`)
    .join(" ");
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
  const labelText = humanizeFieldLabel(schema, name);
  const requiredMark = required ? <span className="field-required">*</span> : null;
  const hint = schema.description ? <span className="field-hint">{schema.description}</span> : null;

  if (type === "boolean") {
    return (
      <label className="config-field">
        <span className="config-checkbox-row">
          <Checkbox checked={value === true} onCheckedChange={(checked) => onChange(checked === true)} />
          <span className="field-label">
            {labelText}
            {requiredMark}
          </span>
        </span>
        {hint}
      </label>
    );
  }

  if (Array.isArray(schema.enum)) {
    return (
      <label className="config-field">
        <span className="field-label">
          {labelText}
          {requiredMark}
        </span>
        <SelectField
          value={String(value ?? "")}
          onValueChange={onChange}
          placeholder="Select…"
          options={schema.enum.map((option) => ({ value: String(option), label: String(option) }))}
        />
        {hint}
      </label>
    );
  }

  if (type === "object") {
    return (
      <label className="config-field">
        <span className="field-label">
          {labelText}
          {requiredMark}
        </span>
        <Textarea
          rows={4}
          value={String(value ?? "")}
          onChange={(event) => onChange(event.target.value)}
          placeholder="{}"
        />
        {hint}
      </label>
    );
  }

  if (schema.format === "multiline") {
    return (
      <label className="config-field">
        <span className="field-label">
          {labelText}
          {requiredMark}
        </span>
        <Textarea
          rows={4}
          value={String(value ?? "")}
          onChange={(event) => onChange(event.target.value)}
          spellCheck={false}
        />
        <div className="mt-1 flex items-center gap-2">
          <SecretSelect secrets={secrets} value={value} onChange={onChange} />
        </div>
        {hint}
      </label>
    );
  }

  if (type === "array") {
    return (
      <label className="config-field">
        <span className="field-label">
          {labelText}
          {requiredMark}
        </span>
        <Input
          value={String(value ?? "")}
          onChange={(event) => onChange(event.target.value)}
          placeholder="comma-separated values"
        />
        {hint}
      </label>
    );
  }

  return (
    <label className="config-field">
      <span className="field-label">
        {labelText}
        {requiredMark}
      </span>
      <div className="flex items-center gap-2">
        <Input
          type={schema.format === "password" ? "password" : type === "integer" || type === "number" ? "number" : "text"}
          value={String(value ?? "")}
          onChange={(event) => onChange(event.target.value)}
          autoComplete="off"
          spellCheck={false}
          className="min-w-0"
        />
        <SecretSelect secrets={secrets} value={value} onChange={onChange} />
      </div>
      {hint}
    </label>
  );
}

function DynamicConfigForm(props: {
  schema: ConfigSchema;
  values: Record<string, unknown>;
  secrets: SecretInfo[];
  onChange: (values: Record<string, unknown>) => void;
  fieldOverrides?: Record<string, ReactNode>;
}) {
  const { schema, values, secrets, onChange } = props;
  const properties = Object.entries(schema.properties ?? {});
  const [urlError, setUrlError] = useState<string | null>(null);

  if (properties.length === 0) {
    return <p className="py-10 text-center text-muted-foreground">This connector has no configuration fields.</p>;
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
        <div key={name}>
          {props.fieldOverrides?.[name] ?? (
            <>
              <ConfigField
                name={name}
                schema={property}
                value={values[name]}
                required={schema.required?.includes(name) ?? false}
                secrets={secrets}
                onChange={(value) => onChange({ ...values, [name]: value })}
              />
              {name === "url" && schema.properties?.host ? (
                <Button type="button" variant="ghost" size="sm" className="mt-1" onClick={splitUrl}>
                  Split URL into fields
                </Button>
              ) : null}
            </>
          )}
        </div>
      ))}
      {urlError ? <p className="error small">{urlError}</p> : null}
    </div>
  );
}

function Secrets(props: {
  secrets: SecretInfo[];
  canManage: boolean;
  onChanged: () => Promise<void>;
  onError: (message: string) => void;
}) {
  const [key, setKey] = useState("");
  const [name, setName] = useState("");
  const [value, setValue] = useState("");
  const [kind, setKind] = useState<SecretKind>("string");
  const [description, setDescription] = useState("");
  const [busy, setBusy] = useState(false);
  const [editing, setEditing] = useState<SecretInfo | null>(null);
  const [formRequested, setFormRequested] = useState(false);
  const [emptyDismissed, setEmptyDismissed] = useState(false);
  const formOpen =
    props.canManage && (formRequested || (props.secrets.length === 0 && !emptyDismissed));

  useEffect(() => {
    if (props.secrets.length > 0) setEmptyDismissed(false);
  }, [props.secrets.length]);

  const save = async () => {
    setBusy(true);
    try {
      const secretKey = key.trim();
      const label = name.trim() || secretKey;
      if (!editing && !/^[A-Za-z0-9_.-]+$/.test(secretKey)) {
        throw new Error("secret keys may contain letters, numbers, dot, dash and underscore");
      }
      if (!editing && !value) throw new Error("secret value is empty");
      if (editing && !value && description === editing.description && label === editing.name) {
        throw new Error("enter a new value, change the name, or change the description");
      }
      if (value) {
        const kindToCheck = editing?.kind ?? kind;
        if (kindToCheck === "number" && !Number.isFinite(Number(value))) {
          throw new Error("number secrets require a numeric value");
        }
        if (kindToCheck === "json") {
          try {
            JSON.parse(value);
          } catch {
            throw new Error("json secrets require valid JSON");
          }
        }
      }
      if (editing) {
        await api(`/secrets/${encodeURIComponent(editing.key)}`, {
          method: "PATCH",
          body: JSON.stringify({
            ...(value ? { value } : {}),
            ...(label !== editing.name ? { name: label } : {}),
            description,
          }),
        });
      } else {
        await api("/secrets", {
          method: "POST",
          body: JSON.stringify({ key: secretKey, name: label, value, kind, description }),
        });
      }
      setEditing(null);
      setKey("");
      setName("");
      setValue("");
      setKind("string");
      setDescription("");
      setFormRequested(false);
      await props.onChanged();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  const remove = async (secretKey: string) => {
    try {
      await api(`/secrets/${encodeURIComponent(secretKey)}`, { method: "DELETE" });
      setEmptyDismissed(false);
      await props.onChanged();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    }
  };

  const openForm = () => {
    setEditing(null);
    setKey("");
    setName("");
    setValue("");
    setKind("string");
    setDescription("");
    setFormRequested(true);
    setEmptyDismissed(false);
  };

  const openEdit = async (secret: SecretInfo) => {
    setBusy(true);
    try {
      const response = await api<{ secrets: SecretInfo[] }>("/secrets");
      const fresh = response.secrets.find((entry) => entry.key === secret.key);
      if (!fresh) throw new Error("secret not found");
      setEditing(fresh);
      setKey(fresh.key);
      setName(fresh.name);
      setKind(fresh.kind);
      setValue("");
      setDescription(fresh.description);
      setFormRequested(true);
      setEmptyDismissed(false);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  const closeForm = () => {
    setEditing(null);
    setKey("");
    setName("");
    setValue("");
    setKind("string");
    setDescription("");
    setFormRequested(false);
    setEmptyDismissed(true);
  };

  return (
    <section>
      {!formOpen ? (
        <>
          <div className="section-head">
            <div>
              <h2>Secrets</h2>
              <p className="mt-1 text-sm text-muted-foreground">
                Encrypted at rest. Values are never displayed after creation.
                {props.canManage ? null : " Only admins can add, change, or delete secrets."}
              </p>
            </div>
            {props.canManage ? (
              <Button onClick={openForm}>
                <Plus className="h-4 w-4" />
                Add secret
              </Button>
            ) : null}
          </div>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Key</TableHead>
                <TableHead>Type</TableHead>
                <TableHead>Description</TableHead>
                <TableHead>Last updated</TableHead>
                <TableHead />
              </TableRow>
            </TableHeader>
            <TableBody>
              {props.secrets.map((secret) => (
                <TableRow key={secret.key}>
                  <TableCell className="font-medium">{secret.name}</TableCell>
                  <TableCell>
                    <div className="font-mono text-xs">{secret.key}</div>
                    <div className="text-[11px] text-muted-foreground">{`secret://${secret.key}`}</div>
                  </TableCell>
                  <TableCell>
                    <UiBadge variant="secondary">{secret.kind}</UiBadge>
                  </TableCell>
                  <TableCell className="max-w-[320px] whitespace-normal break-words align-top text-muted-foreground">
                    {secret.description || "—"}
                  </TableCell>
                  <TableCell>
                    <div>{secret.updated_by || "—"}</div>
                    <div className="text-xs text-muted-foreground">
                      {new Date(secret.updated_at).toLocaleString()}
                    </div>
                  </TableCell>
                  <TableCell>
                    {props.canManage ? (
                      <div className="row-actions">
                        <Button
                          variant="ghost"
                          size="icon"
                          title={`Edit ${secret.name}`}
                          aria-label={`Edit ${secret.name}`}
                          disabled={busy}
                          onClick={() => void openEdit(secret)}
                        >
                          <Pencil className="h-4 w-4" />
                        </Button>
                        <Button
                          variant="ghost"
                          size="icon"
                          className="text-destructive hover:text-destructive"
                          aria-label={`Delete ${secret.name}`}
                          onClick={() => void remove(secret.key)}
                        >
                          <Trash2 className="h-4 w-4" />
                        </Button>
                      </div>
                    ) : null}
                  </TableCell>
                </TableRow>
              ))}
              {props.secrets.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={6} className="py-10 text-center text-muted-foreground">
                    No secrets yet.
                  </TableCell>
                </TableRow>
              ) : null}
            </TableBody>
          </Table>
        </>
      ) : null}

      {formOpen ? (
        <>
          <div className="section-head">
            <div>
              <h2>{editing ? "Edit secret" : "Add secret"}</h2>
              <p className="mt-1 text-sm text-muted-foreground">
                {editing
                  ? "Update the value, name, or description. The key and type cannot be changed."
                  : "Store a reusable encrypted value for connector configuration."}
              </p>
            </div>
            <Button type="button" variant="ghost" onClick={closeForm}>
              <ArrowLeft className="h-4 w-4" />
              Back to secrets
            </Button>
          </div>
          <div className="card">
            <div className="grid-3">
              <label>
                Key (reference)
                <Input
                  value={key}
                  onChange={(event) => setKey(event.target.value)}
                  placeholder="gcp-bigquery"
                  disabled={editing !== null}
                />
                <span className="field-hint">
                  Used as <code>secret://{key.trim() || "key"}</code>; cannot be changed later.
                </span>
              </label>
              <label>
                Name
                <Input
                  value={name}
                  onChange={(event) => setName(event.target.value)}
                  placeholder="BigQuery service account"
                />
                <span className="field-hint">
                  Readable label; you can change it without breaking references.
                </span>
              </label>
              <label>
                Type
                <SelectField
                  value={kind}
                  onValueChange={(value) => setKind(value as SecretKind)}
                  disabled={editing !== null}
                  options={[
                    { value: "string", label: "String" },
                    { value: "number", label: "Number" },
                    { value: "json", label: "JSON" },
                  ]}
                />
              </label>
            </div>
            <label>
              Description (optional)
              <Textarea
                rows={2}
                value={description}
                onChange={(event) => setDescription(event.target.value)}
                placeholder="What this secret is for or about"
                maxLength={2000}
              />
            </label>
            <label>
              {editing ? "New value (optional)" : "Value"}
              <Textarea
                rows={5}
                value={value}
                onChange={(event) => setValue(event.target.value)}
                placeholder={
                  editing
                    ? "Enter a new value; the current value is never displayed"
                    : kind === "json"
                      ? "Paste a JSON object or array"
                      : kind === "number"
                        ? "Paste a numeric value"
                        : "Paste a password, token, URL, or other secret"
                }
                autoComplete="off"
                spellCheck={false}
              />
            </label>
            <p className="text-sm text-muted-foreground">
              {editing ? (
                <>
                  The key stays <code>secret://{editing.key}</code>. Changing the name or description
                  does not break references.
                </>
              ) : (
                <>
                  Select a secret from any configuration field that supports it, or enter{" "}
                  <code>secret://{key.trim() || "key"}</code> directly. The name is only a readable
                  label.
                </>
              )}
            </p>
            <div className="row">
              <Button
                disabled={
                  busy ||
                  (editing
                    ? !value &&
                      description === editing.description &&
                      (name.trim() || key) === editing.name
                    : !value || !key.trim())
                }
                onClick={() => void save()}
              >
                {busy ? (
                  <Loader2 className="h-4 w-4 animate-spin" />
                ) : editing ? (
                  <Pencil className="h-4 w-4" />
                ) : (
                  <KeyRound className="h-4 w-4" />
                )}
                {editing ? "Save changes" : "Save secret"}
              </Button>
            </div>
          </div>
        </>
      ) : null}
    </section>
  );
}

function endpointBatchSize(row: SourceRow | DestinationRow, connectors: ConnectorSpec[]): string {
  const configured = row.config.batch_size;
  if (typeof configured === "number" && Number.isFinite(configured)) return String(configured);
  if (typeof configured === "string" && configured.trim() !== "") return configured.trim();
  const schemaDefault = connectors.find((item) => item.name === row.connector)?.connectionSpecification
    .properties?.batch_size?.default;
  if (typeof schemaDefault === "number" && Number.isFinite(schemaDefault)) return String(schemaDefault);
  return "—";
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
  const [typeformForms, setTypeformForms] = useState<ConnectorOption[] | null>(null);
  const [typeformFormsLoading, setTypeformFormsLoading] = useState(false);
  const [typeformFormsError, setTypeformFormsError] = useState<string | null>(null);
  const [typeformWorkspaces, setTypeformWorkspaces] = useState<ConnectorOption[] | null>(null);
  const [typeformWorkspacesLoading, setTypeformWorkspacesLoading] = useState(false);
  const [typeformWorkspacesError, setTypeformWorkspacesError] = useState<string | null>(null);
  const typeformFormRequestRef = useRef(0);
  const formOpen = formRequested || (props.rows.length === 0 && !emptyDismissed);
  const selected = props.connectors.find((item) => item.name === connector);
  const schema = selected?.connectionSpecification ?? { type: "object", properties: {} };
  const singular = props.kind === "sources" ? "source" : "destination";
  const typeformFormIdsValue =
    typeof values.form_ids === "string"
      ? values.form_ids
      : Array.isArray(values.form_ids)
        ? values.form_ids.map(String).join(", ")
        : "";
  const selectedTypeformFormIds = typeformFormIdsValue
    .split(",")
    .map((item) => item.trim())
    .filter(Boolean);
  const typeformWorkspaceIdsValue =
    typeof values.workspace_ids === "string"
      ? values.workspace_ids
      : Array.isArray(values.workspace_ids)
        ? values.workspace_ids.map(String).join(", ")
        : "";
  const selectedTypeformWorkspaceIds = typeformWorkspaceIdsValue
    .split(",")
    .map((item) => item.trim())
    .filter(Boolean);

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

  useEffect(() => {
    setTypeformForms(null);
    setTypeformFormsError(null);
    setTypeformWorkspaces(null);
    setTypeformWorkspacesError(null);
  }, [connector, editing?.id, formOpen]);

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

  const openEdit = async (row: SourceRow | DestinationRow) => {
    setBusy(true);
    try {
      const response = await api<{ source?: SourceRow; destination?: DestinationRow }>(
        `/${props.kind}/${encodeURIComponent(row.id)}`,
      );
      const fresh = response.source ?? response.destination;
      if (!fresh) throw new Error(`${singular} not found`);
      const item = props.connectors.find((candidate) => candidate.name === fresh.connector);
      setEditing(fresh);
      setName(fresh.name);
      setConnector(fresh.connector);
      setValues(formValuesFromConfig(item?.connectionSpecification ?? {}, fresh.config));
      setTestResult(null);
      setFormRequested(true);
      setEmptyDismissed(false);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  const closeForm = () => {
    setFormRequested(false);
    setEditing(null);
    setTestResult(null);
    setEmptyDismissed(true);
  };

  const fetchTypeformWorkspaces = async () => {
    if (!connector) return;
    setTypeformWorkspacesLoading(true);
    setTypeformWorkspacesError(null);
    try {
      const parsed = configFromForm(schema, {
        ...values,
        form_ids: "",
        workspace_ids: "",
      });
      const response = await api<{ options: ConnectorOption[] }>(
        `/connectors/${encodeURIComponent(connector)}/options`,
        { method: "POST", body: JSON.stringify({ field: "workspace_ids", config: parsed }) },
      );
      setTypeformWorkspaces(response.options);
    } catch (caught) {
      setTypeformWorkspacesError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setTypeformWorkspacesLoading(false);
    }
  };

  const fetchTypeformForms = async (
    overrides: Record<string, unknown> = {},
    autoSelectWorkspaceIds: string[] = [],
  ) => {
    if (!connector) return;
    const requestId = ++typeformFormRequestRef.current;
    setTypeformFormsLoading(true);
    setTypeformFormsError(null);
    try {
      const parsed = configFromForm(schema, {
        ...values,
        ...overrides,
        workspace_ids: "",
        form_ids: "",
      });
      const response = await api<{ options: ConnectorOption[] }>(
        `/connectors/${encodeURIComponent(connector)}/options`,
        { method: "POST", body: JSON.stringify({ field: "form_ids", config: parsed }) },
      );
      if (requestId !== typeformFormRequestRef.current) return;
      setTypeformForms(response.options);
      if (autoSelectWorkspaceIds.length > 0) {
        const autoSelected = response.options
          .filter(
            (option) =>
              option.workspaceId !== undefined &&
              autoSelectWorkspaceIds.includes(option.workspaceId),
          )
          .map((option) => option.value);
        if (autoSelected.length > 0) {
          setValues((previous) => {
            const existing = (
              typeof previous.form_ids === "string"
                ? previous.form_ids
                : Array.isArray(previous.form_ids)
                  ? previous.form_ids.map(String).join(",")
                  : ""
            )
              .split(",")
              .map((item) => item.trim())
              .filter(Boolean);
            const merged = [...existing];
            for (const id of autoSelected) {
              if (!merged.includes(id)) merged.push(id);
            }
            return { ...previous, form_ids: merged.join(", ") };
          });
        }
      }
    } catch (caught) {
      if (requestId !== typeformFormRequestRef.current) return;
      setTypeformFormsError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      if (requestId === typeformFormRequestRef.current) setTypeformFormsLoading(false);
    }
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
      if (result.ok && props.kind === "sources" && connector === "source-typeform") {
        if (typeformForms === null) void fetchTypeformForms();
        if (typeformWorkspaces === null) void fetchTypeformWorkspaces();
      }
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
      return <StatusBadge status="succeeded" label="working" title={row.last_check_message ?? "last check succeeded"} />;
    }
    if (row.last_check_ok === false) {
      return <StatusBadge status="failed" label="failed" title={row.last_check_message ?? "last check failed"} />;
    }
    return <StatusBadge status="pending" label="not tested" title="Test the connection to verify it" />;
  };

  return (
    <section>
      {!formOpen ? (
        <>
          <div className="section-head">
            <div>
              <h2>{props.kind === "sources" ? "Sources" : "Destinations"}</h2>
              <p className="mt-1 text-sm text-muted-foreground">
                {props.kind === "sources"
                  ? "Databases and APIs that Gasbyte reads from."
                  : "Warehouses and stores that Gasbyte writes to."}
              </p>
            </div>
            <div className="section-actions">
              <Button variant="ghost" onClick={props.onOpenSecrets}>
                <KeyRound className="h-4 w-4" />
                Manage secrets
              </Button>
              <Button onClick={openCreate}>
                <Plus className="h-4 w-4" />
                Add {singular}
              </Button>
            </div>
          </div>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Connector</TableHead>
                <TableHead>Batch size</TableHead>
                <TableHead>Connection</TableHead>
                <TableHead>Created</TableHead>
                <TableHead>Created by</TableHead>
                <TableHead />
              </TableRow>
            </TableHeader>
            <TableBody>
              {props.rows.map((row) => (
                <TableRow key={row.id}>
                  <TableCell>{row.name}</TableCell>
                  <TableCell>{connectorLabel(row.connector)}</TableCell>
                  <TableCell className="tabular-nums">{endpointBatchSize(row, props.connectors)}</TableCell>
                  <TableCell>{checkBadge(row)}</TableCell>
                  <TableCell className="text-muted-foreground">
                    {new Date(row.created_at).toLocaleString()}
                  </TableCell>
                  <TableCell className="text-muted-foreground">{row.created_by ?? "—"}</TableCell>
                  <TableCell>
                    <div className="row-actions">
                      <Button
                        type="button"
                        variant="ghost" size="icon"
                        title={`Edit ${row.name}`}
                        aria-label={`Edit ${row.name}`}
                        disabled={busy}
                        onClick={() => void openEdit(row)}
                      >
                        <Pencil className="h-4 w-4" />
                      </Button>
                      <Button
                        type="button"
                        variant="ghost" size="icon" className="text-destructive hover:text-destructive"
                        title={`Delete ${row.name}`}
                        aria-label={`Delete ${row.name}`}
                        onClick={() => void remove(row.id)}
                      >
                        <Trash2 className="h-4 w-4" />
                      </Button>
                    </div>
                  </TableCell>
                </TableRow>
              ))}
              {props.rows.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={7} className="py-10 text-center text-muted-foreground">
                    No {props.kind} yet.
                  </TableCell>
                </TableRow>
              ) : null}
            </TableBody>
          </Table>
        </>
      ) : null}

      {formOpen ? (
        <>
          <div className="section-head">
            <h2>{editing ? `Edit ${singular}` : `Add ${singular}`}</h2>
            <Button type="button" variant="ghost" onClick={closeForm}>
              <ArrowLeft className="h-4 w-4" />
              Back to {props.kind}
            </Button>
          </div>
          <div className="card">
          {editing?.last_check_message ? <p className="muted small">{editing.last_check_message}</p> : null}
          <div className="config-field">
            <span className="field-label">Connector</span>
            <ConnectorPicker
              connectors={props.connectors}
              value={connector}
              onChange={(value) => {
                const next = props.connectors.find((item) => item.name === value);
                setConnector(value);
                setValues(defaultFormValues(next?.connectionSpecification ?? {}));
              }}
            />
            {selected?.description ? <span className="field-hint">{selected.description}</span> : null}
          </div>
          <label className="config-field md:max-w-sm">
            <span className="field-label">Name</span>
            <Input value={name} onChange={(event) => setName(event.target.value)} />
          </label>
          <DynamicConfigForm
            schema={schema}
            values={values}
            secrets={props.secrets}
            onChange={setValues}
            fieldOverrides={
              props.kind === "sources" && connector === "source-typeform"
                ? {
                    workspace_ids: (
                      <div className="config-field">
                        <span className="field-label">Workspaces (Tables)</span>
                        <div className="row">
                          <div className="min-w-0 flex-1">
                            <MultiSelect
                              value={selectedTypeformWorkspaceIds}
                              options={typeformWorkspaces ?? []}
                              onChange={(next) => {
                                const workspaceIds = next.join(", ");
                                const addedWorkspaceIds = next.filter(
                                  (id) => !selectedTypeformWorkspaceIds.includes(id),
                                );
                                setValues((previous) => ({ ...previous, workspace_ids: workspaceIds }));
                                void fetchTypeformForms({ workspace_ids: "" }, addedWorkspaceIds);
                              }}
                              placeholder={
                                typeformWorkspaces ? "Select workspaces (tables)" : "Fetch workspaces to choose"
                              }
                              disabled={busy || testing || typeformWorkspacesLoading || typeformWorkspaces === null}
                            />
                          </div>
                          <Button
                            type="button"
                            variant="outline"
                            disabled={busy || testing || typeformWorkspacesLoading}
                            onClick={() => void fetchTypeformWorkspaces()}
                          >
                            {typeformWorkspacesLoading ? (
                              <Loader2 className="h-4 w-4 animate-spin" />
                            ) : (
                              <Search className="h-4 w-4" />
                            )}
                            {typeformWorkspacesLoading
                              ? "Fetching workspaces…"
                              : typeformWorkspaces
                                ? "Refresh workspaces"
                                : "Fetch workspaces"}
                          </Button>
                        </div>
                        <span className="field-hint">
                          Select Typeform workspaces (the tables/groupings that hold your forms). Selected workspaces auto-select all their forms in Form IDs and sync every form in them; other forms remain selectable in Form IDs. The token needs the <code>workspaces:read</code> scope.
                        </span>
                        {typeformWorkspacesError ? (
                          <p className="error small">{typeformWorkspacesError}</p>
                        ) : null}
                        {typeformWorkspaces && typeformWorkspaces.length === 0 ? (
                          <p className="muted small">No workspaces found for this token.</p>
                        ) : null}
                      </div>
                    ),
                    form_ids: (
                      <div className="config-field">
                        <span className="field-label">Form IDs</span>
                        <div className="row">
                          <div className="min-w-0 flex-1">
                            <MultiSelect
                              value={selectedTypeformFormIds}
                              options={typeformForms ?? []}
                              onChange={(next) => setValues({ ...values, form_ids: next.join(", ") })}
                              placeholder={typeformForms ? "Select forms" : "Fetch forms to choose"}
                              disabled={busy || testing || typeformFormsLoading || typeformForms === null}
                            />
                          </div>
                          <Button
                            type="button"
                            variant="outline"
                            disabled={busy || testing || typeformFormsLoading}
                            onClick={() => void fetchTypeformForms()}
                          >
                            {typeformFormsLoading ? (
                              <Loader2 className="h-4 w-4 animate-spin" />
                            ) : (
                              <Search className="h-4 w-4" />
                            )}
                            {typeformFormsLoading ? "Fetching forms…" : typeformForms ? "Refresh forms" : "Fetch forms"}
                          </Button>
                        </div>
                        <span className="field-hint">
                          Each form shows its workspace (table) next to its ID. Form IDs are combined with selected workspace forms during stream discovery; leave both empty to discover every form in the account.
                        </span>
                        {typeformFormsError ? <p className="error small">{typeformFormsError}</p> : null}
                        {typeformForms && typeformForms.length === 0 ? (
                          <p className="muted small">No forms found for this token.</p>
                        ) : null}
                      </div>
                    ),
                  }
                : undefined
            }
          />
          <p className="muted small">
            Reference a saved secret by selecting it under a field; it is submitted as{" "}
            <code>secret://key</code>.
          </p>
          <div className="row">
            <Button
              type="button"
              variant="outline"
              disabled={busy || testing || !connector}
              onClick={() => void check()}
            >
              {testing ? <Loader2 className="h-4 w-4 animate-spin" /> : <PlugZap className="h-4 w-4" />}
              {testing ? "Testing…" : "Test connection"}
            </Button>
            <Button
              type="button"
              disabled={busy || testing || !name || !connector}
              onClick={() => void submit()}
            >
              {busy ? <Loader2 className="h-4 w-4 animate-spin" /> : <Plus className="h-4 w-4" />}
              {editing ? "Save changes" : `Create ${singular}`}
            </Button>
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
