import { Fragment, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { createPortal } from "react-dom";
import type {
  AuditPage,
  AuditRow,
  AuditFilterOptions,
  AuthConfig,
  Catalog,
  CertifyResult,
  ConnectionBundle,
  ConnectionDetailRow,
  ConnectionSummary,
  EventTypeInfo,
  InboundTrigger,
  Schedule,
  TriggerBinding,
  TriggerDelivery,
  TriggerSummary,
  TriggerTestResult,
  TriggerUsage,
  SchemaEvaluation,
  StreamConfigRow,
  ConfigSchema,
  ConnectorSpec,
  DestinationRow,
  Identity,
  Job,
  JobAttempt,
  JobDetail,
  JobPage,
  JobStats,
  JobStatsRange,
  LogLine,
  SecretInfo,
  SecretKind,
  SourceRow,
  StreamSchema,
} from "./api.ts";
import { Unauthorized, api, getToken, onUnauthorized, setToken } from "./api.ts";
import { DELETE_MODES, READ_MODES, WRITE_MODES, modeLabel } from "./stream-modes.ts";
import { jobDuration } from "./job-duration.ts";
import {
  columnRenamesForSelection,
  normalizeSelectedFields,
  splitFields,
  validateCatalogChoice,
  validateColumnMapping,
  validateStreamSettings,
} from "./stream-validation.ts";
import {
  SECRET_PREFIX,
  configFromForm,
  connectorLabel,
  defaultFormValues,
  formValuesFromConfig,
  schemaType,
  splitConnectionUrl,
} from "./config-form.ts";
import { PrimaryKeyPicker } from "./components/primary-key-picker.tsx";
import { JobProgress } from "./components/job-progress.tsx";
import { MultiSelect } from "./components/multi-select.tsx";
import { RunSyncDialog } from "./components/run-sync-dialog.tsx";
import { Button } from "./components/ui/button.tsx";
import { Input } from "./components/ui/input.tsx";
import { Textarea } from "./components/ui/textarea.tsx";
import { Checkbox } from "./components/ui/checkbox.tsx";
import { Switch } from "./components/ui/switch.tsx";
import { Badge as UiBadge } from "./components/ui/badge.tsx";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "./components/ui/table.tsx";
import { ArrowLeft, ArrowRight, Bell, ChevronDown, Columns3, Eye, FileText, Pencil, RotateCcw, Trash2, X, Loader2, Cable, DatabaseZap, Target, Blocks, KeyRound, ListChecks, LogOut, Plus, Play, RefreshCw, PlugZap, Search, ScrollText, Activity, Cloud, Database, Globe, Radio, UserRound, Webhook } from "lucide-react";
import { SelectField } from "./components/select-field.tsx";
import { Select, SelectContent, SelectItem, SelectTrigger } from "./components/ui/select.tsx";
import { hashFromRoute, routeFromHash, type Tab } from "./routing.ts";

interface StreamChoice {
  enabled: boolean;
  read: string;
  write: string;
  cursor: string;
  pk: string;
  selectedFields: string[] | null;
  columnRenames: Record<string, string>;
}

interface ColumnSelection {
  selectedFields: string[] | null;
  columnRenames: Record<string, string>;
}

function keyOf(stream: { namespace: string; name: string }): string {
  return `${stream.namespace}.${stream.name}`;
}

function flattenPk(primaryKey: string[][]): string {
  return (primaryKey[0] ?? []).join(",");
}

function defaultStreamChoice(stream: StreamSchema, enabled = false): StreamChoice {
  const read = stream.supportedReadModes[0] ?? "full_refresh";
  return {
    enabled,
    read,
    write: read === "cdc" ? "append_deduped" : "append",
    cursor: stream.cursorFields[0] ?? "",
    pk: flattenPk(stream.primaryKey),
    selectedFields: null,
    columnRenames: {},
  };
}

function requiredColumnsForChoice(choice: StreamChoice): string[] {
  return [...new Set([...splitFields(choice.pk), choice.cursor.trim()].filter(Boolean))];
}

/** Resolve the effective column selection, forcing cursor and primary-key columns. */
function streamColumnState(stream: StreamSchema, choice: StreamChoice): {
  fields: string[];
  selectedFields: string[] | null;
  columnRenames: Record<string, string>;
  errors: string[];
} {
  const fields = Object.keys(stream.jsonSchema.properties ?? {});
  const required = requiredColumnsForChoice(choice).filter((field) => fields.includes(field));
  const chosen =
    choice.selectedFields === null ? fields : fields.filter((field) => choice.selectedFields!.includes(field));
  const selected = fields.filter((field) => chosen.includes(field) || required.includes(field));
  const names = Object.fromEntries(fields.map((field) => [field, choice.columnRenames[field] ?? field]));
  return {
    fields,
    selectedFields: selected.length === fields.length ? null : selected,
    columnRenames: columnRenamesForSelection(fields, selected, names),
    errors: validateColumnMapping({ fields, selected, names, required }),
  };
}

function validateStreamChoice(stream: StreamSchema, choice: StreamChoice): string[] {
  return [...validateCatalogChoice(stream, choice), ...streamColumnState(stream, choice).errors];
}

function streamSelectionFor(
  stream: StreamSchema,
  choice: StreamChoice,
  extra: Record<string, unknown> = {},
): Record<string, unknown> {
  const columns = streamColumnState(stream, choice);
  const primaryKeys = splitFields(choice.pk);
  return {
    namespace: stream.namespace,
    stream: stream.name,
    read: choice.read,
    write: choice.write,
    ...(choice.read === "incremental" ? { cursor: choice.cursor || null } : {}),
    ...(primaryKeys.length > 0 ? { primaryKeys } : {}),
    selectedFields: columns.selectedFields,
    columnRenames: columns.columnRenames,
    ...extra,
  };
}

function StatusBadge({ status, label, title }: { status: string; label?: string; title?: string }) {
  const variant =
    status === "failed"
      ? "destructive"
      : ["succeeded", "active", "clean", "applied"].includes(status)
        ? "success"
        : ["running", "pending", "claimed", "paused", "warning"].includes(status)
          ? "warning"
          : status === "cancelled"
            ? "muted"
            : "secondary";
  return (
    <UiBadge variant={variant} title={title} className="gap-1.5">
      <span className="h-1.5 w-1.5 rounded-full bg-current" />
      {label ?? status}
    </UiBadge>
  );
}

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

export function App() {
  const [authed, setAuthed] = useState(false);
  const [authConfig, setAuthConfig] = useState<AuthConfig | null>(null);
  const [authChecked, setAuthChecked] = useState(false);
  const [token, setTokenValue] = useState(getToken());
  const initialRoute = useMemo(() => routeFromHash(window.location.hash), []);
  const [tab, setTab] = useState<Tab>(initialRoute.tab);
  const [sources, setSources] = useState<SourceRow[]>([]);
  const [destinations, setDestinations] = useState<DestinationRow[]>([]);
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
    if (!authed) return;
    void load()
      .then(() => setError(null))
      .catch((caught) => {
        if (caught instanceof Unauthorized) {
          setAuthed(false);
          setIdentity(null);
          setError((previous) => previous ?? "Your session is no longer valid. Sign in again.");
          return;
        }
        setError(caught instanceof Error ? caught.message : String(caught));
      });
  }, [authed, tab, load]);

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

  const navItems: { name: Tab; label: string; icon: typeof Cable }[] = [
    { name: "dashboard", label: "Dashboard", icon: ListChecks },
    { name: "connections", label: "Connections", icon: Cable },
    { name: "sources", label: "Sources", icon: DatabaseZap },
    { name: "destinations", label: "Destinations", icon: Target },
    { name: "connectors", label: "Connectors", icon: Blocks },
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
          {navItems.map(({ name, label, icon: Icon }) => (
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
                    <TableHead>Trigger</TableHead>
                    <TableHead>Next run</TableHead>
                    <TableHead>Last run</TableHead>
                    <TableHead>Status</TableHead>
                    <TableHead />
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {connections.map((connection) => (
                    <TableRow
                      key={connection.id}
                      className="cursor-pointer"
                      onClick={() => setSelectedConnection(connection.id)}
                    >
                      <TableCell className="font-medium">{connection.name}</TableCell>
                      <TableCell>{connection.source_name}</TableCell>
                      <TableCell>{connection.destination_name}</TableCell>
                      <TableCell className="tabular-nums">{connection.stream_count}</TableCell>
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
                  ))}
                  {connections.length === 0 ? (
                    <TableRow>
                      <TableCell colSpan={9} className="py-10 text-center text-muted-foreground">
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
          <Connectors connectors={connectors} onChanged={load} onError={setError} />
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

        {tab === "triggers" ? (
          <TriggersView
            secrets={secrets}
            canEdit={identity?.role === "admin" || identity?.role === "editor"}
            onError={setError}
          />
        ) : null}

        {tab === "secrets" ? (
          <Secrets secrets={secrets} onChanged={load} onError={setError} />
        ) : null}

        {tab === "dashboard" ? (
          <JobsView activeJob={activeJob} onSelectJob={setActiveJob} onError={setError} />
        ) : null}

        {tab === "audit" ? <AuditLog onError={setError} /> : null}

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
                <JobLogs jobId={activeJob} />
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

const JOB_PAGE_SIZES = [10, 25, 50, 100];

const JOB_STATS_RANGES: Array<{ value: JobStatsRange; label: string }> = [
  { value: "1h", label: "Last hour" },
  { value: "6h", label: "Last 6 hours" },
  { value: "24h", label: "Last 24 hours" },
  { value: "7d", label: "Last 7 days" },
  { value: "30d", label: "Last 30 days" },
];

function jobBucketLabel(start: string, range: JobStatsRange): string {
  const date = new Date(start);
  if (range === "7d") {
    return date.toLocaleDateString([], { weekday: "short" });
  }
  if (range === "30d") {
    return date.toLocaleDateString([], { month: "short", day: "numeric" });
  }
  return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

const SCHEDULE_TYPE_LABELS: Record<Schedule["type"], string> = {
  manual: "Manual",
  interval: "Interval",
  cron: "Cron",
};

function JobsView(props: {
  activeJob: string | null;
  onSelectJob: (id: string) => void;
  onError: (message: string) => void;
}) {
  const [page, setPage] = useState(0);
  const [pageSize, setPageSize] = useState(25);
  const [jobs, setJobs] = useState<Job[]>([]);
  const [total, setTotal] = useState(0);
  const [statsRange, setStatsRange] = useState<JobStatsRange>("7d");
  const [stats, setStats] = useState<JobStats | null>(null);
  const [hoveredBucket, setHoveredBucket] = useState<number | null>(null);
  const [busy, setBusy] = useState(false);
  const pageCount = Math.max(1, Math.ceil(total / pageSize));

  const loadJobs = useCallback(
    async (quiet = false) => {
      if (!quiet) setBusy(true);
      try {
        const response = await api<JobPage>(`/jobs?limit=${pageSize}&offset=${page * pageSize}`);
        setJobs(response.jobs);
        setTotal(response.total);
      } catch (caught) {
        props.onError(caught instanceof Error ? caught.message : String(caught));
      } finally {
        if (!quiet) setBusy(false);
      }
    },
    [page, pageSize, props.onError],
  );

  const loadStats = useCallback(async () => {
    try {
      setStats(await api<JobStats>(`/jobs/stats?range=${statsRange}`));
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    }
  }, [statsRange, props.onError]);

  useEffect(() => {
    void loadJobs();
    const timer = setInterval(() => void loadJobs(true), 3000);
    return () => clearInterval(timer);
  }, [loadJobs]);

  useEffect(() => {
    void loadStats();
    const timer = setInterval(() => void loadStats(), 10_000);
    return () => clearInterval(timer);
  }, [loadStats]);

  useEffect(() => {
    if (page > 0 && page >= pageCount) setPage(pageCount - 1);
  }, [page, pageCount]);

  const totals = stats?.totals ?? { total: 0, succeeded: 0, failed: 0, cancelled: 0, active: 0 };
  const maxBucket = Math.max(
    1,
    ...(stats?.buckets ?? []).map(
      (bucket) => bucket.succeeded + bucket.failed + bucket.cancelled + bucket.active,
    ),
  );
  const labelEvery = Math.max(1, Math.ceil((stats?.buckets.length ?? 1) / 8));

  return (
    <section>
      <div className="section-head">
        <div>
          <h2>Dashboard</h2>
          <p className="muted text-sm">
            Job activity and sync history. Select a job to inspect its logs.
          </p>
        </div>
        <div className="section-actions">
          <SelectField
            value={statsRange}
            onValueChange={(value) => setStatsRange(value as JobStatsRange)}
            className="min-w-[150px]"
            options={JOB_STATS_RANGES}
          />
        </div>
      </div>

      <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-5">
        {[
          { label: "Total jobs", value: totals.total, tone: "" },
          { label: "Succeeded", value: totals.succeeded, tone: "text-[var(--job-succeeded)]" },
          { label: "Failed", value: totals.failed, tone: "text-[var(--job-failed)]" },
          { label: "Cancelled", value: totals.cancelled, tone: "text-[var(--job-cancelled)]" },
          { label: "Active", value: totals.active, tone: "text-[var(--job-active)]" },
        ].map((card) => (
          <div key={card.label} className="card gap-1 p-4">
            <span className="text-xs font-medium uppercase tracking-wide text-muted-foreground">
              {card.label}
            </span>
            <span className={`text-2xl font-semibold tabular-nums ${card.tone}`}>{card.value}</span>
          </div>
        ))}
      </div>

      <div className="card mt-6">
        <div className="row justify-between">
          <div>
            <h3 className="text-base font-semibold">Job summary</h3>
            <p className="muted small">
              {JOB_STATS_RANGES.find((range) => range.value === statsRange)?.label ?? statsRange}
            </p>
          </div>
          <div className="row gap-3 text-xs text-muted-foreground">
            <span className="flex items-center gap-1.5">
              <span className="h-2 w-2 rounded-full bg-[var(--job-succeeded)]" />
              Succeeded
            </span>
            <span className="flex items-center gap-1.5">
              <span className="h-2 w-2 rounded-full bg-[var(--job-failed)]" />
              Failed
            </span>
            <span className="flex items-center gap-1.5">
              <span className="h-2 w-2 rounded-full bg-[var(--job-active)]" />
              Active
            </span>
            <span className="flex items-center gap-1.5">
              <span className="h-2 w-2 rounded-full bg-[var(--job-cancelled)]" />
              Cancelled
            </span>
          </div>
        </div>
        {stats && stats.buckets.length > 0 ? (
          <div className="flex gap-1">
            {stats.buckets.map((bucket, index) => {
              const bucketTotal = bucket.succeeded + bucket.failed + bucket.cancelled + bucket.active;
              const stackHeight = (bucketTotal / maxBucket) * 100;
              const segments = [
                { value: bucket.succeeded, className: "bg-[var(--job-succeeded)]" },
                { value: bucket.failed, className: "bg-[var(--job-failed)]" },
                { value: bucket.active, className: "bg-[var(--job-active)]" },
                { value: bucket.cancelled, className: "bg-[var(--job-cancelled)]" },
              ].filter((segment) => segment.value > 0);
              const tooltipPosition =
                index === 0
                  ? "left-0"
                  : index === stats.buckets.length - 1
                    ? "right-0"
                    : "left-1/2 -translate-x-1/2";
              return (
                <div
                  key={bucket.start}
                  className="relative flex min-w-0 flex-1 flex-col gap-1 rounded-sm focus:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                  tabIndex={0}
                  aria-label={`${new Date(bucket.start).toLocaleString()}: ${bucket.succeeded} succeeded, ${bucket.failed} failed, ${bucket.cancelled} cancelled, ${bucket.active} active`}
                  onMouseEnter={() => setHoveredBucket(index)}
                  onMouseLeave={() => setHoveredBucket(null)}
                  onFocus={() => setHoveredBucket(index)}
                  onBlur={() => setHoveredBucket(null)}
                >
                  <div className="flex h-32 items-end">
                    <div
                      className="flex w-full flex-col-reverse overflow-hidden rounded-sm"
                      style={{ height: `${stackHeight}%` }}
                    >
                      {segments.map((segment) => (
                        <div
                          key={segment.className}
                          className={segment.className}
                          style={{ height: `${(segment.value / bucketTotal) * 100}%` }}
                        />
                      ))}
                    </div>
                  </div>
                  <span className="h-4 truncate text-center text-[10px] text-muted-foreground">
                    {index % labelEvery === 0 ? jobBucketLabel(bucket.start, statsRange) : ""}
                  </span>
                  {hoveredBucket === index ? (
                    <div
                      role="tooltip"
                      className={`pointer-events-none absolute bottom-full z-20 mb-2 w-56 rounded-md border bg-popover p-3 text-xs text-popover-foreground shadow-lg ${tooltipPosition}`}
                    >
                      <p className="font-medium">{new Date(bucket.start).toLocaleString()}</p>
                      <div className="mt-2 space-y-1">
                        {[
                          { label: "Succeeded", value: bucket.succeeded, dot: "bg-[var(--job-succeeded)]" },
                          { label: "Failed", value: bucket.failed, dot: "bg-[var(--job-failed)]" },
                          { label: "Active", value: bucket.active, dot: "bg-[var(--job-active)]" },
                          { label: "Cancelled", value: bucket.cancelled, dot: "bg-[var(--job-cancelled)]" },
                        ].map((item) => (
                          <div key={item.label} className="flex items-center justify-between gap-4">
                            <span className="flex items-center gap-1.5 text-muted-foreground">
                              <span className={`h-2 w-2 rounded-full ${item.dot}`} />
                              {item.label}
                            </span>
                            <span className="font-medium tabular-nums">{item.value}</span>
                          </div>
                        ))}
                      </div>
                    </div>
                  ) : null}
                </div>
              );
            })}
          </div>
        ) : (
          <p className="py-12 text-center text-sm text-muted-foreground">No job activity in this period.</p>
        )}
      </div>

      <div className="mt-8">
        <div className="mb-3 flex items-center justify-between">
          <h3 className="text-lg font-semibold">Jobs History</h3>
        </div>
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Connection</TableHead>
              <TableHead>Status</TableHead>
              <TableHead>Attempts</TableHead>
              <TableHead>Duration</TableHead>
              <TableHead>Created</TableHead>
              <TableHead>Completed</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {jobs.map((job) => {
              const active = job.status === "claimed" || job.status === "running";
              return (
                <TableRow
                  key={job.id}
                  className="cursor-pointer"
                  data-state={job.id === props.activeJob ? "selected" : undefined}
                  onClick={() => props.onSelectJob(job.id)}
                >
                  <TableCell className="font-medium">{job.connection_name ?? job.id.slice(0, 8)}</TableCell>
                  <TableCell>
                    <StatusBadge status={job.status} />
                    {active ? (
                      <JobProgress
                        compact
                        done={job.progress_done}
                        total={job.progress_total}
                        status={job.status}
                        attempt={job.attempt_number}
                      />
                    ) : null}
                    {job.status === "failed" && job.error_message ? (
                      <div className="mt-1 text-xs text-destructive">Click to view the error</div>
                    ) : null}
                  </TableCell>
                  <TableCell className="tabular-nums">{job.attempts}</TableCell>
                  <TableCell className="tabular-nums text-muted-foreground">{jobDuration(job)}</TableCell>
                  <TableCell className="text-muted-foreground">{new Date(job.created_at).toLocaleString()}</TableCell>
                  <TableCell className="text-muted-foreground">
                    {job.finished_at ? new Date(job.finished_at).toLocaleString() : "—"}
                  </TableCell>
                </TableRow>
              );
            })}
            {jobs.length === 0 ? (
              <TableRow>
                <TableCell colSpan={6} className="py-10 text-center text-muted-foreground">
                  {busy ? "Loading jobs…" : "No jobs yet."}
                </TableCell>
              </TableRow>
            ) : null}
          </TableBody>
        </Table>
      </div>

      <div className="row justify-between mt-4">
        <span className="muted small">
          {total === 0
            ? "0 jobs"
            : `${page * pageSize + 1}–${Math.min((page + 1) * pageSize, total)} of ${total} jobs`}
        </span>
        <div className="row">
          <label className="flex items-center gap-2 text-sm">
            Per page
            <SelectField
              value={String(pageSize)}
              onValueChange={(value) => {
                setPageSize(Number(value));
                setPage(0);
              }}
              className="w-[88px]"
              options={JOB_PAGE_SIZES.map((size) => ({ value: String(size), label: String(size) }))}
            />
          </label>
          <Button variant="outline" size="sm" disabled={page === 0} onClick={() => setPage(page - 1)}>
            Previous
          </Button>
          <span className="muted small">
            Page {page + 1} of {pageCount}
          </span>
          <Button
            variant="outline"
            size="sm"
            disabled={page + 1 >= pageCount}
            onClick={() => setPage(page + 1)}
          >
            Next
          </Button>
        </div>
      </div>
    </section>
  );
}

function AuditLog({ onError }: { onError: (message: string) => void }) {
  const [actors, setActors] = useState<string[]>([]);
  const [actions, setActions] = useState<string[]>([]);
  const [actorOptions, setActorOptions] = useState<string[]>([]);
  const [actionOptions, setActionOptions] = useState<string[]>([]);
  const [objectId, setObjectId] = useState("");
  const [status, setStatus] = useState("");
  const [from, setFrom] = useState("");
  const [to, setTo] = useState("");
  const [rows, setRows] = useState<AuditRow[]>([]);
  const [hasMore, setHasMore] = useState(false);
  const [busy, setBusy] = useState(false);

  const loadFilterOptions = async () => {
    try {
      const response = await api<AuditFilterOptions>("/audit/filters");
      setActorOptions(response.actors);
      setActionOptions(response.actions);
    } catch (caught) {
      onError(caught instanceof Error ? caught.message : String(caught));
    }
  };

  const fetchPage = async (
    offset: number,
    append: boolean,
    filters = { actors, actions, objectId, status, from, to },
  ) => {
    setBusy(true);
    try {
      const params = new URLSearchParams({ limit: "50", offset: String(offset) });
      for (const actor of filters.actors) params.append("actor", actor);
      for (const action of filters.actions) params.append("action", action);
      if (filters.objectId.trim()) params.set("objectId", filters.objectId.trim());
      if (filters.status.trim()) params.set("status", filters.status.trim());
      if (filters.from) params.set("from", new Date(filters.from).toISOString());
      if (filters.to) params.set("to", new Date(filters.to).toISOString());
      const response = await api<AuditPage>(`/audit?${params.toString()}`);
      setRows((current) => (append ? [...current, ...response.audit] : response.audit));
      setHasMore(response.has_more);
    } catch (caught) {
      onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  useEffect(() => {
    void fetchPage(0, false);
    void loadFilterOptions();
  }, []);

  const clearFilters = () => {
    const cleared = { actors: [], actions: [], objectId: "", status: "", from: "", to: "" };
    setActors(cleared.actors);
    setActions(cleared.actions);
    setObjectId(cleared.objectId);
    setStatus(cleared.status);
    setFrom(cleared.from);
    setTo(cleared.to);
    void fetchPage(0, false, cleared);
  };

  const hasFilters =
    actors.length > 0 ||
    actions.length > 0 ||
    objectId.trim() !== "" ||
    status.trim() !== "" ||
    from !== "" ||
    to !== "";

  return (
    <section>
      <div className="section-head">
        <div>
          <h2>Audit log</h2>
          <p className="muted text-sm">
            Every API action, including reads, denials, and failures. Health and metrics probes are excluded.
          </p>
        </div>
      </div>

      <form
        className="card"
        onSubmit={(event) => {
          event.preventDefault();
          void fetchPage(0, false);
        }}
      >
        <div className="grid-3">
          <label>
            Actor
            <MultiSelect
              value={actors}
              options={actorOptions}
              onChange={setActors}
              placeholder="All actors"
            />
          </label>
          <label>
            Action
            <MultiSelect
              value={actions}
              options={actionOptions}
              onChange={setActions}
              placeholder="All actions"
            />
          </label>
          <label>
            Object ID
            <Input value={objectId} onChange={(event) => setObjectId(event.target.value)} placeholder="resource id" />
          </label>
        </div>
        <div className="grid-3">
          <label>
            Status
            <Input
              inputMode="numeric"
              value={status}
              onChange={(event) => setStatus(event.target.value.replace(/[^0-9]/g, ""))}
              placeholder="e.g. 403"
            />
          </label>
          <label>
            From
            <Input type="datetime-local" value={from} onChange={(event) => setFrom(event.target.value)} />
          </label>
          <label>
            To
            <Input type="datetime-local" value={to} onChange={(event) => setTo(event.target.value)} />
          </label>
        </div>
        <div className="row">
          <Button type="submit" disabled={busy}>
            Apply filters
          </Button>
          <Button
            variant="outline"
            type="button"
            disabled={busy}
            onClick={() => {
              void fetchPage(0, false);
              void loadFilterOptions();
            }}
          >
            <RefreshCw className="h-4 w-4" />
            Refresh
          </Button>
          {hasFilters ? (
            <Button type="button" variant="ghost" disabled={busy} onClick={clearFilters}>
              <X className="h-4 w-4" />
              Clear filters
            </Button>
          ) : null}
        </div>
      </form>

      <Table wrapperClassName="mt-6">
        <TableHeader>
          <TableRow>
            <TableHead>Time</TableHead>
            <TableHead>Actor</TableHead>
            <TableHead>Action</TableHead>
            <TableHead>Request</TableHead>
            <TableHead>Status</TableHead>
            <TableHead>Object</TableHead>
            <TableHead>Duration</TableHead>
            <TableHead>Detail</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {rows.map((row) => (
            <TableRow key={row.id}>
              <TableCell className="whitespace-nowrap text-muted-foreground">
                {new Date(row.ts).toLocaleString()}
              </TableCell>
              <TableCell>
                <div className="font-medium">{row.actor}</div>
                <div className="text-xs text-muted-foreground">
                  {row.role ?? "no role"} · {row.auth_mode ?? "unknown mode"}
                </div>
              </TableCell>
              <TableCell className="font-mono text-xs">{row.action}</TableCell>
              <TableCell>
                <div className="font-mono text-xs">{row.method ?? ""}</div>
                <div className="text-xs text-muted-foreground">{row.path ?? ""}</div>
              </TableCell>
              <TableCell>
                <UiBadge
                  variant={
                    row.status === null
                      ? "muted"
                      : row.status < 400
                        ? "success"
                        : row.status < 500
                          ? "warning"
                          : "destructive"
                  }
                >
                  {row.status ?? "—"}
                </UiBadge>
              </TableCell>
              <TableCell className="text-xs">
                <div>{row.object_type ?? "—"}</div>
                <div className="text-muted-foreground">{row.object_id ?? ""}</div>
              </TableCell>
              <TableCell className="whitespace-nowrap text-xs text-muted-foreground">
                {row.duration_ms === null ? "—" : `${row.duration_ms} ms`}
              </TableCell>
              <TableCell className="max-w-[320px] align-top">
                {row.detail ? (
                  <details>
                    <summary className="cursor-pointer text-xs text-muted-foreground">view</summary>
                    <pre className="mt-2 max-h-40 overflow-auto whitespace-pre-wrap break-all rounded bg-muted p-2 text-xs">
                      {JSON.stringify(row.detail, null, 2)}
                    </pre>
                  </details>
                ) : (
                  <span className="text-muted-foreground">—</span>
                )}
              </TableCell>
            </TableRow>
          ))}
          {rows.length === 0 ? (
            <TableRow>
              <TableCell colSpan={8} className="py-10 text-center text-muted-foreground">
                {busy ? "Loading audit events…" : "No audit events match these filters."}
              </TableCell>
            </TableRow>
          ) : null}
        </TableBody>
      </Table>

      {hasMore ? (
        <div className="row mt-4">
          <Button variant="outline" disabled={busy} onClick={() => void fetchPage(rows.length, true)}>
            Load more
          </Button>
        </div>
      ) : null}
    </section>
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

function StreamPicker(props: {
  streams: StreamSchema[];
  choices: Record<string, StreamChoice>;
  setChoices: (update: (previous: Record<string, StreamChoice>) => Record<string, StreamChoice>) => void;
  busy?: boolean;
  columnFooterNote?: string;
}) {
  const [columnDialogKey, setColumnDialogKey] = useState<string | null>(null);
  const update = (key: string, patch: Partial<StreamChoice>) => {
    props.setChoices((previous) => {
      const current = previous[key]!;
      const next = { ...current, ...patch };
      // CDC replays the recent log on each bounded run, so the destination must dedupe by key.
      if (patch.read === "cdc" && current.read !== "cdc" && next.write === "append") {
        next.write = "append_deduped";
      }
      return { ...previous, [key]: next };
    });
  };
  const allSelected =
    props.streams.length > 0 && props.streams.every((stream) => props.choices[keyOf(stream)]?.enabled);
  const toggleAll = (checked: boolean) => {
    props.setChoices((previous) => {
      const next = { ...previous };
      for (const stream of props.streams) {
        const key = keyOf(stream);
        next[key] = { ...next[key]!, enabled: checked };
      }
      return next;
    });
  };
  const columnStream = columnDialogKey
    ? props.streams.find((stream) => keyOf(stream) === columnDialogKey)
    : undefined;
  const columnChoice = columnDialogKey ? props.choices[columnDialogKey] : undefined;
  return (
    <div className="stream-picker">
      <div className="streams">
        <Table wrapperClassName="overflow-visible">
          <TableHeader>
            <TableRow>
              <TableHead>
                <Checkbox checked={allSelected} onCheckedChange={(checked) => toggleAll(checked === true)} />
              </TableHead>
              <TableHead>Stream</TableHead>
              <TableHead>Read</TableHead>
              <TableHead>Write</TableHead>
              <TableHead>Cursor</TableHead>
              <TableHead>Primary key</TableHead>
              <TableHead>Columns</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {props.streams.map((stream) => {
              const key = keyOf(stream);
              const choice = props.choices[key]!;
              const columns = streamColumnState(stream, choice);
              const errors = choice.enabled ? validateStreamChoice(stream, choice) : [];
              return (
                <Fragment key={key}>
                  <TableRow>
                  <TableCell>
                    <Checkbox checked={choice.enabled} onCheckedChange={(checked) => update(key, { enabled: checked === true })} />
                  </TableCell>
                  <TableCell>{key}</TableCell>
                  <TableCell>
                    <SelectField
                      value={choice.read}
                      onValueChange={(value) => update(key, { read: value })}
                      className="min-w-[140px]"
                      options={stream.supportedReadModes.map((mode) => ({
                        value: mode,
                        label: modeLabel(READ_MODES, mode),
                      }))}
                    />
                  </TableCell>
                  <TableCell>
                    <SelectField
                      value={choice.write}
                      onValueChange={(value) => update(key, { write: value })}
                      className="min-w-[170px]"
                      options={WRITE_MODES.map((mode) => ({ value: mode.value, label: mode.label }))}
                    />
                  </TableCell>
                  <TableCell>
                    <SelectField
                      value={choice.cursor}
                      onValueChange={(value) => update(key, { cursor: value })}
                      placeholder="None"
                      className="min-w-[130px]"
                      options={stream.cursorFields.map((field) => ({ value: field, label: field }))}
                    />
                  </TableCell>
                  <TableCell>
                    <PrimaryKeyPicker
                      value={choice.pk}
                      fields={Object.keys(stream.jsonSchema.properties ?? {})}
                      onChange={(value) => update(key, { pk: value })}
                    />
                  </TableCell>
                  <TableCell>
                    <Button
                      type="button"
                      variant="outline"
                      size="sm"
                      className="min-w-[155px] justify-between gap-2"
                      title="Advanced column configuration"
                      aria-label={`Advanced column configuration for ${key}`}
                      disabled={props.busy}
                      onClick={() => setColumnDialogKey(key)}
                    >
                      <span className="flex min-w-0 items-center gap-2">
                        <Columns3 className="h-4 w-4 shrink-0" />
                        <span className="truncate">
                          {columns.selectedFields === null
                            ? `All ${columns.fields.length} columns`
                            : `${columns.selectedFields.length} of ${columns.fields.length} columns`}
                        </span>
                      </span>
                      <ChevronDown className="h-4 w-4 shrink-0" />
                    </Button>
                  </TableCell>
                </TableRow>
                {errors.length > 0 ? (
                  <TableRow>
                    <TableCell colSpan={7}>
                      <p className="error small">{errors.join(" ")}</p>
                    </TableCell>
                  </TableRow>
                ) : null}
                </Fragment>
              );
            })}
          </TableBody>
        </Table>
      </div>
      {columnStream && columnChoice && columnDialogKey ? (
        <ColumnConfigDialog
          key={columnDialogKey}
          namespace={columnStream.namespace}
          stream={columnStream.name}
          jsonSchema={columnStream.jsonSchema}
          selectedFields={columnChoice.selectedFields}
          columnRenames={columnChoice.columnRenames}
          requiredFields={requiredColumnsForChoice(columnChoice)}
          busy={props.busy}
          applyLabel="Apply columns"
          footerNote={props.columnFooterNote ?? "Column settings apply when you add the stream."}
          onClose={() => setColumnDialogKey(null)}
          onApply={(selection) => {
            update(columnDialogKey, selection);
            setColumnDialogKey(null);
          }}
        />
      ) : null}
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
            <dd>Select one or more columns used to identify rows for dedupe, upsert, and delete handling.</dd>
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
  const [key, setKey] = useState("");
  const [name, setName] = useState("");
  const [value, setValue] = useState("");
  const [kind, setKind] = useState<SecretKind>("string");
  const [description, setDescription] = useState("");
  const [busy, setBusy] = useState(false);
  const [editing, setEditing] = useState<SecretInfo | null>(null);
  const [formRequested, setFormRequested] = useState(false);
  const [emptyDismissed, setEmptyDismissed] = useState(false);
  const formOpen = formRequested || (props.secrets.length === 0 && !emptyDismissed);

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
              </p>
            </div>
            <Button onClick={openForm}>
              <Plus className="h-4 w-4" />
              Add secret
            </Button>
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
                  <TableCell colSpan={6} className="py-10 text-center text-muted-foreground">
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

const TERMINAL_JOB_STATUSES: Partial<Record<Job["status"], true>> = {
  succeeded: true,
  failed: true,
  cancelled: true,
};

function JobLogs({ jobId }: { jobId: string }) {
  const [lines, setLines] = useState<LogLine[]>([]);
  const [job, setJob] = useState<Job | null>(null);
  const [attempts, setAttempts] = useState<JobAttempt[]>([]);
  const [now, setNow] = useState(() => Date.now());
  const status = job?.status ?? "";
  const [confirmCancel, setConfirmCancel] = useState(false);
  const [cancelState, setCancelState] = useState<"idle" | "requesting" | "requested">("idle");
  const [cancelMessage, setCancelMessage] = useState<string | null>(null);
  const pane = useRef<HTMLPreElement>(null);
  const stickToBottom = useRef(true);
  const initialScroll = useRef(true);
  const lastScrollTop = useRef(0);
  const canCancel = ["pending", "claimed", "running"].includes(status);
  const startedAt = job?.started_at ? new Date(job.started_at).toLocaleString() : "—";
  const finishedAt = job?.finished_at ? new Date(job.finished_at).toLocaleString() : null;
  const errors = attempts
    .filter((attempt) => attempt.status === "failed" || attempt.status === "cancelled")
    .map((attempt) => ({
      key: `attempt-${attempt.n}`,
      tone: attempt.status === "failed" ? ("failed" as const) : ("cancelled" as const),
      title: `Attempt ${attempt.n} · ${attempt.status}`,
      message:
        attempt.status === "cancelled"
          ? attempt.error_message && attempt.error_message !== "cancelled"
            ? attempt.error_message
            : "Cancelled"
          : attempt.error_message ?? "No error message recorded",
    }));
  if (errors.length === 0 && job?.error_message) {
    errors.push({
      key: "job",
      tone: job.status === "cancelled" ? ("cancelled" as const) : ("failed" as const),
      title: job.status === "cancelled" ? "Job cancelled" : "Job error",
      message: job.status === "cancelled" ? "Cancelled" : job.error_message,
    });
  }

  useEffect(() => {
    if (!canCancel) {
      setConfirmCancel(false);
      if (cancelState === "requested") {
        setCancelState("idle");
        setCancelMessage(status === "cancelled" ? "Job stopped." : "Job finished before it could be stopped.");
      }
    }
  }, [canCancel, cancelState, status]);

  useEffect(() => {
    setLines([]);
    setJob(null);
    setAttempts([]);
    setNow(Date.now());
    setConfirmCancel(false);
    setCancelState("idle");
    setCancelMessage(null);
    stickToBottom.current = true;
    initialScroll.current = true;
    lastScrollTop.current = 0;
    const jobUrl = `/jobs/${jobId}`;
    let after = 0;
    let stopped = false;
    let busy = false;
    let timer: number | undefined;

    const drain = async (): Promise<LogLine[]> => {
      const collected: LogLine[] = [];
      for (;;) {
        const response = await api<{ logs: LogLine[] }>(`/jobs/${jobId}/logs?after=${after}&limit=2000`);
        if (response.logs.length === 0) break;
        after = response.logs[response.logs.length - 1]!.id;
        collected.push(...response.logs);
        if (response.logs.length < 2000) break;
      }
      return collected;
    };
    const stop = () => {
      if (timer !== undefined) {
        window.clearInterval(timer);
        timer = undefined;
      }
    };

    const tick = async () => {
      if (busy) return;
      busy = true;
      try {
        const [logResponse, jobResponse] = await Promise.all([
          api<{ logs: LogLine[] }>(`/jobs/${jobId}/logs?after=${after}&limit=2000`),
          api<JobDetail>(jobUrl),
        ]);
        if (stopped) return;
        if (logResponse.logs.length > 0) {
          after = logResponse.logs[logResponse.logs.length - 1]!.id;
          setLines((previous) => [...previous, ...logResponse.logs]);
        }
        setJob(jobResponse.job);
        setAttempts(jobResponse.attempts ?? []);
        if (!TERMINAL_JOB_STATUSES[jobResponse.job.status]) return;

        stop();
        // The worker writes its final line just after the terminal status; let it flush.
        const flush = Promise.withResolvers<void>();
        setTimeout(flush.resolve, 500);
        await flush.promise;
        if (stopped) return;
        const [remaining, finalJob] = await Promise.all([drain(), api<JobDetail>(jobUrl)]);
        if (stopped) return;
        if (remaining.length > 0) setLines((previous) => [...previous, ...remaining]);
        setJob(finalJob.job);
        setAttempts(finalJob.attempts ?? []);
      } catch {
        // transient
      } finally {
        busy = false;
      }
    };

    const start = async () => {
      try {
        const jobResponse = await api<JobDetail>(jobUrl);
        if (stopped) return;
        setJob(jobResponse.job);
        setAttempts(jobResponse.attempts ?? []);
        if (TERMINAL_JOB_STATUSES[jobResponse.job.status]) {
          const logs = await drain();
          if (stopped) return;
          setLines(logs);
          return;
        }
        timer = window.setInterval(() => void tick(), 1000);
        await tick();
      } catch {
        if (!stopped && timer === undefined) timer = window.setInterval(() => void tick(), 1000);
      }
    };
    void start();
    return () => {
      stopped = true;
      stop();
    };
  }, [jobId]);

  // Tick the displayed duration every second for active jobs, independent of log polling.
  useEffect(() => {
    if (!job?.started_at || (status !== "running" && status !== "claimed")) return;
    setNow(Date.now());
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, [job?.started_at, status]);

  const cancelJob = async () => {
    setCancelState("requesting");
    setCancelMessage(null);
    try {
      const result = await api<{ cancelled: boolean }>(`/jobs/${jobId}/cancel`, { method: "POST" });
      setConfirmCancel(false);
      if (result.cancelled) {
        setCancelState("requested");
        setCancelMessage("Cancellation requested. Waiting for the current batch to finish…");
      } else {
        setCancelState("idle");
        setCancelMessage("Job already finished.");
      }
    } catch (caught) {
      setCancelState("idle");
      setConfirmCancel(false);
      setCancelMessage(caught instanceof Error ? caught.message : String(caught));
    }
  };

  useEffect(() => {
    const element = pane.current;
    if (!element || lines.length === 0) return;
    if (initialScroll.current) {
      element.scrollTop = element.scrollHeight;
      initialScroll.current = false;
      stickToBottom.current = true;
      lastScrollTop.current = element.scrollTop;
      return;
    }
    if (!stickToBottom.current) return;
    element.scrollTop = element.scrollHeight;
  }, [lines]);

  return (
    <div className="flex h-full min-h-0 flex-col">
      <div className="section-head shrink-0">
        <div>
          <div className="flex flex-wrap items-center gap-3">
            <h2>Logs</h2>
            <StatusBadge status={status || "pending"} />
            <span className="muted small">
              Duration{" "}
              <span className="mono text-foreground">{job ? jobDuration(job, now) : "—"}</span>
            </span>
          </div>
          <p className="muted small mt-1 flex flex-wrap items-center gap-x-3 gap-y-1">
            <span>
              Started <span className="mono text-foreground">{startedAt}</span>
            </span>
            {finishedAt ? (
              <>
                <span aria-hidden="true" className="text-muted-foreground/50">
                  |
                </span>
                <span>
                  Ended <span className="mono text-foreground">{finishedAt}</span>
                </span>
              </>
            ) : null}
          </p>
          {job &&
          (job.status === "running" || job.status === "claimed" || (job.progress_done ?? 0) > 0) ? (
            <JobProgress
              done={job.progress_done}
              total={job.progress_total}
              status={job.status}
              attempt={job.attempt_number}
            />
          ) : null}
        </div>
        <div className="row">
          {canCancel ? (
            <Button
              variant="destructive"
              size="sm"
              onClick={() => setConfirmCancel(true)}
              disabled={cancelState !== "idle"}
            >
              {cancelState === "requesting" ? <Loader2 className="h-4 w-4 animate-spin" /> : null}
              {cancelState === "idle" ? "Stop job" : "Cancelling…"}
            </Button>
          ) : null}
          <span className="muted mono small">{jobId}</span>
        </div>
      </div>
      {confirmCancel ? (
        <div className="mb-3 shrink-0 rounded-lg border border-destructive/30 bg-destructive/10 p-4 text-sm">
          <p className="font-medium">Stop this job?</p>
          <p className="mt-1 text-muted-foreground">
            It stops after the current batch. Data already written stays in the destination; the next run
            resumes or restarts depending on the write mode.
          </p>
          <div className="mt-3 flex flex-wrap justify-end gap-2">
            <Button
              variant="outline"
              size="sm"
              onClick={() => setConfirmCancel(false)}
              disabled={cancelState === "requesting"}
            >
              Keep running
            </Button>
            <Button
              variant="destructive"
              size="sm"
              onClick={() => void cancelJob()}
              disabled={cancelState === "requesting"}
            >
              {cancelState === "requesting" ? "Stopping…" : "Stop job"}
            </Button>
          </div>
        </div>
      ) : cancelMessage ? (
        <p className="mb-3 shrink-0 text-sm text-muted-foreground">{cancelMessage}</p>
      ) : null}
      <pre
        ref={pane}
        className="logs min-h-0 flex-1 overscroll-contain"
        onScroll={(event) => {
          const element = event.currentTarget;
          const atBottom = element.scrollHeight - element.scrollTop - element.clientHeight < 48;
          if (atBottom) {
            stickToBottom.current = true;
          } else if (element.scrollTop < lastScrollTop.current) {
            stickToBottom.current = false;
          }
          lastScrollTop.current = element.scrollTop;
        }}
      >
        {lines.map((line) => (
          <div key={line.id}>
            <span className="py-10 text-center text-muted-foreground">{new Date(line.ts).toLocaleTimeString()}</span>{" "}
            <span className={`level-${line.level}`}>{line.level}</span> {line.message}
          </div>
        ))}
        {lines.length === 0 ? <span className="py-10 text-center text-muted-foreground">Waiting for logs…</span> : null}
      </pre>
      {errors.length > 0 ? (
        <div className="mt-4 max-h-[40vh] shrink-0 space-y-3 overflow-auto overscroll-contain">
          {errors.map((entry) => (
            <div
              key={entry.key}
              className={
                entry.tone === "failed"
                  ? "rounded-lg border border-destructive/30 bg-destructive/10 p-4"
                  : "rounded-lg border bg-muted/40 p-4"
              }
            >
              <h3
                className={
                  entry.tone === "failed"
                    ? "text-sm font-semibold text-destructive"
                    : "text-sm font-semibold text-muted-foreground"
                }
              >
                {entry.title}
              </h3>
              <pre
                className={
                  entry.tone === "failed"
                    ? "mt-2 max-h-[20vh] overflow-auto overscroll-contain whitespace-pre-wrap break-words rounded-md border border-destructive/20 bg-background/70 p-3 font-mono text-xs leading-5 text-destructive"
                    : "mt-2 max-h-[20vh] overflow-auto overscroll-contain whitespace-pre-wrap break-words rounded-md border bg-background/70 p-3 font-mono text-xs leading-5"
                }
              >
                {entry.message}
              </pre>
            </div>
          ))}
        </div>
      ) : null}
    </div>
  );
}

const FALLBACK_TIMEZONES = [
  "UTC",
  "Asia/Singapore",
  "Asia/Hong_Kong",
  "Asia/Tokyo",
  "Asia/Seoul",
  "Asia/Kolkata",
  "Asia/Dubai",
  "Europe/London",
  "Europe/Berlin",
  "Europe/Paris",
  "America/New_York",
  "America/Chicago",
  "America/Denver",
  "America/Los_Angeles",
  "Australia/Sydney",
  "Pacific/Auckland",
];

const supportedTimezones =
  typeof Intl.supportedValuesOf === "function" ? Intl.supportedValuesOf("timeZone") : FALLBACK_TIMEZONES;
const CRON_TIMEZONES = [
  "UTC",
  "Asia/Singapore",
  ...supportedTimezones.filter((zone) => zone !== "UTC" && zone !== "Asia/Singapore"),
];

function formatCronRun(date: Date, timezone: string): string {
  return new Intl.DateTimeFormat(undefined, {
    timeZone: timezone,
    weekday: "short",
    year: "numeric",
    month: "short",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
    timeZoneName: "short",
  }).format(date);
}

function ScheduleEditor(props: { value: Schedule; onChange: (value: Schedule) => void }) {
  const { value, onChange } = props;
  const timezones = useMemo(() => {
    const primary = ["UTC", "Asia/Singapore"];
    const rest = new Set(CRON_TIMEZONES.filter((zone) => !primary.includes(zone)));
    if (value.type === "cron" && !primary.includes(value.timezone)) rest.add(value.timezone);
    return [
      ...primary.map((zone) => ({ value: zone, label: zone, group: "Primary" })),
      ...[...rest]
        .sort((left, right) => left.localeCompare(right))
        .map((zone) => ({ value: zone, label: zone, group: "Other timezones" })),
    ];
  }, [value]);
  const [cronPreview, setCronPreview] = useState<{ runs: string[]; error: string | null }>({
    runs: [],
    error: null,
  });
  useEffect(() => {
    let cancelled = false;
    if (value.type !== "cron") {
      setCronPreview({ runs: [], error: null });
      return;
    }
    if (!value.expression.trim()) {
      setCronPreview({ runs: [], error: "Enter a cron expression." });
      return;
    }
    void import("cron-parser")
      .then(({ CronExpressionParser }) => {
        if (cancelled) return;
        try {
          const interval = CronExpressionParser.parse(value.expression, {
            currentDate: new Date(),
            tz: value.timezone,
          });
          setCronPreview({
            runs: Array.from({ length: 5 }, () => formatCronRun(interval.next().toDate(), value.timezone)),
            error: null,
          });
        } catch (caught) {
          setCronPreview({
            runs: [],
            error: caught instanceof Error ? caught.message : String(caught),
          });
        }
      })
      .catch((caught) => {
        if (!cancelled) {
          setCronPreview({
            runs: [],
            error: caught instanceof Error ? caught.message : String(caught),
          });
        }
      });
    return () => {
      cancelled = true;
    };
  }, [value]);
  return (
    <div className="grid-3">
      <label>
        Schedule
        <SelectField
          value={value.type}
          onValueChange={(mode) => {
            if (mode === "manual") onChange({ type: "manual" });
            else if (mode === "interval") onChange({ type: "interval", minutes: 15 });
            else onChange({ type: "cron", expression: "*/15 * * * *", timezone: "UTC" });
          }}
          options={[
            { value: "manual", label: "Manual" },
            { value: "interval", label: "Interval" },
            { value: "cron", label: "Cron" },
          ]}
        />
      </label>
      {value.type === "interval" ? (
        <label>
          Every (minutes)
          <Input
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
            <Input
              value={value.expression}
              onChange={(event) => onChange({ type: "cron", expression: event.target.value, timezone: value.timezone })}
            />
          </label>
          <label>
            Timezone
            <SelectField
              value={value.timezone}
              onValueChange={(timezone) => onChange({ type: "cron", expression: value.expression, timezone })}
              options={timezones}
            />
          </label>
          <div className="col-span-full">
            <p className="small muted">Next 5 runs</p>
            {cronPreview.error ? (
              <p className="small text-destructive">{cronPreview.error}</p>
            ) : (
              <ol className="mt-2 space-y-1 font-mono text-sm text-muted-foreground">
                {cronPreview.runs.map((run) => (
                  <li key={run}>{run}</li>
                ))}
              </ol>
            )}
          </div>
        </>
      ) : null}
    </div>
  );
}

function AddStreamsPanel(props: {
  connectionId: string;
  streams: StreamSchema[];
  onAdded: () => Promise<void>;
  onClose: () => void;
  onError: (message: string) => void;
}) {
  const [choices, setChoices] = useState<Record<string, StreamChoice>>(() => {
    const next: Record<string, StreamChoice> = {};
    for (const stream of props.streams) next[keyOf(stream)] = defaultStreamChoice(stream);
    return next;
  });
  const [busy, setBusy] = useState(false);
  const selected = Object.values(choices).filter((choice) => choice.enabled).length;
  const enabledStreams = props.streams.filter((stream) => choices[keyOf(stream)]?.enabled);
  const formErrors = [
    ...(selected === 0 ? ["Select at least one stream."] : []),
    ...enabledStreams.flatMap((stream) =>
      validateStreamChoice(stream, choices[keyOf(stream)]!).map((message) => `${keyOf(stream)}: ${message}`),
    ),
  ];

  const submit = async () => {
    setBusy(true);
    try {
      if (formErrors.length > 0) throw new Error(formErrors.join(" "));
      const streams = props.streams
        .filter((stream) => choices[keyOf(stream)]?.enabled)
        .map((stream) => streamSelectionFor(stream, choices[keyOf(stream)]!, { selected: true }));
      if (streams.length === 0) throw new Error("select at least one stream");
      await api(`/connections/${props.connectionId}/streams`, {
        method: "POST",
        body: JSON.stringify({ streams }),
      });
      await props.onAdded();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="card">
      <div className="section-head">
        <h3>Add streams</h3>
        <Button type="button" variant="ghost" onClick={props.onClose}>
          Cancel
        </Button>
      </div>
      {props.streams.length === 0 ? (
        <p className="muted small">Every stream in the refreshed source catalog is already configured.</p>
      ) : (
        <>
          <p className="muted small">
            Select tables to add and optionally choose or rename columns before adding. The list is
            refreshed from the source when you open this panel.
          </p>
          <StreamPicker streams={props.streams} choices={choices} setChoices={setChoices} busy={busy} />
          {formErrors.length > 0 ? (
            <div className="error small">
              <p>Fix the following before adding streams:</p>
              <ul className="ml-4 list-disc">
                {formErrors.map((message) => (
                  <li key={message}>{message}</li>
                ))}
              </ul>
            </div>
          ) : null}
          <div className="row">
            <Button variant="default" disabled={busy || formErrors.length > 0} onClick={() => void submit()}>
              Add {selected} stream{selected === 1 ? "" : "s"}
            </Button>
          </div>
        </>
      )}
    </div>
  );
}

interface StreamDraft {
  namespace: string;
  stream: string;
  body: Record<string, unknown>;
  errors: string[];
}

function streamDraftKey(namespace: string, stream: string): string {
  return `${namespace}\u0000${stream}`;
}

function asConfigRecord(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

function configText(value: unknown): string {
  const record = asConfigRecord(value);
  return Object.keys(record).length === 0 ? "" : JSON.stringify(record, null, 2);
}

function triggerDestination(trigger: TriggerSummary): string {
  if (trigger.url.startsWith(SECRET_PREFIX)) return trigger.url;
  try {
    const url = new URL(trigger.url);
    return `${url.host}${url.pathname}`;
  } catch {
    return trigger.url;
  }
}

function parseObjectField(text: string, label: string): Record<string, unknown> | undefined {
  if (!text.trim()) return undefined;
  const parsed: unknown = JSON.parse(text);
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error(`${label} must be a JSON object`);
  }
  return parsed as Record<string, unknown>;
}

function EventTypeCheckboxes(props: {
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

interface BindingPayloadDraft {
  messageKey: string;
  messages: Record<string, string>;
  varsText: string;
  advancedTemplates: Record<string, unknown>;
  advancedTemplate?: unknown;
}

function emptyPayloadDraft(): BindingPayloadDraft {
  return {
    messageKey: "",
    messages: {},
    varsText: "",
    advancedTemplates: {},
    advancedTemplate: undefined,
  };
}

function payloadDraftFromBinding(binding: TriggerBinding): BindingPayloadDraft {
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

function payloadFromDraft(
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

function hasCustomPayload(binding: TriggerBinding): boolean {
  const payload = asConfigRecord(binding.payload);
  return (
    payload.message_key !== undefined ||
    Object.keys(asConfigRecord(payload.templates)).length > 0 ||
    payload.template !== undefined ||
    Object.keys(asConfigRecord(payload.vars)).length > 0
  );
}

function BindingPayloadFields(props: {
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

function BindingDetails(props: {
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

function TriggerEditor(props: {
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

function TriggerDeliveriesDrawer(props: {
  trigger: TriggerSummary;
  canEdit: boolean;
  onClose: () => void;
  onError: (message: string) => void;
}) {
  const [deliveries, setDeliveries] = useState<TriggerDelivery[]>([]);
  const [status, setStatus] = useState("");
  const [busy, setBusy] = useState(false);

  const load = useCallback(async () => {
    setBusy(true);
    try {
      const params = new URLSearchParams({ limit: "100" });
      if (status) params.set("status", status);
      const response = await api<{ deliveries: TriggerDelivery[] }>(
        `/triggers/${props.trigger.id}/deliveries?${params.toString()}`,
      );
      setDeliveries(response.deliveries);
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  }, [props.trigger.id, status, props.onError]);

  useEffect(() => {
    void load();
  }, [load]);

  const replay = async (delivery: TriggerDelivery) => {
    try {
      await api(`/triggers/${props.trigger.id}/deliveries/${delivery.id}/replay`, { method: "POST" });
      await load();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    }
  };

  return (
    <div className="fixed inset-0 z-50">
      <button
        type="button"
        aria-label="Close deliveries"
        className="absolute inset-0 bg-foreground/30 backdrop-blur-sm"
        onClick={props.onClose}
      />
      <aside
        role="dialog"
        aria-modal="true"
        aria-label="Trigger deliveries"
        className="absolute inset-y-0 right-0 flex w-full max-w-3xl flex-col border-l bg-background shadow-2xl"
      >
        <div className="flex items-start justify-between border-b px-5 py-4">
          <div>
            <h2 className="text-lg font-semibold">Deliveries</h2>
            <p className="text-xs text-muted-foreground">{props.trigger.name}</p>
          </div>
          <Button variant="ghost" size="icon" aria-label="Close" onClick={props.onClose}>
            <X className="h-4 w-4" />
          </Button>
        </div>
        <div className="flex items-center gap-3 border-b px-5 py-3">
          <SelectField
            value={status}
            onValueChange={setStatus}
            options={[
              { value: "", label: "All statuses" },
              { value: "pending", label: "Pending" },
              { value: "delivering", label: "Delivering" },
              { value: "delivered", label: "Delivered" },
              { value: "failed", label: "Retrying" },
              { value: "dead", label: "Dead" },
            ]}
          />
          {busy ? <Loader2 className="h-4 w-4 animate-spin" /> : null}
        </div>
        <div className="min-h-0 flex-1 overflow-auto p-5">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Status</TableHead>
                <TableHead>Attempts</TableHead>
                <TableHead>Code</TableHead>
                <TableHead>Error</TableHead>
                <TableHead>Created</TableHead>
                <TableHead />
              </TableRow>
            </TableHeader>
            <TableBody>
              {deliveries.map((delivery) => (
                <TableRow key={delivery.id}>
                  <TableCell><StatusBadge status={delivery.status} /></TableCell>
                  <TableCell className="tabular-nums">{delivery.attempts}</TableCell>
                  <TableCell className="tabular-nums">{delivery.last_status_code ?? "—"}</TableCell>
                  <TableCell className="max-w-[240px] truncate text-xs text-muted-foreground" title={delivery.last_error ?? ""}>
                    {delivery.last_error ?? "—"}
                  </TableCell>
                  <TableCell className="text-muted-foreground">
                    {new Date(delivery.created_at).toLocaleString()}
                  </TableCell>
                  <TableCell>
                    {props.canEdit && (delivery.status === "failed" || delivery.status === "dead") ? (
                      <Button size="sm" variant="outline" onClick={() => void replay(delivery)}>
                        <RefreshCw className="h-4 w-4" />
                        Replay
                      </Button>
                    ) : null}
                  </TableCell>
                </TableRow>
              ))}
              {deliveries.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={6} className="py-10 text-center text-muted-foreground">
                    No deliveries yet.
                  </TableCell>
                </TableRow>
              ) : null}
            </TableBody>
          </Table>
        </div>
      </aside>
    </div>
  );
}

function TriggersView(props: {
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

function ConnectionNotifications(props: {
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

function ConnectionDetail(props: {
  id: string;
  onClose: () => void;
  onChanged: () => Promise<void>;
  onError: (message: string) => void;
  canEdit: boolean;
  onOpenTriggers: () => void;
  secrets: SecretInfo[];
}) {
  const { id, onClose, onChanged, onError } = props;
  const [bundle, setBundle] = useState<ConnectionBundle | null>(null);
  const [evaluation, setEvaluation] = useState<SchemaEvaluation | null>(null);
  const [busy, setBusy] = useState(false);
  const [loading, setLoading] = useState(true);
  const [status, setStatus] = useState<"active" | "paused">("active");
  const [policy, setPolicy] = useState<ConnectionDetailRow["schema_policy"]>("manual");
  const [schedule, setSchedule] = useState<Schedule>({ type: "manual" });
  const [autoBackfill, setAutoBackfill] = useState(false);
  const [adding, setAdding] = useState(false);
  const [addCatalog, setAddCatalog] = useState<Catalog | null>(null);
  const [drafts, setDrafts] = useState<Record<string, StreamDraft>>({});
  const [savingAll, setSavingAll] = useState(false);
  const [selectionCommand, setSelectionCommand] = useState<{ selected: boolean; nonce: number } | null>(null);
  const activeIdRef = useRef<string | null>(id);
  const aliveRef = useRef(true);
  const loadSequence = useRef(0);

  useEffect(() => {
    aliveRef.current = true;
    return () => {
      aliveRef.current = false;
    };
  }, []);

  useEffect(() => {
    activeIdRef.current = id;
    return () => {
      if (activeIdRef.current === id) activeIdRef.current = null;
    };
  }, [id]);

  const isActive = useCallback(
    () => aliveRef.current && activeIdRef.current === id,
    [id],
  );

  const applyBundle = useCallback((next: ConnectionBundle) => {
    setBundle(next);
    setStatus(next.connection.status);
    setPolicy(next.connection.schema_policy);
    setSchedule(next.connection.schedule);
    setAutoBackfill(next.connection.auto_backfill);
    const keys = new Set(next.streams.map((stream) => streamDraftKey(stream.namespace, stream.stream)));
    setDrafts((previous) => {
      const remaining = Object.entries(previous).filter(([key]) => keys.has(key));
      return remaining.length === Object.keys(previous).length ? previous : Object.fromEntries(remaining);
    });
  }, []);

  const load = useCallback(async (): Promise<ConnectionBundle | null> => {
    if (!aliveRef.current || activeIdRef.current !== id) return null;
    const request = ++loadSequence.current;
    setLoading(true);
    try {
      const next = await api<ConnectionBundle>(`/connections/${id}`);
      if (!aliveRef.current || activeIdRef.current !== id || request !== loadSequence.current) return null;
      applyBundle(next);
      return next;
    } catch (caught) {
      if (!aliveRef.current || activeIdRef.current !== id || request !== loadSequence.current) return null;
      throw caught;
    } finally {
      if (aliveRef.current && activeIdRef.current === id && request === loadSequence.current) {
        setLoading(false);
      }
    }
  }, [id, applyBundle]);

  useEffect(() => {
    loadSequence.current += 1;
    setBundle(null);
    setEvaluation(null);
    setStatus("active");
    setPolicy("manual");
    setSchedule({ type: "manual" });
    setAutoBackfill(false);
    setAdding(false);
    setAddCatalog(null);
    setDrafts({});
    setSavingAll(false);
    setBusy(false);
    setSelectionCommand(null);
    setLoading(true);
    void load().catch((caught) => {
      if (aliveRef.current && activeIdRef.current === id && !(caught instanceof Unauthorized)) {
        onError(caught instanceof Error ? caught.message : String(caught));
      }
    });
    return () => {
      loadSequence.current += 1;
    };
  }, [id, load, onError]);

  const fail = useCallback(
    (caught: unknown) => {
      if (!isActive() || caught instanceof Unauthorized) return;
      onError(caught instanceof Error ? caught.message : String(caught));
    },
    [isActive, onError],
  );

  const reportError = useCallback(
    (message: string) => {
      if (isActive() && message !== "unauthorized") onError(message);
    },
    [isActive, onError],
  );

  const setAllStreamsSelected = (selected: boolean) => {
    setSelectionCommand((previous) => ({ selected, nonce: (previous?.nonce ?? 0) + 1 }));
  };

  const reportDraft = useCallback((key: string, draft: StreamDraft | null) => {
    if (!isActive()) return;
    setDrafts((previous) => {
      if (!draft) {
        if (!(key in previous)) return previous;
        const next = { ...previous };
        delete next[key];
        return next;
      }
      const existing = previous[key];
      if (
        existing &&
        JSON.stringify(existing.body) === JSON.stringify(draft.body) &&
        JSON.stringify(existing.errors) === JSON.stringify(draft.errors)
      ) {
        return previous;
      }
      return { ...previous, [key]: draft };
    });
  }, [isActive]);

  const saveAllStreams = async () => {
    if (!isActive() || loading || busy || !bundle || bundle.connection.id !== id) return;
    const pending = Object.values(drafts);
    if (pending.length === 0) return;
    if (pending.some((draft) => draft.errors.length > 0)) {
      fail("Fix the highlighted stream errors before saving.");
      return;
    }
    setSavingAll(true);
    try {
      for (const draft of pending) {
        if (!isActive()) return;
        await api(
          `/connections/${id}/streams/${encodeURIComponent(draft.namespace)}/${encodeURIComponent(draft.stream)}`,
          {
            method: "PATCH",
            body: JSON.stringify(draft.body),
          },
        );
        if (!isActive()) return;
      }
      setDrafts({});
      const next = await load();
      if (!isActive() || !next) return;
      await onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      if (isActive()) setSavingAll(false);
    }
  };

  const dirtyCount = Object.keys(drafts).length;
  const draftsInvalid = Object.values(drafts).some((draft) => draft.errors.length > 0);

  const saveSettings = async () => {
    if (!isActive() || loading || busy || !bundle || bundle.connection.id !== id) return;
    setBusy(true);
    try {
      await api(`/connections/${id}`, {
        method: "PATCH",
        body: JSON.stringify({ status, schemaPolicy: policy, schedule, autoBackfill }),
      });
      if (!isActive()) return;
      const next = await load();
      if (!isActive() || !next) return;
      await onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      if (isActive()) setBusy(false);
    }
  };

  const refreshSchema = async () => {
    if (!isActive() || loading || busy || !bundle || bundle.connection.id !== id) return;
    setBusy(true);
    try {
      const result = await api<SchemaEvaluation>(`/connections/${id}/discover`, { method: "POST" });
      if (!isActive()) return;
      setEvaluation(result);
      const next = await load();
      if (!isActive() || !next) return;
      await onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      if (isActive()) setBusy(false);
    }
  };

  const openAddStreams = async () => {
    if (!isActive() || loading || busy || !bundle || bundle.connection.id !== id) return;
    setBusy(true);
    try {
      const result = await api<SchemaEvaluation>(`/connections/${id}/discover`, { method: "POST" });
      if (!isActive()) return;
      setEvaluation(result);
      setAddCatalog(result.catalog);
      setAdding(true);
      const next = await load();
      if (!isActive() || !next) return;
      await onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      if (isActive()) setBusy(false);
    }
  };

  const applySchema = async () => {
    if (!isActive() || loading || busy || !bundle || bundle.connection.id !== id) return;
    setBusy(true);
    try {
      const result = await api<{ bundle: ConnectionBundle; evaluation: SchemaEvaluation }>(
        `/connections/${id}/schema/apply`,
        {
          method: "POST",
          body: JSON.stringify({ includeNewStreams: false }),
        },
      );
      if (!isActive()) return;
      applyBundle(result.bundle);
      setEvaluation(result.evaluation);
      const next = await load();
      if (!isActive() || !next) return;
      await onChanged();
    } catch (caught) {
      fail(caught);
    } finally {
      if (isActive()) setBusy(false);
    }
  };

  if (!bundle || bundle.connection.id !== id) {
    return (
      <section>
        <div className="section-head">
          <h2>Connection</h2>
          <Button type="button" variant="ghost" onClick={onClose}>
            <ArrowLeft className="h-4 w-4" />
            Back to connections
          </Button>
        </div>
        <div className="card">
          <p className="py-10 text-center text-muted-foreground">Loading connection…</p>
        </div>
      </section>
    );
  }

  const availableStreams = (addCatalog?.streams ?? []).filter(
    (stream) =>
      !bundle.streams.some(
        (row) => row.namespace === stream.namespace && row.stream === stream.name,
      ),
  );
  const controlsDisabled = loading || busy || bundle.connection.id !== id;
  const evaluationNeedsApply =
    evaluation !== null &&
    evaluation.status !== "applied" &&
    (evaluation.status === "pending" ||
      evaluation.status === "paused" ||
      evaluation.diff.changes.length > 0);
  const canApplySchema = Boolean(bundle.connection.pending_catalog) || evaluationNeedsApply;

  return (
    <div className="card detail">
      <div className="section-head">
        <div>
          <h3>
            {bundle.connection.name} <StatusBadge status={bundle.connection.status} />
          </h3>
          <p className="muted mt-1">
            {bundle.source.name} → {bundle.destination.name}
          </p>
        </div>
        <div className="flex flex-col items-end gap-2 text-right">
          <Button type="button" variant="ghost" onClick={onClose}>
            <ArrowLeft className="h-4 w-4" />
            Back to connections
          </Button>
          <span className="muted small">
            {bundle.connection.next_run_at
              ? `next run ${new Date(bundle.connection.next_run_at).toLocaleString()}`
              : "manual schedule"}
          </span>
        </div>
      </div>

      <div className="grid-3">
        <label>
          Status
          <SelectField
            value={status}
            onValueChange={(value) => setStatus(value as "active" | "paused")}
            options={[
              { value: "active", label: "Active" },
              { value: "paused", label: "Paused" },
            ]}
          />
        </label>
        <label>
          Schema policy
          <SelectField
            value={policy}
            onValueChange={(value) => setPolicy(value as ConnectionDetailRow["schema_policy"])}
            options={[
              { value: "manual", label: "Manual approval" },
              { value: "propagate_fields", label: "Propagate field changes" },
              { value: "propagate_all", label: "Propagate fields and streams" },
              { value: "pause", label: "Pause on any change" },
            ]}
          />
        </label>
        <label className="checkbox">
          <Checkbox checked={autoBackfill} onCheckedChange={(checked) => setAutoBackfill(checked === true)} />
          backfill new columns
        </label>
      </div>
      <ScheduleEditor value={schedule} onChange={setSchedule} />
      <div className="row">
        <Button disabled={controlsDisabled} onClick={() => void saveSettings()}>
          Save settings
        </Button>
        <Button variant="outline" disabled={controlsDisabled} onClick={() => void refreshSchema()}>
          <RefreshCw className="h-4 w-4" />
          Refresh schema
        </Button>
        <Button variant="outline" disabled={controlsDisabled} onClick={() => void openAddStreams()}>
          <Plus className="h-4 w-4" />
          Add streams
        </Button>
        {canApplySchema ? (
          <Button disabled={controlsDisabled} onClick={() => void applySchema()}>
            Apply pending changes
          </Button>
        ) : null}
      </div>

      {adding ? (
        <AddStreamsPanel
          connectionId={id}
          streams={availableStreams}
          onAdded={async () => {
            if (!isActive()) return;
            const next = await load();
            if (!isActive() || !next) return;
            await onChanged();
            if (!isActive()) return;
            setAdding(false);
            setAddCatalog(null);
          }}
          onClose={() => setAdding(false)}
          onError={reportError}
        />
      ) : null}

      {evaluation ? (
        <div className="diff">
          <div className="row">
            <strong>Schema check:</strong> <StatusBadge status={evaluation.status} />
            <span className="muted small">
              {evaluation.diff.changes.length} changes
              {evaluation.diff.breaking ? " (breaking)" : ""}
            </span>
            {evaluationNeedsApply ? (
              <Button
                variant="outline"
                size="sm"
                disabled={controlsDisabled}
                onClick={() => void applySchema()}
              >
                Apply
              </Button>
            ) : null}
          </div>
          {evaluation.diff.changes.length > 0 ? (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Change</TableHead>
                  <TableHead>Stream</TableHead>
                  <TableHead>Field</TableHead>
                  <TableHead>Breaking</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {evaluation.diff.changes.map((change, index) => (
                  <TableRow key={`${change.kind}-${change.stream}-${change.field ?? index}`}>
                    <TableCell>{change.kind}</TableCell>
                    <TableCell>{change.stream}</TableCell>
                    <TableCell>{change.field ?? ""}</TableCell>
                    <TableCell>{change.breaking ? "yes" : "no"}</TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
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

      <div className="row flex-wrap items-center justify-between gap-3">
        <p className="muted small">
          Turning a stream off skips it but keeps its settings. Use the remove button to delete the
          stream configuration and checkpoint.
        </p>
        <Button
          size="sm"
          disabled={controlsDisabled || savingAll || dirtyCount === 0 || draftsInvalid}
          onClick={() => void saveAllStreams()}
        >
          {savingAll ? "Saving…" : dirtyCount > 0 ? `Save all (${dirtyCount})` : "Save all"}
        </Button>
        <div className="row gap-2">
          <Button
            variant="outline"
            size="sm"
            disabled={savingAll || bundle.streams.length === 0}
            onClick={() => setAllStreamsSelected(true)}
          >
            Enable all
          </Button>
          <Button
            variant="outline"
            size="sm"
            disabled={savingAll || bundle.streams.length === 0}
            onClick={() => setAllStreamsSelected(false)}
          >
            Disable all
          </Button>
        </div>
      </div>
      {draftsInvalid ? (
        <p className="error small">Fix the highlighted stream errors before saving.</p>
      ) : null}

      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Sync</TableHead>
            <TableHead>Stream</TableHead>
            <TableHead>Read</TableHead>
            <TableHead>Write</TableHead>
            <TableHead>Cursor</TableHead>
            <TableHead>Primary key</TableHead>
            <TableHead>Columns</TableHead>
            <TableHead>Hashed fields</TableHead>
            <TableHead>Delete mode</TableHead>
            <TableHead />
          </TableRow>
        </TableHeader>
        <TableBody>
          {bundle.streams.map((row) => {
            const discovered = bundle.connection.discovered_catalog?.streams.find(
              (stream) => stream.namespace === row.namespace && stream.name === row.stream,
            );
            return (
              <StreamEditorRow
                key={`${row.namespace}.${row.stream}`}
                connectionId={id}
                row={row}
                canRemove={bundle.streams.length > 1}
                savingAll={savingAll}
                selectionCommand={selectionCommand}
                supportedReadModes={discovered?.supportedReadModes ?? []}
                discoveredPrimaryKey={discovered?.primaryKey ?? []}
                onDraftChange={reportDraft}
                onSaved={async () => {
                  if (!isActive()) return;
                  const next = await load();
                  if (!isActive() || !next) return;
                  await onChanged();
                }}
                onError={reportError}
              />
            );
          })}
        </TableBody>
      </Table>
      <ModeGuide includeDelete />

      <ConnectionNotifications
        connectionId={id}
        canEdit={props.canEdit}
        onOpenTriggers={props.onOpenTriggers}
        secrets={props.secrets}
        onError={reportError}
      />
    </div>
  );
}

function ColumnConfigDialog(props: {
  namespace: string;
  stream: string;
  jsonSchema: StreamConfigRow["schema"];
  selectedFields: string[] | null;
  columnRenames: Record<string, string>;
  requiredFields: string[];
  busy?: boolean;
  applyDisabled?: boolean;
  applyLabel: string;
  footerNote: string;
  onClose: () => void;
  onApply: (selection: ColumnSelection) => void;
}) {
  const fields = useMemo(() => Object.keys(props.jsonSchema.properties ?? {}), [props.jsonSchema]);
  const [selectedColumns, setSelectedColumns] = useState<string[] | null>(props.selectedFields);
  const [columnNames, setColumnNames] = useState<Record<string, string>>(() =>
    Object.fromEntries(fields.map((field) => [field, props.columnRenames[field] ?? field])),
  );
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent): void => {
      if (event.key === "Escape") props.onClose();
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [props.onClose]);

  const requiredFields = useMemo(() => {
    const required = new Set(props.requiredFields);
    return fields.filter((field) => required.has(field));
  }, [fields, props.requiredFields]);
  const selectedColumnsForSync = useMemo(() => {
    const chosen = selectedColumns === null ? fields : fields.filter((field) => selectedColumns.includes(field));
    return fields.filter((field) => chosen.includes(field) || requiredFields.includes(field));
  }, [fields, selectedColumns, requiredFields]);
  const columnRenames = useMemo(
    () => columnRenamesForSelection(fields, selectedColumnsForSync, columnNames),
    [fields, selectedColumnsForSync, columnNames],
  );
  const mappingErrors = validateColumnMapping({
    fields,
    selected: selectedColumnsForSync,
    names: columnNames,
    required: requiredFields,
  });
  const renamedCount = Object.keys(columnRenames).length;

  const toggleColumn = (field: string, checked: boolean): void => {
    const next = new Set(selectedColumnsForSync);
    if (checked) next.add(field);
    else next.delete(field);
    const columns = fields.filter((entry) => next.has(entry));
    setSelectedColumns(columns.length === fields.length ? null : columns);
  };
  const resetColumnNames = (): void => {
    setColumnNames(Object.fromEntries(fields.map((field) => [field, field])));
  };
  const apply = (): void => {
    if (props.applyDisabled || mappingErrors.length > 0) return;
    props.onApply({
      selectedFields: selectedColumnsForSync.length === fields.length ? null : selectedColumnsForSync,
      columnRenames,
    });
  };

  return createPortal(
    <div
      className="fixed inset-0 z-50 flex items-center justify-center p-4"
      role="presentation"
      onMouseDown={(event) => {
        if (event.target === event.currentTarget) props.onClose();
      }}
    >
      <div className="absolute inset-0 bg-black/40" aria-hidden="true" />
      <div
        role="dialog"
        aria-modal="true"
        aria-label={`Advanced column configuration for ${props.namespace}.${props.stream}`}
        className="relative z-10 flex max-h-[85vh] w-full max-w-3xl flex-col overflow-hidden rounded-xl border bg-card shadow-2xl"
      >
        <div className="flex items-start justify-between gap-4 border-b p-5">
          <div className="min-w-0">
            <div className="flex items-center gap-2 text-base font-semibold">
              <Columns3 className="h-4 w-4 text-muted-foreground" />
              Advanced column configuration
            </div>
            <p className="mt-1 text-xs leading-5 text-muted-foreground">
              {props.namespace}.{props.stream} · choose the source columns to sync. Destination names
              default to the source name; rename any column that should land under a different name.
            </p>
          </div>
          <Button
            variant="ghost"
            size="icon"
            aria-label="Close column configuration"
            onClick={props.onClose}
          >
            <X className="h-4 w-4" />
          </Button>
        </div>

        <div className="flex-1 overflow-y-auto p-5">
          <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
            <span className="text-sm font-medium">Columns</span>
            <div className="flex flex-wrap items-center gap-1">
              <Button size="sm" variant="outline" disabled={props.busy} onClick={() => setSelectedColumns(null)}>
                Select all
              </Button>
              <Button size="sm" variant="ghost" disabled={props.busy} onClick={resetColumnNames}>
                <RotateCcw className="h-3.5 w-3.5" />
                Reset names
              </Button>
            </div>
          </div>

          <div className="overflow-hidden rounded-lg border bg-card">
            <div className="grid grid-cols-[1.25rem_minmax(0,1fr)_1rem_minmax(0,1fr)] items-center gap-3 border-b bg-muted/40 px-3 py-2 text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
              <span />
              <span>Source column</span>
              <span />
              <span>Destination column</span>
            </div>
            {fields.length === 0 ? (
              <p className="px-4 py-6 text-center text-sm text-muted-foreground">
                This stream has no discovered columns yet.
              </p>
            ) : (
              <div className="divide-y">
                {fields.map((field) => {
                  const checked = selectedColumnsForSync.includes(field);
                  const required = requiredFields.includes(field);
                  const property = props.jsonSchema.properties?.[field];
                  const type = Array.isArray(property?.type) ? property.type.join(" | ") : property?.type;
                  const detail = [type, property?.format].filter(Boolean).join(" · ");
                  return (
                    <div
                      key={field}
                      className="grid grid-cols-[1.25rem_minmax(0,1fr)_1rem_minmax(0,1fr)] items-center gap-3 px-3 py-2"
                    >
                      <Checkbox
                        checked={checked}
                        disabled={props.busy || required}
                        className={required ? "disabled:opacity-100" : undefined}
                        title={required ? "Required by the cursor or primary key" : undefined}
                        aria-label={`Sync column ${field}`}
                        onCheckedChange={(value) => toggleColumn(field, value === true)}
                      />
                      <div className="min-w-0">
                        <div className="truncate font-mono text-sm">{field}</div>
                        <div className="truncate text-[11px] text-muted-foreground">
                          {detail || "any type"}
                          {required ? " · required" : ""}
                        </div>
                      </div>
                      <ArrowRight className="h-3.5 w-3.5 text-muted-foreground" />
                      <Input
                        value={columnNames[field] ?? field}
                        disabled={props.busy}
                        placeholder={field}
                        aria-label={`Destination name for ${field}`}
                        title={required ? "Keep this name stable while quality checks or transforms use it" : undefined}
                        className={`h-8 font-mono text-sm ${checked ? "" : "text-muted-foreground"}`}
                        onChange={(event) =>
                          setColumnNames((previous) => ({ ...previous, [field]: event.target.value }))
                        }
                      />
                    </div>
                  );
                })}
              </div>
            )}
          </div>

          <div className="mt-3 flex flex-wrap items-center justify-between gap-2 text-xs">
            <span className="text-muted-foreground">
              {selectedColumnsForSync.length} of {fields.length} columns will be synced
              {renamedCount > 0 ? `; ${renamedCount} renamed` : ""}.
            </span>
            {mappingErrors.length > 0 ? (
              <span className="text-destructive">{mappingErrors[0]}</span>
            ) : (
              <span className="text-muted-foreground">
                Names must start with a letter or underscore and use only letters, numbers, and underscores.
              </span>
            )}
          </div>
        </div>

        <div className="flex flex-wrap items-center justify-between gap-3 border-t bg-muted/20 px-5 py-3">
          <span className="text-xs text-muted-foreground">{props.footerNote}</span>
          <div className="flex items-center gap-2">
            <Button variant="outline" size="sm" disabled={props.busy} onClick={props.onClose}>
              Close
            </Button>
            <Button
              size="sm"
              disabled={props.busy || props.applyDisabled || mappingErrors.length > 0}
              onClick={apply}
            >
              {props.applyLabel}
            </Button>
          </div>
        </div>
      </div>
    </div>,
    document.body,
  );
}

function StreamEditorRow(props: {
  connectionId: string;
  row: StreamConfigRow;
  canRemove: boolean;
  savingAll: boolean;
  selectionCommand: { selected: boolean; nonce: number } | null;
  supportedReadModes: string[];
  discoveredPrimaryKey: string[][];
  onDraftChange: (key: string, draft: StreamDraft | null) => void;
  onSaved: () => Promise<void>;
  onError: (message: string) => void;
}) {
  const { row } = props;
  const fields = useMemo(() => Object.keys(row.schema.properties ?? {}), [row.schema]);
  const initialPk = row.primary_keys.join(",") || flattenPk(props.discoveredPrimaryKey);
  const [selected, setSelected] = useState(row.selected);
  const [read, setRead] = useState(row.read_mode);
  const [write, setWrite] = useState(row.write_mode);
  const [cursor, setCursor] = useState(row.cursor_field ?? "");
  const [pk, setPk] = useState(initialPk);
  const [selectedColumns, setSelectedColumns] = useState<string[] | null>(row.selected_fields);
  const [columnNames, setColumnNames] = useState<Record<string, string>>(() =>
    Object.fromEntries(fields.map((field) => [field, row.column_renames?.[field] ?? field])),
  );
  const [columnsOpen, setColumnsOpen] = useState(false);
  const [hashedFields, setHashedFields] = useState(row.hashed_fields.join(","));
  const [deleteMode, setDeleteMode] = useState(row.delete_mode);
  const [busy, setBusy] = useState(false);
  const [confirmRemove, setConfirmRemove] = useState(false);
  const appliedSelectionNonce = useRef(props.selectionCommand?.nonce ?? 0);

  useEffect(() => {
    const command = props.selectionCommand;
    if (!command || command.nonce === appliedSelectionNonce.current) return;
    appliedSelectionNonce.current = command.nonce;
    setSelected(command.selected);
  }, [props.selectionCommand]);

  const readModes =
    props.supportedReadModes.length > 0
      ? props.supportedReadModes.includes(read)
        ? props.supportedReadModes
        : [read, ...props.supportedReadModes]
      : READ_MODES.map((mode) => mode.value);
  const requiredFields = useMemo(() => {
    const required = new Set([...splitFields(pk), cursor.trim()].filter(Boolean));
    return fields.filter((field) => required.has(field));
  }, [fields, pk, cursor]);
  const selectedColumnsForSync = useMemo(() => {
    const chosen = selectedColumns === null ? fields : fields.filter((field) => selectedColumns.includes(field));
    return fields.filter((field) => chosen.includes(field) || requiredFields.includes(field));
  }, [fields, selectedColumns, requiredFields]);
  const columnRenames = useMemo(
    () => columnRenamesForSelection(fields, selectedColumnsForSync, columnNames),
    [fields, selectedColumnsForSync, columnNames],
  );
  const mappingErrors = validateColumnMapping({
    fields,
    selected: selectedColumnsForSync,
    names: columnNames,
    required: requiredFields,
  });
  const settingsErrors = validateStreamSettings({
    read,
    write,
    cursor,
    pk,
    supportedReadModes: props.supportedReadModes,
    fields,
  });
  const errors = [...settingsErrors, ...mappingErrors];

  const draftKey = streamDraftKey(row.namespace, row.stream);
  const selectedFields =
    selectedColumnsForSync.length === fields.length ? null : selectedColumnsForSync;
  const body = useMemo(
    () => ({
      selected,
      read,
      write,
      cursor: cursor || null,
      primaryKeys: splitFields(pk),
      selectedFields,
      columnRenames,
      hashedFields: hashedFields
        .split(",")
        .map((field) => field.trim())
        .filter(Boolean),
      deleteMode,
    }),
    [selected, read, write, cursor, pk, selectedFields, columnRenames, hashedFields, deleteMode],
  );
  const initialSelected =
    row.selected_fields === null ? fields : fields.filter((field) => row.selected_fields!.includes(field));
  const initialRenames = columnRenamesForSelection(fields, initialSelected, row.column_renames ?? {});
  const dirty =
    JSON.stringify(body) !==
    JSON.stringify({
      selected: row.selected,
      read: row.read_mode,
      write: row.write_mode,
      cursor: row.cursor_field ?? null,
      primaryKeys: row.primary_keys.length > 0 ? row.primary_keys : splitFields(initialPk),
      selectedFields: normalizeSelectedFields(row.selected_fields, fields),
      columnRenames: initialRenames,
      hashedFields: row.hashed_fields,
      deleteMode: row.delete_mode,
    });

  useEffect(() => {
    props.onDraftChange(
      draftKey,
      dirty ? { namespace: row.namespace, stream: row.stream, body, errors } : null,
    );
  }, [draftKey, dirty, body, errors, row.namespace, row.stream, props.onDraftChange]);

  const save = async (selection?: ColumnSelection): Promise<boolean> => {
    const nextSelectedFields = selection ? selection.selectedFields : selectedFields;
    const nextColumnRenames = selection ? selection.columnRenames : columnRenames;
    const nextMappingErrors = selection
      ? validateColumnMapping({
          fields,
          selected: nextSelectedFields ?? fields,
          names: Object.fromEntries(fields.map((field) => [field, nextColumnRenames[field] ?? field])),
          required: requiredFields,
        })
      : mappingErrors;
    if (settingsErrors.length > 0 || nextMappingErrors.length > 0) return false;
    setBusy(true);
    try {
      await api(
        `/connections/${props.connectionId}/streams/${encodeURIComponent(row.namespace)}/${encodeURIComponent(row.stream)}`,
        {
          method: "PATCH",
          body: JSON.stringify({
            ...body,
            selectedFields: nextSelectedFields,
            columnRenames: nextColumnRenames,
          }),
        },
      );
      props.onDraftChange(draftKey, null);
      await props.onSaved();
      return true;
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
      return false;
    } finally {
      setBusy(false);
    }
  };

  const saveColumns = async (selection: ColumnSelection): Promise<void> => {
    if (await save(selection)) setColumnsOpen(false);
  };

  const remove = async () => {
    setBusy(true);
    try {
      await api(
        `/connections/${props.connectionId}/streams/${encodeURIComponent(row.namespace)}/${encodeURIComponent(row.stream)}`,
        { method: "DELETE" },
      );
      await props.onSaved();
    } catch (caught) {
      props.onError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setBusy(false);
    }
  };

  return (
    <>
    <TableRow>
      <TableCell>
        <Switch
          checked={selected}
          onCheckedChange={setSelected}
          disabled={busy}
          aria-label={`Sync ${row.namespace}.${row.stream}`}
        />
      </TableCell>
      <TableCell>
        {row.namespace}.{row.stream}
      </TableCell>
      <TableCell>
        <SelectField
          value={read}
          onValueChange={(value) => setRead(value as StreamConfigRow["read_mode"])}
          className="min-w-[140px]"
          options={readModes.map((mode) => ({ value: mode, label: modeLabel(READ_MODES, mode) }))}
        />
      </TableCell>
      <TableCell>
        <SelectField
          value={write}
          onValueChange={(value) => setWrite(value as StreamConfigRow["write_mode"])}
          className="min-w-[170px]"
          options={WRITE_MODES.map((mode) => ({ value: mode.value, label: mode.label }))}
        />
      </TableCell>
      <TableCell>
        <SelectField
          value={cursor}
          onValueChange={setCursor}
          placeholder="None"
          className="min-w-[130px]"
          options={fields.map((field) => ({ value: field, label: field }))}
        />
      </TableCell>
      <TableCell>
        <PrimaryKeyPicker value={pk} fields={fields} onChange={setPk} />
      </TableCell>
      <TableCell>
        <Button
          variant="outline"
          size="sm"
          className="min-w-[155px] justify-between gap-2"
          title="Advanced column configuration"
          aria-label={`Advanced column configuration for ${row.namespace}.${row.stream}`}
          aria-expanded={columnsOpen}
          onClick={() => setColumnsOpen((open) => !open)}
          disabled={busy}
        >
          <span className="flex min-w-0 items-center gap-2">
            <Columns3 className="h-4 w-4 shrink-0" />
            <span className="truncate">
              {selectedColumnsForSync.length === fields.length
                ? `All ${fields.length} columns`
                : `${selectedColumnsForSync.length} of ${fields.length} columns`}
            </span>
          </span>
          <ChevronDown className={`h-4 w-4 shrink-0 transition-transform ${columnsOpen ? "rotate-180" : ""}`} />
        </Button>
      </TableCell>
      <TableCell>
        <Input
          value={hashedFields}
          placeholder="none"
          onChange={(event) => setHashedFields(event.target.value)}
        />
      </TableCell>
      <TableCell>
        <SelectField
          value={deleteMode}
          onValueChange={(value) => setDeleteMode(value as StreamConfigRow["delete_mode"])}
          className="min-w-[130px]"
          options={DELETE_MODES.map((mode) => ({ value: mode.value, label: mode.label }))}
        />
      </TableCell>
      <TableCell className="whitespace-nowrap">
        <div className="flex flex-nowrap items-center gap-1">
          <Button size="sm" disabled={busy || props.savingAll || !dirty || errors.length > 0} onClick={() => void save()}>
            Save
          </Button>
          <Button
            variant="ghost"
            size="icon"
            aria-label={`Remove ${row.namespace}.${row.stream}`}
            title={props.canRemove ? "Remove stream" : "A connection needs at least one stream"}
            disabled={busy || props.savingAll || !props.canRemove}
            onClick={() => setConfirmRemove(true)}
          >
            <Trash2 className="h-4 w-4" />
          </Button>
        </div>
      </TableCell>
    </TableRow>
    {columnsOpen ? (
      <ColumnConfigDialog
        namespace={row.namespace}
        stream={row.stream}
        jsonSchema={row.schema}
        selectedFields={selectedColumns}
        columnRenames={columnRenames}
        requiredFields={requiredFields}
        busy={busy || props.savingAll}
        applyDisabled={settingsErrors.length > 0}
        applyLabel="Save columns"
        footerNote="Column changes save with this stream."
        onClose={() => setColumnsOpen(false)}
        onApply={(selection) => {
          setSelectedColumns(selection.selectedFields);
          setColumnNames(
            Object.fromEntries(fields.map((field) => [field, selection.columnRenames[field] ?? field])),
          );
          void saveColumns(selection);
        }}
      />
    ) : null}
    {errors.length > 0 ? (
      <TableRow>
        <TableCell colSpan={10}>
          <p className="error small">{errors.join(" ")}</p>
        </TableCell>
      </TableRow>
    ) : null}
    {confirmRemove ? (
      <TableRow>
        <TableCell colSpan={10}>
          <div className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-destructive/30 bg-destructive/10 p-3 text-sm">
            <span>
              Remove <strong>{row.namespace}.{row.stream}</strong> from this connection? Checkpoints,
              CDC status, and quality checks for the stream are deleted. Destination tables and
              transform models stay.
            </span>
            <div className="row gap-2">
              <Button variant="outline" size="sm" disabled={busy} onClick={() => setConfirmRemove(false)}>
                Cancel
              </Button>
              <Button variant="destructive" size="sm" disabled={busy} onClick={() => void remove()}>
                Remove stream
              </Button>
            </div>
          </div>
        </TableCell>
      </TableRow>
    ) : null}
    </>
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
