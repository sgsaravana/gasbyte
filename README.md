# Gasbyte

Self-hosted data-movement control plane for batch and change-data-capture pipelines. The project
combines a durable scheduler and queue, a versioned connector protocol, crash-safe stream state,
schema policy, change data capture, data quality checks, SQL transforms, lineage, usage reporting,
and event triggers.

**Status:** `1.5.2`. The automated suite, three-process end-to-end smoke path, and production UI build cover the release gates; environment-backed tests are skipped without live MySQL, MariaDB, or BigQuery services and run in CI when those services are configured.

---

## What works

### Data movement

- Versioned connector protocol with record/state messages and contract tests.
- Relational and warehouse sources: Postgres, MySQL, and BigQuery catalog discovery, paged full
  refresh, and incremental reads with cursor plus primary-key state.
- HTTP source: declarative authentication, pagination, field extraction, cursor injection, and schema
  inference.
- Typeform source: personal access token authentication, workspace/table and form multi-selects
  loaded from the Typeform API during source setup (form options show their workspace table and
  selecting workspaces auto-selects their forms), form discovery with one stream per form,
  flattened answers as columns, and incremental reads by submission time.
- Relational and warehouse destinations: Postgres, MySQL, and BigQuery typed tables, raw records,
  history, additive schema evolution, append/overwrite modes, and key-based upserts for deduplicated
  modes.
- Object-storage destinations: S3 and GCS JSONL writes with append/overwrite modes, optional gzip,
  and prefix cleanup. Writes are at-least-once; overwrite clears the stream prefix before the run.
  Deduplicated write modes are not supported.
- Destination-committed checkpoints; interrupted full refreshes resume when safe, while overwrite
  runs restart from the beginning. Schema evolution after a stream has started adds columns without
  re-truncating overwrite tables, and selected streams that resolve to the same destination
  table/prefix are rejected before any truncate or write.
- Postgres connection recovery: dropped source or destination connections between batches are
  classified as transient/retryable, read-only source sessions reconnect and retry queries on a
  fresh connection, and idle client errors do not crash the worker.
- Change data capture: Postgres logical replication and MySQL/MariaDB row-based binlog replication.
  Consistent snapshot handoff, bounded streaming runs, commit-ordered cursor advancement, delete
  policies, additive schema changes, and lag reporting. CDC requires a deduplicated write mode;
  snapshots page by primary key and commit before destination writes, and MySQL per-stream
  checkpoints prevent already-covered commits from being re-emitted. Postgres requires
  `wal_level=logical` plus a publication/slot; MySQL requires `log_bin`, `binlog_format=ROW`,
  `binlog_row_image=FULL`, and replication privileges. Preflight reports missing prerequisites with
  remediation text.
- Per-stream advanced column configuration: select which source columns to sync and rename any
  selected column for the destination, while choosing streams or after configuration. Defaults stay
  all-columns with identity names; renamed primary keys work with deduplicated writes and deletes,
  and destination DDL remains additive.
- Optional field hashing before raw and typed writes.
- Per-stream refresh: clear destination data, reset state, and re-snapshot.
- Manual sync with per-run stream selection: choose all or a subset of enabled streams before
  queueing the job.

### Operations

- Durable queue with lease-token fencing, retries with backoff, immediate cancellation of queued
  jobs, timeouts, and configurable retention. Enqueue decisions take a per-connection advisory lock
  and a bounded pending-depth check instead of a global queue lock/full scan. Job/retry/cancel and
  event wakeups use PostgreSQL `LISTEN`/`NOTIFY` (with an idle fallback); one elected event
  dispatcher runs per fleet. Worker log inserts, audit completion updates, progress reporting, and
  lease recovery are batched/throttled, and lease recovery plus retention pruning run in a dedicated
  maintenance loop independent of job processing.
- Manual, interval, and calendar schedules with leader election and stale-run policy; the cron
  editor previews the next five runs and uses a grouped IANA timezone picker.
- Schema policy per connection: manual approval, additive propagation, or pause on change. Manual
  discovery stores a pending diff instead of bypassing policy; a pending diff blocks every sync
  until approved, including when the periodic schema check interval has not elapsed.
- Event triggers for queued, started, retrying, succeeded, failed, and cancelled syncs plus quality,
  transform, schema, connection, and CDC events. Reusable trigger definitions, connection bindings,
  filters, signed HTTP/chat/incident delivery, object-storage JSONL archives, delivery history, and
  replay.
- Authenticated inbound webhooks that enqueue a sync with a hashed token, idempotency key, and
  per-minute rate limit. Idempotency lookup, rate-limit accounting, job enqueue, and last-used
  tracking commit atomically.
- Legacy alert delivery for failed jobs, schema changes, paused connections, successful syncs,
  quality failures, and transform failures.
- Encrypted secrets with immutable reference keys, editable readable names, optional descriptions,
  value-updated-by/at details, reference resolution, and log redaction.
- Backup and restore of configuration, secrets, checkpoints, quality checks, transform models, and
  inbound trigger definitions. Export reads one repeatable-read snapshot and writes the CLI file
  with mode `0600`; import stages immutable blobs and preserves existing operational history
  (jobs, attempts, logs, quality results, and inbound request history) instead of cascade-deleting it.
- Role-based access for read-only, operator, and administrative roles.
- Request audit trail for every API action, including reads, authentication failures, denials, and
  failures, with an admin-only filtered view in the web UI. Semantic action enrichment is immediate;
  completion status/duration updates are batched and flushed on audit reads and shutdown. Token
  `last_used_at` writes are throttled per token (default once per minute).
- Inline API connector operations (discover, check, certify, clear, quality run, transform run) are
  bounded by a concurrency cap and wall-clock timeout; over-capacity requests return `503` and
  timed-out operations abort/return `504` instead of occupying the API unboundedly.

### Data quality and transformations

- Quality checks: row count, freshness, null fraction, and duplicate count.
- Configurable thresholds, observed values, failure samples, last-good timestamps, and alerts.
- Checks run after a successful sync and on demand, only for the streams selected in that job, and
  follow destination column renames.
- SQL transform models scoped to a connection, with declared dependencies and topological execution.
  Transforms run for Postgres and BigQuery destinations. Models can run after successful syncs or
  independently on per-model interval/cron schedules through queued transform jobs; scheduled runs
  execute the model and its declared upstream dependencies. On partial-stream syncs, models whose
  referenced stream tables were all refreshed run in dependency order; models reading unselected,
  unresolved, or unanalyzable tables are skipped with a per-model reason. The connection detail UI
  supports model CRUD, scheduling, post-sync opt-out, run-now, and recent run history.
- Quality checks and transforms query with statement timeouts and are interrupted on cancel; other
  destination types log an explicit skip instead of failing silently. Transform SQL uses the
  destination dialect; BigQuery jobs run in the configured project and dataset by default.
- Independent models continue after failure; dependents are skipped.
- Transform and quality failures are recorded separately and do not roll back committed data.
- Pre-load payload transformations: reusable external HTTP API or sandboxed inline TypeScript
  definitions run per row, per row in parallel, or per batch before destination writes, with
  attribute bindings, payload/response format controls, preview, fail-closed behavior, and
  redacted execution history. Inline scripts can import installed npm packages (such as
  `date-fns`), are bundled outside and executed in an isolated QuickJS/WASM runtime without host
  filesystem, network, environment, or Node APIs, with enforced memory/time limits. The inline
  editor provides TypeScript syntax highlighting, Tab indentation, Prettier formatting, and an
  expanded modal view.

### Lineage and usage

- Derived graph from sources through streams and destination datasets to transform models.
- Optional standard lineage event delivery.
- Per-connection usage report with jobs, records, bytes, runtime, and optional flat-rate cost.

### Connector ecosystem

- Declarative connector definitions with authentication, pagination, cursors, retries, and rate
  limiting.
- Custom connector lifecycle with semantic versioning and breaking-change gates.
- Compatibility adapter for an external record/state protocol.
- Connector certification: specification, connectivity, discovery, read, pagination termination, and
  state-resume checks.

### Interfaces and deployment

- REST API with configurable authentication (bearer token, trusted ingress identity, or disabled) and
  role checks.
- Web UI for connections, schema-driven connector forms, secret management, stream editing and
  removal, advanced column selection and destination renaming, schedules, schema review, jobs
  (including live records/percentage progress and stopping an active job), logs, quality,
  transforms, usage, and the admin audit log,
  with hash-based routes and working back/forward navigation. Connection switches guard against
  stale async responses and draft writes; sign-out clears the stored token; connector deletion
  targets the clicked row; empty select values are supported safely. The production bundle is
  minified with vendor splitting and lazy-loaded connection, jobs/logs, triggers, connectors, and
  audit modules. Startup loads the shell data once (no duplicate reload on tab switches);
  dashboard polling pauses while the tab is hidden and refreshes on return. Job logs stream over
  notification-driven SSE with reconnect/cursor resume and a 2,000-line viewer cap (full logs stay
  available via `/api/jobs/:id/logs/download`).
- CLI for sources, destinations, connections, syncs, jobs, connectors, quality, transforms, usage,
  lineage, and administrative backup/restore.
- Migration-based metadata schema.
- Multi-process deployment package and cluster manifests.

---

## Architecture

```mermaid
flowchart LR
  UI[Web UI] --> API[REST API]
  CLI[CLI] --> API
  API --> DB[(Metadata DB)]
  SCH[Scheduler] -->|due connections| Q[[Job queue]]
  API --> Q
  WK[Worker pool] --> Q
  WK --> ENG[Sync engine]
  ENG --> SRC[Source connector]
  ENG --> DST[Destination connector]
  SRC -->|batched records| DST
  ENG -->|state after commit| DB
  ENG -->|schema diff| POL[Schema policy]
  POL -->|apply or pause| DB
  ENG -->|post-load| TR[SQL transforms]
  TR --> QA[Quality checks]
  QA -->|results| DB
  ENG -->|events| LIN[Lineage]
  WK -->|job logs| DB
  WK -->|webhooks| AL[Alert channels]
```

Connectors are modules behind source and destination interfaces. The protocol is separate from the
runtime so a process or container runner can be added without changing synchronization semantics.

---

## Quick start

The repository defines its install, test, build, demo, API, worker, and scheduler scripts in
`package.json`. A typical local flow is:

1. Install dependencies with the configured package manager.
2. Build the web UI.
3. Start the demo process for a self-contained local instance.
4. Create a source, destination, and connection; select streams; run a sync.

For deployments, use the multi-process package or the cluster manifests under `deploy/`. The control
plane needs an external relational database for metadata.

### Docker Compose

The repository includes a Compose stack with PostgreSQL, the API, a worker, and the scheduler.
Images are built and pushed to GHCR when a release is published:

```bash
cp .env.example .env
# Fill GASBYTE_API_TOKEN, GASBYTE_SECRET_KEY, and POSTGRES_PASSWORD first.
# Example: openssl rand -base64 32
docker compose pull
docker compose up -d
```

Open <http://localhost:3000>. The API port is bound to `127.0.0.1` by default; put a TLS-terminating
ingress in front for remote access. Compose refuses to start when `GASBYTE_API_TOKEN`,
`GASBYTE_SECRET_KEY`, or `POSTGRES_PASSWORD` is unset or empty. If the GHCR package is private,
authenticate first with a token that has `read:packages`:

```bash
echo "$GHCR_TOKEN" | docker login ghcr.io -u <github-user> --password-stdin
```

Data is kept in the `pgdata` and `gasbyte-data` volumes. The same stack is available from
`deploy/compose/`.

---

## CLI

```text
gb source add|list|discover|rm
gb dest add|list
gb secret set <key> [--name <label>] | list | rm <key>
gb token create --name <name> --role admin|editor|viewer | list | rm
gb alert add --name <name> --url <webhook> --events <events> | list | rm
gb trigger add|list|show|edit|enable|disable|test|connections|deliveries|replay|rm
gb event types
gb connection create|list|show|check|discover|sync|refresh|rm
gb connection triggers list|set|add|rm
gb quality list|add|rm|run
gb transform list|create|rm|run
gb usage
gb lineage
gb job list|show|logs|cancel
gb connector list|get|create --file <file>|test <name> --config <json>|rm
gb admin export --out <file>
gb admin import <file>
```

Connector identifiers are installation-specific; discover them with `gb connector list`.

Global flags: `--api <url>`, `--token <token>`, `--json`. Defaults come from
`GASBYTE_API_URL`, `GASBYTE_API_TOKEN`, the local configuration file, then the generated token file.

Example connection creation using a connector identifier from the catalog:

```bash
gb source add --name source --connector <connector-id> --config source.json
gb dest add --name destination --connector <connector-id> --config destination.json
gb connection create --name orders --source source --destination destination \
  --stream public.orders --read incremental --write append_deduped \
  --cursor updated_at --pk id
gb connection sync orders --follow
```

Schedules and policies are updated through `PATCH /api/connections/:id` or the web UI.

---

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `DATABASE_URL` | required | Metadata database connection string |
| `GASBYTE_API_TOKEN` | generated by API | Bootstrap administrative bearer token (required by Compose) |
| `GASBYTE_AUTH_MODE` | `token` | Authentication mode: `token`, `proxy`, or `none` |
| `GASBYTE_AUTH_ALLOW_TOKEN` | `false` | Accept bearer tokens in `proxy` mode |
| `GASBYTE_AUTH_HEADER` | `X-Auth-Request-Email` | Identity header trusted in `proxy` mode |
| `GASBYTE_AUTH_TRUSTED_PROXIES` | required for `proxy` | Comma-separated ingress/proxy CIDRs, or `*` |
| `GASBYTE_AUTH_ADMIN_EMAILS` | empty | Proxy identities granted `admin` |
| `GASBYTE_AUTH_EDITOR_EMAILS` | empty | Proxy identities granted `editor` |
| `GASBYTE_AUTH_DEFAULT_ROLE` | `viewer` | Role for other authenticated proxy identities |
| `GASBYTE_AUTH_SIGN_OUT_URL` | empty | External sign-out URL shown by the web UI |
| `GASBYTE_SECRET_KEY` | generated | Key material for secret encryption; share across processes |
| `GASBYTE_DATA_DIR` | `data` | Generated token/key storage |
| `GASBYTE_PORT` / `GASBYTE_HOST` | `3000` / `0.0.0.0` | API listen address |
| `GASBYTE_DRAIN_MS` | `10000` | Readiness drain window before the API closes its listener on SIGTERM |
| `GASBYTE_WEB_ROOT` | `web/dist` | Static web UI root |
| `GASBYTE_BATCH_SIZE` | connector `batch_size` (1000; Singer 100) | Global override for source pages and destination writes; unset uses each connector's `batch_size` where supported (connector config max 10000) |
| `GASBYTE_WORKER_POLL_MS` | `30000` | Worker idle fallback interval; job wakeups are immediate via `LISTEN`/`NOTIFY` |
| `GASBYTE_EVENT_LEADER_RETRY_MS` | `2000` | Event dispatcher leader-election retry interval |
| `GASBYTE_SSE_FALLBACK_MS` | `5000` | Safety fallback wait for notification-driven job-log SSE streams |
| `GASBYTE_SSE_HEARTBEAT_MS` | `1000` | SSE keepalive comment interval (no DB polling) |
| `GASBYTE_TOKEN_TOUCH_INTERVAL_MS` | `60000` | Minimum interval between `last_used_at` writes per token; `<= 0` writes every request |
| `GASBYTE_API_INLINE_MAX_CONCURRENCY` | `8` | Maximum concurrent inline connector operations in one API process |
| `GASBYTE_API_INLINE_TIMEOUT_MS` | `120000` | Wall-clock timeout for an inline API connector operation |
| `GASBYTE_WORKER_CONCURRENCY` | `1` | Concurrent jobs per worker process |
| `GASBYTE_STREAM_CONCURRENCY` | `4` | Streams per job, capped at 32; each adds a source/destination connection and batch memory |
| `GASBYTE_JOB_LEASE_SECONDS` | `90` | Worker job lease in seconds (max `86400`); heartbeats renew at one third of this value, capped at 15s |
| `GASBYTE_PREFETCH_BATCHES` | `1` | Source batches read ahead while the current batch writes; `0` disables, capped at 8 |
| `GASBYTE_BLOB_BACKEND` | `file` | Large-state backend: `file`, `s3`, or `gcs` |
| `GASBYTE_BLOB_DIR` | `data/blobs` | Large-state blob root when backend is `file` |
| `GASBYTE_BLOB_S3_BUCKET` / `GASBYTE_BLOB_S3_REGION` | required for `s3` | S3 bucket and region (or `AWS_REGION`) |
| `GASBYTE_BLOB_S3_PREFIX` | empty | Key prefix for S3 blobs |
| `GASBYTE_BLOB_GCS_BUCKET` / `GASBYTE_BLOB_GCS_PROJECT_ID` | bucket required for `gcs` | GCS bucket and optional project |
| `GASBYTE_BLOB_GCS_PREFIX` | empty | Key prefix for GCS blobs |
| `GASBYTE_STATE_BLOB_THRESHOLD` | `65536` | State size before offload |
| `GASBYTE_PII_SALT` | workspace id | HMAC key for configured hashed fields |
| `GASBYTE_MAX_QUEUE_DEPTH` | `1000` | Pending jobs before enqueue fails |
| `GASBYTE_LOG_RETENTION_DAYS` | `14` | Job log pruning (`<= 0` disables) |
| `GASBYTE_JOB_RETENTION_DAYS` | `90` | Terminal job/attempt pruning (`<= 0` disables) |
| `GASBYTE_QUALITY_RESULT_RETENTION_DAYS` | `90` | Quality result/sample pruning (`<= 0` disables) |
| `GASBYTE_AUDIT_RETENTION_DAYS` | `365` | Audit log pruning (`<= 0` disables) |
| `GASBYTE_EVENT_RETENTION_DAYS` | `30` | Delivered/dead event and delivery pruning (`<= 0` disables) |
| `GASBYTE_TRANSFORM_EXECUTION_RETENTION_DAYS` | `30` | Payload transformation execution history pruning (`<= 0` disables) |
| `GASBYTE_RETENTION_INTERVAL_MS` | `3600000` | Maintenance retention interval (`GASBYTE_LOG_RETENTION_INTERVAL_MS` remains an alias) |
| `GASBYTE_REAPER_INTERVAL_MS` | `30000` | Expired-lease reaper maintenance interval |
| `GASBYTE_SCHEMA_CHECK_SECONDS` | `86400` | Pre-sync schema discovery interval |
| `GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK` | `false` | Allow HTTP/declarative/Typeform connectors to reach loopback, private, link-local, and metadata addresses |
| `GASBYTE_CONNECTOR_STATEMENT_TIMEOUT_MS` | `300000` | Per-query timeout for Postgres/MySQL connectors, destinations, BigQuery jobs, and quality checks |
| `GASBYTE_TRANSFORM_STATEMENT_TIMEOUT_MS` | `300000` | Per-query timeout for SQL transform models |
| `GASBYTE_SCHEDULER_INTERVAL_MS` | `15000` | Scheduler pass interval |
| `GASBYTE_SCHEDULE_GRACE_SECONDS` | `300` | Missed-run skip threshold |
| `GASBYTE_COST_PER_GB` | `0` | Optional flat rate for usage estimates |

Optional lineage delivery is configured through the deployment environment.

### Authentication

`GASBYTE_AUTH_MODE` selects how API callers are authenticated:

| Mode | Behavior |
|---|---|
| `token` | Bearer tokens: `GASBYTE_API_TOKEN` or tokens created with `gb token create`. |
| `proxy` | The ingress authenticates users and injects an identity header; the API maps that identity to a role. |
| `none` | No authentication. Only use on an isolated, trusted network. |

For Google Workspace SSO behind an authenticating ingress, use `proxy` mode. The ingress must
verify the login and set an identity header; the API does not perform the OAuth flow itself.
Configure the header your proxy emits:

| Ingress | Header |
|---|---|
| Google IAP | `X-Goog-Authenticated-User-Email` |
| oauth2-proxy | `X-Auth-Request-Email` |
| Cloudflare Access | `Cf-Access-Authenticated-User-Email` |

Example with Google IAP:

```bash
GASBYTE_AUTH_MODE=proxy
GASBYTE_AUTH_HEADER=X-Goog-Authenticated-User-Email
GASBYTE_AUTH_TRUSTED_PROXIES=10.0.0.0/8
GASBYTE_AUTH_ADMIN_EMAILS=alice@example.com
GASBYTE_AUTH_EDITOR_EMAILS=bob@example.com,carol@example.com
GASBYTE_AUTH_DEFAULT_ROLE=viewer
GASBYTE_AUTH_ALLOW_TOKEN=false
GASBYTE_AUTH_SIGN_OUT_URL=https://sso.example.com/oauth2/sign_out
```

- `GASBYTE_AUTH_TRUSTED_PROXIES` is required in `proxy` mode. The API only honors the identity
  header when the TCP peer is in one of these CIDRs. `*` disables that peer check and is unsafe
  unless the network is already restricted.
- Configure the ingress to strip client-supplied copies of the identity header before adding its
  own.
- `GASBYTE_AUTH_ADMIN_EMAILS` and `GASBYTE_AUTH_EDITOR_EMAILS` accept exact addresses or globs such
  as `*@example.com`. Admin takes precedence over editor; authenticated users in neither list get
  `GASBYTE_AUTH_DEFAULT_ROLE`. To grant one person editor while everyone else stays viewer, list
  that address under `GASBYTE_AUTH_EDITOR_EMAILS` and keep `GASBYTE_AUTH_DEFAULT_ROLE=viewer`.
- Editors can use saved secrets (`secret://key`) when configuring sources, but only admins can add,
  change, or delete secrets or reference them in destinations and triggers. An editor chooses the
  source's target host, so treat editors as trusted with the secrets they can reference.
- Set `GASBYTE_AUTH_ALLOW_TOKEN=true` to keep using the CLI and API tokens alongside proxy
  identities. When false, bearer tokens are ignored in `proxy` mode.
- `GASBYTE_AUTH_SIGN_OUT_URL` points the web UI sign-out button at the ingress logout endpoint.
  Without it, the UI cannot terminate an ingress session.
- The Helm chart refuses to render `auth.mode=none` or `auth.trustedProxies` containing `*` unless
  `auth.allowUnsafe=true` is set. Leave it false in production; the flag is an explicit
  acknowledgement for isolated test networks only.
- Admin-only operations include token, audit, and backup management, SQL transform models,
  `source-singer` configuration, `secret://` references in source/destination/trigger configs, and
  private-network webhook overrides. Read-only viewer responses redact inline credentials.
- HTTP, declarative, and Typeform connectors block loopback, private, link-local, and metadata
  addresses by default; set `GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK=true` on the worker/API
  processes to allow internal endpoints.

The public `GET /api/auth/config` endpoint tells the web UI whether to ask for a token or rely on
the ingress identity.

A complete Google Workspace example with a shared oauth2-proxy, Ingresses for ingress-nginx and F5
NGINX that set `X-Auth-Request-Email`, and NetworkPolicies, is in
[`deploy/helm/gasbyte/examples/oauth2-proxy/`](deploy/helm/gasbyte/examples/oauth2-proxy/README.md).

The Helm chart does not ship a NetworkPolicy. To keep the API Service reachable only through the
ingress, apply
[`deploy/helm/gasbyte/examples/oauth2-proxy/networkpolicy.yaml`](deploy/helm/gasbyte/examples/oauth2-proxy/networkpolicy.yaml)
and confirm the ingress controller namespace labels and TLS in your cluster (the chart's API probes are
exec, so the policy does not affect them). Proxy mode also
rejects the identity header from any peer outside `GASBYTE_AUTH_TRUSTED_PROXIES`, so a direct pod
connection cannot impersonate a user even if the network policy is missing.

### High availability

- API replicas are stateless. Readiness is `GET /api/ready`; it returns `503` while draining and
  checks the metadata database. Liveness stays on `GET /api/health`. On SIGTERM the API flips
  readiness, waits `GASBYTE_DRAIN_MS`, then closes the listener so in-flight requests finish.
- Workers claim jobs with a 90-second lease by default (`GASBYTE_JOB_LEASE_SECONDS`), a fresh lease UUID, and heartbeat every 15 seconds (shorter leases heartbeat at one third of the lease).
  Heartbeats, state checkpoints, progress, completions, and retries are fenced by both attempt
  number and lease UUID, so a worker that loses its lease (including heartbeat failure) cannot
  overwrite state or the job after a peer reclaims it. Job, retry, event, and cancellation wakeups
  use PostgreSQL `LISTEN`/`NOTIFY`; idle workers fall back after `GASBYTE_WORKER_POLL_MS` rather
  than polling every second. Cancellation is delivered immediately by notification, with a
  heartbeat fallback query. Expired leases are reaped in a dedicated maintenance loop with an
  advisory lock, not inside a job loop.
- Worker replicas elect one event dispatcher through a PostgreSQL session advisory lock; the
  dispatcher and its idle wait also wake from `gasbyte_events` notifications. If the leader exits,
  another worker takes over after the leader retry interval.
- Scheduler replicas coordinate through a PostgreSQL advisory lock. If the lock holder exits,
  another replica takes the next pass; missed runs are skipped rather than replayed in a burst.
- The Helm chart defaults to one replica per workload. Raise `api.replicas`, `worker.replicas`,
  and `scheduler.replicas` to scale; all replicas share the metadata database and require no
  sticky sessions. With the default `blobStore.backend=file`, more than one worker replica requires
  `worker.persistence.enabled=true` with accessMode `ReadWriteMany` (or an existing shared PVC).
  Set `blobStore.backend=s3` with `blobStore.s3.bucket`/`region` or `blobStore.backend=gcs` with
  `blobStore.gcs.bucket` to use shared object state instead; object backends do not render or mount
  the worker PVC and allow multiple replicas. Optional credential Secrets mount as `envFrom` for
  `blobStore.s3.existingSecret` (AWS credential keys) or as `/var/secrets/google/key.json` with
  `GOOGLE_APPLICATION_CREDENTIALS` for `blobStore.gcs.existingSecret`. The chart validates required
  bucket/region values and rejects invalid backends.
- Chart-managed Secret changes roll API, worker, and scheduler pods through a pod-template
  `checksum/secret` annotation. With `existingSecret`, bump `secretChecksum` when the external
  Secret changes to trigger the same rollout.
- Verification status for 1.0: failover between replicas is verified at process level with real
  Postgres processes, and single-replica rolling restarts are verified on a cluster. Failover
  between replicas on a cluster has not been verified yet.
- `terminationGracePeriodSeconds` is 60 for the API, 300 for workers, and 60 for the scheduler.
  API shutdown waits for in-flight requests only up to that grace period; long-lived streams can
  be cut off at the deadline. A worker killed after its grace period resumes on a peer once the
  lease expires. Deduplicated write modes bound duplicate application; append-only streams can
  repeat the interrupted batch.

### Performance and capacity

Measured by `scripts/bench.ts` on a 4 vCPU / 3.8 GiB host with the embedded Postgres on the same
machine, copying 100,000 narrow rows (`bigint`, `text`, `numeric`, `timestamptz`) with a single
full-refresh connection:

| Batch size | Sync time | Throughput | Peak RSS |
|---|---|---|---|
| 1,000 | 3.85 s | 26,005 rows/s | 112 MB |
| 5,000 | 2.06 s | 48,577 rows/s | 135 MB |
| 10,000 | 2.05 s | 48,812 rows/s | 150 MB |

- The re-baselined v1 commitment is roughly 26k rows/s for this workload. These are
  single-connection reference numbers, not a cluster benchmark.
- Set-based Postgres writes measured 2.06 s at batch 5,000 versus 3.26 s with the legacy
  parameterized inserts.
- Postgres full refresh pages by the stream's primary key when a unique ascending btree index
  covers exactly those NOT NULL columns, keeping the source read linear. Tables without such a
  key fall back to `ctid`, and views still use offset paging.
- Raising the batch size from 1,000 to 10,000 cuts sync time by roughly half. Going from 5,000 to
  10,000 is nearly flat for more peak memory, so 5,000 is the balanced choice.
- The prefetch pipeline overlaps the next source page with the destination write. With set-based
  writes at batch 5,000, the default prefetch depth of 1 measured about 2.1 s versus 2.85 s with
  prefetch disabled.
- Memory tracks batch size times concurrent streams plus prefetch depth, not total rows. Batch
  byte accounting uses one serialization per batch, identical consecutive stream states skip
  redundant checkpoint upserts, and worker log lines are inserted in multi-row batches. The
  remaining bottleneck is JSON row construction and destination insertion.
- `GASBYTE_PREFETCH_BATCHES` reads source pages ahead of the destination write. The default `1`
  overlaps one page; `0` disables it. Each prefetched page adds one batch of memory. CDC sources
  are excluded because their commit batches already stream directly.
- Postgres, MySQL, and BigQuery destinations expose `write_raw`. It defaults to `true`; disable it
  to skip the extra `_raw` insert when raw JSON replay is not needed.
- The same destinations expose `set_based_writes` (default `true`). Postgres uses
  `jsonb_to_recordset`, MySQL uses `JSON_TABLE` on 8.0.4+, and BigQuery uses JSON `UNNEST`
  statements; disable it to fall back to parameterized or streaming inserts.
- MySQL source and destination configs expose `max_connections`. When set, it overrides
  `GASBYTE_STREAM_CONCURRENCY` for that sync: Gasbyte sizes streams to fit the account and reserves
  one connection for DDL/schema work. If both endpoints use the same account, set the budget on
  both; the limits are combined by `host:port/user`. The budget is per job, so divide the account
  limit across worker concurrency and replicas.
- Scale aggregate throughput with stream concurrency or more worker replicas. Each concurrent
  stream holds its own batch in memory. There is no columnar or binary transport yet, so wide rows
  move more bytes per row and reduce rows/s.
- The web build is minified and split into lazy feature chunks with stable React/UI vendor chunks.
  Initial app load no longer duplicates the six-endpoint bootstrap on login/tab changes; hidden
  dashboard tabs stop job/stats polling, and job-log drawers use notification-driven SSE instead
  of per-second polling with a bounded 2,000-line client window.

### Audit retention and export

- Every API request except the health, readiness, and metrics probes inserts one row to `audit_log`
  before handling. Semantic action updates are immediate; completion `status`/`duration_ms` updates
  are buffered and flushed in batches (and synchronously before audit reads and on shutdown).
- The worker maintenance pass prunes audit rows older than `GASBYTE_AUDIT_RETENTION_DAYS` (default
  365 days; set `0` or negative to disable), using the `audit_log_ts` index. Archive or export audit
  rows before the cutoff if you need longer retention, for example with
  `COPY (SELECT ... FROM audit_log ...) TO ...` or the provider's dump/archiving. Audit data is
  intentionally excluded from `gb admin export`/`import` bundles.
- Rows carry no source IP by design. `detail` redacts tokens, passwords, secrets,
  authorization/cookie headers, and request bodies; it stores request field names, not values.
- Tamper evidence is delegated to database permissions: grant the application role `SELECT`,
  `INSERT`, and `UPDATE` on `audit_log` (the request row is enriched once), and revoke `DELETE` and
  `TRUNCATE`. Retain database WAL/archiving or ship rows to an external sink for independent
  verification.

### Retention and disaster recovery

Automatic pruning:

| Data | Retention |
|---|---|
| Job logs | Pruned by the maintenance worker to `GASBYTE_LOG_RETENTION_DAYS` (default 14, `0` disables), indexed by `job_logs_ts`. |
| Jobs, attempts, usage history | Terminal jobs and cascaded attempts/logs pruned to `GASBYTE_JOB_RETENTION_DAYS` (default 90, `0` disables); pending/running jobs are never pruned. |
| Checkpoints and offloaded state | Latest state per connection/stream, written under immutable content-addressed blob keys. Old/new blob files for removed streams or connections are not garbage-collected. |
| Quality checks | Configuration, included in `gb admin export`. |
| Quality results and samples | Pruned to `GASBYTE_QUALITY_RESULT_RETENTION_DAYS` (default 90, up to five samples per failed check). Excluded from `gb admin export`. |
| Audit log | Pruned to `GASBYTE_AUDIT_RETENTION_DAYS` (default 365, `0` disables); see [Audit retention and export](#audit-retention-and-export). |
| Event log and deliveries | Delivered/dead rows pruned to `GASBYTE_EVENT_RETENTION_DAYS` (default 30, `0` disables); pending retries are retained. |
| Payload transformation execution history | Per-batch sync execution records and redacted failure diagnostics pruned to `GASBYTE_TRANSFORM_EXECUTION_RETENTION_DAYS` (default 30, `0` disables). |

Backup cadence and disaster recovery:

- The metadata database is the source of truth for configuration, tokens, jobs, checkpoints,
  quality results, and audit. Back it up with the database's native snapshot or point-in-time
  mechanism on a cadence that matches your recovery point objective, and always before an upgrade.
- If state offload is enabled with the file backend, back up `GASBYTE_BLOB_DIR` (default
  `data/blobs`) together with the metadata database; otherwise large checkpoints cannot be resumed
  after a restore. Set `GASBYTE_BLOB_BACKEND=s3` or `gcs` (with the bucket/region variables above)
  to keep shared state in object storage for multi-process or multi-replica deployments.
- `gb admin export` is a portable configuration/checkpoint bundle for moving or restoring one
  workspace with the same secret key. It reads one repeatable-read snapshot and writes the output
  file with mode `0600`. It intentionally excludes jobs, attempts, logs, quality results, and audit;
  import restores configuration and checkpoints while preserving the workspace's existing
  operational history instead of cascade-deleting it.
- Destination data stays in the target database or warehouse; Gasbyte does not back it up. A
  restore resumes from the last committed checkpoint. Deduplicated modes replay safely; append-only
  streams may repeat the interrupted batch.
- Restore procedure and schema limits: [`ROLLBACK.md`](documentation/ROLLBACK.md).

### API surface

- Health, readiness, connector catalog, API description, metrics.
- Sources, destinations, connections, streams, jobs, secrets, tokens, alerts, and the filtered
  audit log.
- Schema approval and per-stream refresh.
- Quality checks and results.
- SQL transform models and runs.
- Lineage graph.
- Usage report.
- Job log download and event streaming.

---

## Verification

The repository's package scripts cover:

- static type checking;
- the full automated suite;
- a real-database, multi-process end-to-end smoke path;
- a process-level HA kill/failover harness (`bun run verify:ha-process`);
- the production web build;
- deployment manifest parsing;
- documentation link validation.

Current results: type check clean, **412 pass locally; 33 live-service tests run in CI**
(445 tests across 59 files), **end-to-end smoke pass**, **process-level HA kill/failover pass**,
production UI build passes. The benchmark harness reports 26k–49k rows/s for 100k rows on the
4 vCPU reference host, with roughly 112–150 MB peak process memory; see
[Performance and capacity](#performance-and-capacity).

---

## Limits

- Browser interaction, container orchestration, and cluster lifecycle are not verified in the
  current environment. Process-level control-plane kill/failover is verified by
  `bun run verify:ha-process`.
- Change data capture supports Postgres logical replication and MySQL/MariaDB row-based binlog
  replication; additional engines and replay from an arbitrary position remain future work.
- SQL transforms and quality checks target the Postgres and BigQuery destinations and run after a
  sync, on demand, or on per-model transform schedules; other destinations log an explicit skip.
  Partial-stream syncs run only SQL transforms whose stream dependencies were refreshed and skip
  others with explicit reasons; quality checks apply only to the streams selected in that job.
- Event-trigger email/SMTP and message-broker sinks are not implemented. Delivery is at least once
  with no strict ordering guarantee; consumers should deduplicate by event ID. Inbound webhooks start
  a sync but do not accept record payloads.
- A transform or quality failure is recorded and alerted, but the data-load job remains successful.
- Quality failure samples may contain source data; access is workspace-scoped, and field redaction is
  future work.
- Audit logs have configurable automatic retention and no built-in export command; export and
  tamper-evidence are operator-managed at the database level. See
  [Audit retention and export](#audit-retention-and-export).
- Inline API discover/check/certify/quality/transform/refresh operations are bounded by
  concurrency and timeout but still execute in the API process; long fleet-wide work is not queued
  as a worker job in this release.
- The web job-log drawer caps rendered history at the latest 2,000 lines; complete logs remain
  available through the download endpoint.
- The remaining platform scope is described in [`PLAN.md`](documentation/PLAN.md).

---

## Support and issues

If you hit a bug, run into an error, or have a problem while using Gasbyte, please open an issue in
the GitHub repository:

**https://github.com/sgsaravana/gasbyte/issues**

Include what you were doing, the connector or stream involved, and the relevant error output. Issues
will be triaged and addressed as soon as possible.

---

## Documentation

- [`PRD.md`](documentation/PRD.md) — product requirements and acceptance criteria.
- [`PLAN.md`](documentation/PLAN.md) — phase status, remaining roadmap, and risks.
- [`RELEASE_CHECKLIST.md`](documentation/RELEASE_CHECKLIST.md) — active 1.2.0 release gates and evidence.
- [`releases/1.2.0.md`](documentation/releases/1.2.0.md) — draft 1.2.0 release notes.
- [`releases/1.1.0.md`](documentation/releases/1.1.0.md) — previous event-trigger release notes.
- [`STABLE_RELEASE_CHECKLIST.md`](documentation/archive/STABLE_RELEASE_CHECKLIST.md) — archived
  release evidence and gates for the 1.0 release.
- [`EVENT_TRIGGERS.md`](documentation/EVENT_TRIGGERS.md) — event-trigger design, delivery semantics,
  filters, and inbound webhooks.
- [`ROLLBACK.md`](documentation/ROLLBACK.md) — image, configuration, and schema rollback behavior and limits.
- [`TEST_PLAN.md`](documentation/TEST_PLAN.md) — cluster, HA, Google Workspace, and staged-observability runbook.

Vendor-specific research and design notes are intentionally local-only and excluded from version
control.

---

## License and self-hosted responsibility

Released under the Apache License 2.0; see [`LICENSE`](LICENSE). The license is also declared in
`package.json`.

Gasbyte is self-hosted software. **You are responsible for installing, configuring, securing,
monitoring, backing up, and operating it, and for the data you process with it.** You are also
responsible for access control, secret and key management, retention, privacy, compliance, upgrades,
incident response, and disaster recovery.

The software and documentation are provided **"AS IS"**, without warranties of any kind. To the
maximum extent permitted by law, the authors and contributors are not liable for data loss, security
incidents, business interruption, regulatory penalties, or any direct, indirect, incidental, special,
or consequential damages arising from use of the software. See [`DISCLAIMER.md`](DISCLAIMER.md) for
the full self-hosted use and liability notice.
