# Implementation Status

What exists, how it is verified, and where it diverges from the product plan.

**Status:** `1.5.3`. The current release adds BigQuery post-load transforms and quality checks,
Postgres dropped-connection recovery, and Typeform admin URL and form-not-found diagnostics. It
builds on advanced per-stream column configuration: the web UI lists every source column with all
columns selected by default, lets operators deselect columns and rename selected columns for the
destination, both while choosing streams and after configuration, and the engine applies the mapping
to destination DDL, records, and primary keys. It builds on event triggers (durable outbox,
connection bindings, filters, signed/retried HTTP and chat/incident delivery, object-storage
archives, delivery replay, and authenticated inbound webhooks) alongside API readiness/drain, worker
lease-attempt fencing, scheduler advisory-lock failover, data quality checks, dependency-ordered SQL
transforms, a derived lineage graph with optional standard lineage events, per-connection usage
reporting, and S3/GCS JSONL object-storage destinations. P1 reliability hardening adds lease-token
fencing, policy-safe schema discovery, reset-safe schema evolution, atomic inbound webhooks,
snapshot-safe CDC, collision checks, statement timeouts, and history-preserving backups. Postgres
connection recovery classifies connection-loss errors and connection-exception SQLSTATEs as
transient/retryable, reconnects read-only source sessions and destination clients after a drop, and
keeps idle client errors from crashing the worker. P2 runtime efficiency adds LISTEN/NOTIFY worker
and dispatcher wakeups, a single elected event dispatcher, per-connection queue locking with bounded
depth checks, batched audit/log/progress writes, bounded inline API operations, configurable
retention for jobs/results/audit/events, and cheaper engine batch accounting. Remaining P2
efficiency work adds lazy-loaded web feature modules with a minified vendor-split bundle,
visibility-aware dashboard polling, notification-driven SSE job logs with a bounded client window,
and Helm blob-store values/env wiring for S3/GCS multi-replica workers. **The automated suite,
three-process end-to-end smoke path, and production UI build cover the release gates; environment-
backed tests are skipped without live MySQL, MariaDB, or BigQuery services and run in CI.**

---

## 1. Implemented

| Area | What works | Key locations |
|---|---|---|
| Protocol | Versioned record/state messages, line-delimited codec, conformance tests | `src/protocol/` |
| Domain | Catalogs, stream configuration, mode validation, primary keys, cursors, selected columns, destination column renames | `src/core/` |
| Schedules | Manual, interval, and calendar schedules; timezones; missed-run policy | `src/core/schedule.ts` |
| Metadata | Migrations for configuration, jobs, states, logs, secrets, audit, tokens, alerts, connector manifests, priorities, blob pointers, quality, transforms, event triggers, bindings, deliveries, inbound webhooks, lease fencing, and retention indexes | `src/db/migrations/` |
| Sync engine | Batch commit, prefetch pipeline, single-serialization batch byte accounting, identical-state write skip, checkpointing, overwrite restart, parallel streams, destination-target collision rejection, reset-safe schema evolution, fail-fast abort, statement timeouts, redaction | `src/runtime/engine.ts`, `src/runtime/concurrency.ts` |
| Queue | Lease-UUID/attempt fencing, retries, immediate queued-job cancellation, priority ordering, per-connection enqueue lock, bounded depth check, LISTEN/NOTIFY wakeups, batched logs, dedicated advisory-locked maintenance and retention, worker concurrency | `src/db/queue.ts`, `src/runtime/worker.ts` |
| Scheduler | Leader-elected pass, due connections, missed-run policy | `src/scheduler/` |
| Schema policy | Locked pre-sync/manual discovery evaluation, mandatory approval while pending, additive propagation, breaking-change pause | `src/runtime/schema.ts` |
| Relational connectors | Postgres, MySQL, and BigQuery sources with discovery, paged full refresh, and keyset incremental reads; Postgres/MySQL JSON recordset and BigQuery JSON UNNEST set-based writes, with legacy parameterized/streaming fallbacks; typed/raw/history destinations with additive DDL and row error capture; BigQuery key-based upserts | `src/connectors/` |
| Object-storage destinations | S3 and GCS JSONL writers with append/overwrite modes, run-scoped object keys, optional gzip, prefix cleanup, and bucket checks | `src/connectors/object-storage.ts`, `destination-s3.ts`, `destination-gcs.ts` |
| SaaS form source | Typeform form discovery, source-setup workspace/table and form multi-selects from connector field options, discovery scoped to selected workspaces plus explicit forms, personal access token authentication, flattened answer columns, and `submitted_at` cursor reads | `src/connectors/source-typeform.ts` |
| Change data capture | Native logical replication, keyset snapshot spooling outside long transactions, per-stream MySQL checkpoints, bounded streaming, cursor advancement after commit, delete policies, relation-driven schema changes | `src/connectors/` |
| PII and refresh | Field hashing before writes; destination clear, state reset, and re-snapshot per stream | `src/runtime/engine.ts`, `src/connectors/` |
| Declarative connectors | Authentication, page/offset/cursor/link pagination, templating, retries, rate limits, resumable full refresh | `src/cdk/` |
| Custom connectors | Manifest storage, resolution cache, semantic-version and breaking-change gates | `src/connectors/` |
| External protocol adapter | Starts external processes, parses schema/record/state messages, resumes from state, aborts children | `src/connectors/` |
| Certification | Specification, connectivity, discovery, read, pagination termination, state-resume checks | `src/cdk/` |
| State storage | Inline JSON under threshold; immutable content-addressed blob offload above it; file, S3, or GCS backend; snapshot backups include offloaded state | `src/db/repo.ts`, `src/runtime/blob-store.ts`, `src/runtime/backup.ts` |
| Metrics | Prometheus-style exposition derived from jobs, attempts, and connections | `src/runtime/metrics.ts`, `src/api/server.ts` |
| Data quality | Row count, freshness, null fraction, and duplicate count against Postgres or BigQuery destinations; selected-stream and column-rename mapping, thresholds, samples, last-good time, alerts, cancel/timeout support | `src/db/quality-repo.ts`, `src/runtime/quality.ts` |
| SQL transforms | Connection-scoped named models, dependency DAG, topological execution, failure isolation, post-sync opt-out and manual runs, per-model interval/cron schedules, queued transform jobs with target merging, dependency-closure execution, Postgres and BigQuery destination support, dependency-aware partial-run filtering, trigger attribution, cancel/timeout support, and connection UI | `src/db/transform-repo.ts`, `src/runtime/transforms.ts`, `src/runtime/transform-dependencies.ts`, `src/scheduler/scheduler.ts`, `web/src/features/connections/sql-transforms.tsx` |
| Lineage and usage | Derived graph; optional standard lineage events; records, bytes, runtime, and optional flat-rate cost | `src/runtime/lineage.ts`, `src/api/server.ts` |
| Event triggers | Durable outbox and single elected dispatcher with notification wakeups; connection bindings and filters; sync/quality/transform/schema/connection/CDC events; HTTP, chat, incident, and object-storage sinks; signatures, retries, dead letters, replay, delivery metrics; hashed-token inbound webhooks with idempotency and rate limits | `src/core/events.ts`, `src/db/event-repo.ts`, `src/db/inbound-repo.ts`, `src/runtime/event-delivery.ts`, `src/runtime/event-dispatcher.ts` |
| API/UI/CLI | Configuration, operations, quality, transforms, usage, lineage, event triggers, delivery history, batched audit completions, throttled token touch, bounded inline connector work, lazy-loaded feature UI modules, SSE job logs, visibility-aware polling, and administrative surfaces | `src/api/`, `web/`, `src/cli/` |
| Deployment | Multi-process package and cluster manifests with secret-change rollout checksums and Helm blobStore S3/GCS wiring for multi-replica object-backed workers | `deploy/` |
| Benchmark | Embedded-database throughput harness with peak memory sampling | `scripts/bench.ts` |

### Semantics

- **Parallel streams.** Stream concurrency defaults to 4 and is bounded by configuration. MySQL
  source and destination `max_connections` budgets override that default and are combined per
  `host:port/user`, reserving one connection for transient DDL. A stream failure records the first
  error, aborts the shared signal, and stops other streams; the job then fails with that error.
  Per-stream state keys keep checkpoints independent.
- **Resumable full refresh.** Declarative page/offset/cursor/link streams persist their position after
  each batch. Append runs resume; overwrite runs restart because the destination truncates first.
- **Large state.** State above the configured threshold is written to content-addressed blob keys
  (connection, namespace, stream, and payload hashes) and referenced by URI; loading requires a
  blob store. Backends are `file` (`data/blobs`), `s3`, or `gcs` via `GASBYTE_BLOB_BACKEND`; file
  storage is local to a worker, so the Helm chart mounts a persistent volume at `/app/data` and
  refuses more than one worker replica unless that volume is `ReadWriteMany`. Backups embed
  offloaded state and import stages immutable blob keys without overwriting differing content.
- **Connector field options.** Sources can implement `listOptions(config, field)` to populate
  selectable configuration values from their API; the API exposes `POST /api/connectors/:name/options`
  without saving the endpoint. Typeform uses this to load workspace/table names, form counts, and
  form titles into source multi-selects; form options include their workspace table, selecting a
  workspace auto-selects its forms without filtering the form list, selected workspaces discover
  every form in them, and explicit form IDs are added to that set. Stream pickers show
  connector-provided schema titles alongside stream names.
- **Queue fairness and leases.** Manual and retry jobs outrank scheduled jobs. Claim order is
  priority, visibility, then ID. Enqueueing beyond the queue-depth limit fails explicitly; the
  depth query is bounded by the configured limit and enqueue decisions serialize per connection via
  a two-key advisory lock. The job lease defaults to 90 seconds and is configurable with
  `GASBYTE_JOB_LEASE_SECONDS` (max 86400); heartbeats renew at one third of the lease, capped at
  15 seconds. Each claim issues a fresh `lease_id`; heartbeat, progress, state,
  completion, retry, and attempt writes require the current attempt and lease. Heartbeat errors
  abort the attempt without terminal ownership writes. Pending jobs cancel immediately;
  claimed/running jobs cancel cooperatively via `gasbyte_job_cancel` notification with a heartbeat
  fallback.
- **Worker wakeups and timers.** Job enqueue/retry/requeue and event/replay changes emit pg_notify
  events; worker loops snapshot channel versions before claiming and wait for change or the next
  pending visibility deadline instead of polling every second (`GASBYTE_WORKER_POLL_MS` is now the
  idle fallback, default 30s). A single worker per fleet is elected event dispatcher through a
  session advisory lock; non-leaders retry after `GASBYTE_EVENT_LEADER_RETRY_MS`. Per-job progress
  and fallback cancel checks share one 2s timer, and DB log inserts are buffered into multi-row
  batches.
- **Retention maintenance.** The worker maintenance pass takes an advisory lock and prunes logs
  (14 days), terminal jobs/attempts (90 days), quality results (90 days), audit rows (365 days), and
  delivered/dead events/deliveries (30 days) by default; each retention window can be changed with
  its `GASBYTE_*_RETENTION_DAYS` environment variable or disabled with `0`. Indexes cover log
  timestamps, quality result timestamps, audit timestamps, terminal job timestamps, and terminal
  delivery creation timestamps.
- **Audit and inline API work.** Request audit rows are inserted before handling and semantic
  actions update immediately; completion status/duration updates are queued per API process and
  flushed in batches (250ms/200-entry), before audit reads, and on shutdown. Token `last_used_at`
  writes are throttled per token by `GASBYTE_TOKEN_TOUCH_INTERVAL_MS` (default 60s). Inline API
  discover/check/certify/clear/quality/transform operations pass through a concurrency gate and
  wall-clock timeout (`503` at capacity, `504` on timeout with abort signal).
- **Web UI and job log stream.** The web bundle is minified with stable React/UI vendor chunks and
  lazy feature modules for connections, jobs/logs, triggers, connectors, and audit. App startup
  loads its shell data once instead of reloading all endpoints on login/tab switches; dashboard
  polling intervals pause while the document is hidden and refresh on return. Job log drawers open
  a notification-driven SSE stream (`gasbyte_job_updates`) with `after` cursor resume and a 500ms
  terminal grace drain for the final worker log, replacing 500ms DB polling; the client keeps only
  the newest 2,000 lines and reconnects with bounded backoff.
- **Helm blob store.** `blobStore.backend=file|s3|gcs` selects worker state storage. Object backends
  wire the existing S3/GCS environment variables (optional credential Secrets) and skip the worker
  PVC; `worker.replicas > 1` is accepted for object backends or for file persistence with
  ReadWriteMany, and bucket/region/backend values are validated at render time.
- **Destination DDL safety.** Stream setup takes a transaction-level advisory lock per destination
  schema, preventing concurrent schema creation. A unique primary-key index exists only for
  deduplicated modes, so repeated append full refreshes remain legal. Selected streams that resolve
  to the same destination table or object prefix are rejected before any truncate/write. Overwrite
  truncation runs only on initial stream setup (`reset: true`), never on schema-evolution DDL
  (`reset: false`). Postgres/MySQL connectors apply statement timeouts and abort in-flight clients
  on cancellation.
- **Metrics are metadata-derived**, so an API replica reports the whole fleet rather than only its
  own process.
- **CDC scope.** Postgres logical replication and MySQL/MariaDB row-based binlog replication ship in
  1.1.0.
- **CDC snapshot handoff.** With no stream checkpoint, the source records the current log position
  before opening a consistent read snapshot (Postgres also captures the WAL LSN before starting
  `REPEATABLE READ`), pages each table by composite-safe primary-key keyset into a temporary spool,
  commits the snapshot transaction before any destination writes, then streams from the recorded
  position. Postgres advances the logical slot only for a slot created for this snapshot or a
  single-stream run; MySQL uses `START TRANSACTION WITH CONSISTENT SNAPSHOT` and resumes from the
  recorded file/position or GTID set. Changes committed between the position and the snapshot are
  present in both and are deduplicated by the destination. CDC streams require a primary key and a
  deduplicated write mode enforced both server-side and in the web UI.
- **Bounded CDC runs.** Each sync captures a target log position and streams until a commit reaches it,
  then stops after an idle interval. This keeps CDC inside the durable job model without a
  permanently running sidecar. All selected CDC streams in a connection share one replication stream
  (a Postgres publication/slot or one MySQL binlog connection); the engine reads them in one pass and
  splits each commit batch per stream, so a transaction touching several tables advances each
  stream's checkpoint. MySQL starts from the earliest per-stream checkpoint but filters commits
  already covered by each stream's own checkpoint and never regresses an ahead stream; Postgres
  acknowledges a commit only after all per-stream batches are consumed and state is persisted, with
  a bounded message queue.
- **Commit ordering.** The engine persists commit state before invoking the connector's
  post-commit hook; the connector advances its checkpoint only then. A crash re-delivers the last
  transaction and the destination merge deduplicates it.
- **Schema policy.** Manual discovery and pre-sync discovery both evaluate through the connection's
  policy under a per-connection advisory lock; discovery never writes stream schemas directly.
  A stored pending diff blocks every sync immediately, including when the periodic schema-check
  interval has not elapsed, and clears when a fresh evaluation is clean. Schema evolution detected
  mid-run adds destination columns without re-running overwrite truncation.
- **Column selection and renaming.** Each stream stores its selected source columns and a
  source-to-destination rename map. The connection stream picker exposes the same column dialog
  before a stream is created or added, so the first sync uses the intended selection and names. All
  columns are selected with identity names unless changed. Sources read only selected fields; the
  engine derives a destination-facing stream with renamed
  schema keys, selected fields, primary key, and cursor, renames record keys before the destination
  write (then applies an optional pre-load transformation, then PII hashing), and keeps destination
  DDL additive. Destination names must be unique among selected columns, use portable identifier
  characters, and avoid reserved metadata columns; cursor and primary-key columns must remain
  selected.
- **Pre-load payload transformations.** Workspace-scoped definitions (`payload_transforms`)
  declare a kind (`http` or `inline_ts`), input attributes, their types, a default payload format
  (`object` or `array`; legacy `auto` normalizes to `object`). HTTP definitions carry an http(s)
  endpoint, headers with `secret://key` references, timeout, retry count, process-wide concurrency,
  optional per-minute rate limit, idempotency header, and admin-gated private-network access; inline
  TypeScript definitions carry `script_source` and a timeout. One binding per stream
  (`stream_transformations`) stores the mode (`row`, `row_parallel`, `batch`), optional
  `payload_format` override, `response_format` (`same`, `object`, or `array`), optional
  `response_attribute`, per-attribute `attribute_values` sources (`row` only for per-row
  modes, `batch` only for per-batch mode, `column` with destination column name, or typed `static`
  JSON value), and batch row / byte / concurrency limits. Bindings are validated against selected
  destination columns in the stream column dialog, connection creation, and stream PATCH; column or
  attribute/type/format changes that would invalidate a binding are rejected. During sync the
  engine calls the endpoint after key renaming and before PII hashing and `writeBatch`: per-row
  modes send one row attribute object (optionally wrapped in a one-item array), while per-batch
  mode builds one attribute object for the whole batch (`batch` sources become arrays of row
  objects, dynamic columns become arrays of values, fixed values stay scalar), optionally wrapped
  in a one-item JSON array. Responses must match the configured response format; mirror mode also
  requires request wrapper keys, nested row keys, and row count, while a selected response attribute
  supplies the transformed row/batch and ignores other response keys. The engine rewrites bound
  columns or replaces the destination row. Transient HTTP errors and
  timeouts retry with backoff/`Retry-After`; non-retryable errors fail the batch closed so
  untransformed data is never written; delete markers and rows whose mapped values are all null are
  skipped. Request and response bodies are never logged, calls share a per-process semaphore and
  rate limit keyed by transform, and a deterministic payload hash is sent in the configurable
  idempotency header. The Transformations page edits definitions and runs a synchronous one-request
  test. Connection stream configuration can also preview a draft binding by reading a random record
  from the first non-empty full-refresh source batch, running the transformation once, and returning
  the request payload and final destination row (including column renames and PII hashing) without
  touching the destination; CDC-only sources are rejected for preview. Test and preview failures
  return structured diagnostics to the authenticated UI: endpoint, failure kind, HTTP status,
  attempts, duration, request ID, Retry-After, content type, and bounded outgoing-request and
  incoming-response body excerpts with resolved secrets redacted; bodies are never written to logs
  or audit details. Real syncs persist one `payload_transform_executions` row per stream batch with
  mode, status, input/matched/transformed/skipped rows, requests, attempts, retries, HTTP 429 hits,
  last HTTP status, duration, error message, and secret-redacted failure diagnostics; the
  Transformations page history drawer queries `GET /api/transformations/:id/executions`, viewer-role
  responses omit diagnostics, and worker retention prunes rows after
  `GASBYTE_TRANSFORM_EXECUTION_RETENTION_DAYS` (default 30). Inline TypeScript definitions reuse
  the same binding, payload build, response extraction, preview, test, and execution-history
  paths. Script source is validated with the TypeScript AST and bundled with Bun (ESM bundled
  outside the sandbox, with npm packages resolved from installed dependencies) before execution in
  a fresh QuickJS/WASM runtime with a 64 MiB memory limit, 512 KiB stack limit, and an interrupt
  handler enforcing the configured timeout; the sandbox has no host filesystem, network,
  environment, or Node APIs. Valid definitions have one default-exported synchronous function
  (`export default function transform(input) { ... }`) receiving and returning JSON; only static
  bare package imports are allowed (relative, absolute, URL, Node/Bun built-in, dynamic import(),
  and require() are rejected). Bundled output has a 5 MiB cap and an in-process LRU compile cache;
  named exports, async/Promise results, and non-JSON results fail closed. The web editor uses
  CodeMirror with TypeScript highlighting, two-space indentation, Prettier format (button and
  Shift+Alt+F), and an expanded modal view. Script failures and
  timeouts use failure kinds `script` and `timeout`, record `status_code = null`, do not retry, and
  include the request body and stack cause in redacted diagnostics.
- **Secret keys and names.** Each secret has an immutable `key` used by `secret://key` references
  and an editable readable `name` label. Existing secrets backfill the label from the key; changing
  the label never changes references. The CLI `secret set <key> --name <label>` sets both, and the
  API accepts the legacy `name`-only form as a key with an identical label.
- **Connection check logging.** Connector, source, destination, and connection checks emit a WARN
  log on failure with the connector kind, operation, endpoint name or ID, error class, and a
  redacted message. Request bodies and resolved secret values are not logged.
- **Deletes and PII.** Deletes emit metadata consumed by the destination's soft, hard, or ignore
  policy. Configured fields are HMAC-SHA256 hashed before raw and typed writes.
- **CDC limits.** Only row events are captured. MySQL `TRUNCATE` is DDL without row events and is not
  propagated; use `DELETE` for removals. XA-prepared groups are not reassembled, and a primary-key
  change emits the new key without removing the old one (the Postgres path shares the key-change
  limit).
- **Refresh.** A per-stream refresh truncates destination stream tables, deletes state, and enqueues a
  job; the next CDC run re-snapshots.
- **Post-load order.** A successful sync against a Postgres or BigQuery destination runs enabled
  after-sync transform models in dependency order, then enabled quality checks for the streams
  selected in that job. Models configured with `run_after_sync = false` are not run by syncs.
  Transform or quality failures are recorded and alerted but do not roll back loaded data or
  change the job from successful. Other destination connectors log an explicit warning and skip
  post-load SQL; external payload transformations still run per selected stream. On partial-stream
  runs, SQL transform models are filtered by stream dependency: models whose referenced stream
  tables were all refreshed run, while models reading unselected streams, unresolved tables, or
  statements whose dependencies cannot be analyzed are skipped with explicit per-model reasons.
  Model outputs are recognized as dependencies when `depends_on` is declared. Both query with
  statement/job timeouts and are interrupted on cancellation, canceling active BigQuery jobs.
- **Transforms.** Models are connection-scoped SQL in the destination dialect executed one statement
  per model under a per-connection advisory lock. BigQuery queries use the destination dataset as
  their default dataset. Missing dependencies and cycles produce a failed run; a failed model skips
  its dependents while independent models continue. Partial-stream runs parse single-statement SQL
  for table references, resolve destination stream tables and upstream model outputs, and skip any
  model that depends on unselected, unresolved, or unanalyzable inputs without opening a transform
  destination connection. Independent model schedules (`manual`, `interval`, or `cron` with
  timezone) arm `next_run_at`; due models within the scheduler grace window merge per connection
  into one queued `transform` job whose target list expands to each model's declared dependency
  closure. Late schedules are suppressed with a `transform.schedule.missed` audit entry. Transform
  and sync jobs share the one-active-per-connection queue constraint and destination transform
  lock, and runs record their `sync`, `manual`, or `schedule` trigger.
- **Quality.** Checks query the destination typed table, excluding soft-deleted rows by default.
  Checks are filtered to the job's selected streams, and configured column names follow the
  stream's destination column renames. Thresholds are minimum/maximum row count, maximum age,
  maximum null fraction, and maximum extra duplicate rows. Failures store up to five samples and the
  previous passing timestamp. Samples can contain data; access is workspace-scoped read.
- **Backup and restore.** Export reads all configuration tables in one repeatable-read read-only
  snapshot and includes inbound trigger definitions. CLI export writes mode `0600`. Import stages
  content-addressed blobs before the DB transaction, rewrites restored blob URIs, upserts
  configuration, and avoids cascade-deleting connections referenced by jobs, attempts, logs,
  quality results, events, or inbound requests; configuration rows absent from the backup are
  removed only when no operational history protects them.
- **Lineage and usage.** Lineage is derived from sources, connections, stream configuration,
  destination table names, and transform models; root transforms are inferred to read all connection
  datasets. Lineage event delivery is best-effort when configured. Usage aggregates jobs and attempts
  in a day window; cost is a flat per-gigabyte estimate when configured.
- **Security boundaries.** Token mode fails closed when no token is configured; shipped placeholder
  credentials are rejected. SQL transform mutations, `source-singer` configuration, creating,
  updating, or deleting secrets, `secret://` usage in destination/trigger configs, and
  private-network webhook overrides require `admin`. Editors can use saved secrets in source configs,
  including connection checks and field option discovery, without seeing their values. Viewer
  API responses redact inline credentials. HTTP/declarative/Typeform connectors and webhook targets
  use a shared egress guard that blocks private, loopback, link-local, and metadata addresses unless
  the operator sets `GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK` (connectors) or an admin enables the
  per-trigger exception; redirects are not followed. Postgres/MySQL SSL verifies certificates;
  connections behind a private CA supply its PEM certificate in `ssl_ca`.
  Postgres/MySQL connectors enforce statement timeouts and abort in-flight work on cancellation.
  Postgres CDC acknowledges committed LSNs after state persistence and bounds its message queue.
  Release images tag `latest` only for stable semver versions; Helm pod templates roll on rendered
  Secret checksum changes (or `secretChecksum` when using `existingSecret`).
- **Event triggers.** Business transitions write an event and matching delivery rows in the same
  transaction, with a savepoint so trigger bookkeeping cannot roll back a sync. Bindings select
  events plus optional stream, error-class, and payload filters, and may override the payload with
  per-event message templates, a configurable message attribute, and connection-scoped variables. Delivery is at least once with
  exponential retry, dead-letter state, signature headers, delivery history, and replay. Legacy
  alert channels remain workspace-wide until bound. Inbound webhooks authenticate with a hashed
  bearer token and atomically deduplicate by idempotency key, enforce a per-minute rate limit,
  enqueue a manual sync, record the request, and update last-used under a per-trigger advisory lock.

---

## 2. Verification

The project's package scripts run:

- static type checking;
- the full test suite;
- the real-database, multi-process end-to-end smoke path;
- the process-level HA kill/failover harness;
- Helm chart rendering and manifest parsing;
- the production UI build;
- the throughput benchmark.

Last run: **type check clean, 445 tests across 59 files (412 pass locally, 33 environment-backed
tests run in CI), end-to-end smoke pass, process-level HA failover pass, UI build passes.**

### Test coverage

- Unit tests cover cryptography and redaction, catalog diffing and validation, protocol encoding,
  JSON normalization, and migration rollback safety.
- Integration tests cover full and incremental syncs, overwrite, crash resume, deduplicated replay,
  schema refresh, row isolation, HTTP pagination, authentication/CRUD, secrets, cancellation,
  scheduling, role checks, alert delivery, backup/restore, state offload, queue priority, metrics,
  declarative connector lifecycle, external protocol adapters, CDC, quality, transforms, lineage,
  usage, and route-level audit and RBAC matrices.
- CDC tests run against a real database with logical replication enabled: snapshot, insert, update,
  soft delete, hard delete, schema evolution, PII hashing, lag metric, refresh, and re-snapshot.
- Phase 6 tests cover post-sync transform DAG execution, dependent skipping after failure, quality
  samples, lineage graph, usage totals, and lineage event payloads.
- Event-trigger tests cover the event registry and filters, signature vectors and retry
  classification, outbox fan-out, connection isolation, legacy fallback, lifecycle and failure
  events, HTTP retries/tokens/signatures, SSRF blocking, 410 disabling, delivery replay, trigger and
  binding API validation, RBAC/audit matrices, object-storage target/key handling, inbound token,
  atomic idempotency/rate-limit enforcement, and the UI route.
- P1 regression tests cover pending-schema blocking and policy-safe discovery, reset-safe schema
  evolution, destination-target collision rejection, lease-token fencing and maintenance primitives,
  immediate queued cancellation, backup history/blob preservation, shared blob backends, CDC
  dedupe validation and composite-key snapshots, selected-stream/renamed quality checks,
  dependency-aware partial-run transform filtering and skip reasons, cancel timeouts, destination
  soft-delete modes, atomic inbound concurrency,
  and web stream validation.
- P2 regression tests cover batched audit completion flushing, token-touch throttling, inline-work
  concurrency/timeout and abort behavior, notification hub snapshots/listeners/close, queue
  notifications and per-connection locking, worker notification wakeups, batched log ordering,
  retention deletions/cascades/indexes, single-serialization batch byte accounting, notification-
  driven job SSE log/state/final-log delivery and cursor resume, and capped web log-line windows.

Benchmark results on a 4 vCPU / 3.8 GiB host with an embedded Postgres:

| Rows | Batch | Sync time | Throughput | Peak memory |
|---|---|---|---|---|
| 100,000 | 1,000 | 3.85 s | 26,005 rows/s | 112 MB |
| 100,000 | 5,000 | 2.06 s | 48,577 rows/s | 135 MB |
| 100,000 | 10,000 | 2.05 s | 48,812 rows/s | 150 MB |

The v1 throughput commitment was re-baselined to roughly 26k rows/s for this workload; set-based
writes and prefetch lift batch 5,000–10,000 to about 49k. The remaining bottleneck is JSON row
construction and destination insertion, not memory. Binary/columnar transport is the next
optimization path. Capacity guidance is published in [`README.md`](../README.md).

Not executed here: container orchestration, cluster rendering, and identity-provider integration.
The web UI was checked manually against the local demo app; there is no automated browser suite.

---

## 3. Deviations from the plan

| Plan item | Built | Why |
|---|---|---|
| External CDC engines and additional relational engines | One native relational engine | No external runtime or container daemon in this environment; native logical replication is implemented and verified for one engine |
| Additional document-store CDC | Deferred | Requires an engine-specific change stream and resume model |
| Replay from an arbitrary position or timestamp | Deferred | Requires a historical diff and dry-run surface; resume uses the last committed position |
| Log-retention preflight | Delivered | Preflight fails on standby sources, non-logical `wal_level`, exhausted slots or WAL senders, a user without `REPLICATION`/superuser/`rds_replication` membership, an active/foreign/lost slot, and `max_slot_wal_keep_size=0`. It reports the configured retention size rather than predicting a time window. |
| Automatic drop/rename schema evolution | Additive DDL only | Removed columns become null; renames appear as drop plus add and require review |
| PII column exclusion and encryption | Field hashing only | HMAC hashing is implemented; exclusion and column encryption are future work |
| External transform runner | Native SQL transforms | No external transform runtime is available; native models cover the tested post-load path |
| Independent transform scheduling | Delivered | Per-model interval/cron schedules, post-sync opt-out, queued transform jobs with dependency closure, target merging, missed-schedule audit, run-now API/UI |
| Post-run job degradation | Separate run status | Data is committed before transforms and quality; failures are recorded and alerted while the data-load job remains successful |
| Identity federation, declarative reconciliation, agent integration, reverse load, streaming destinations, data contracts, edge packaging | Deferred | These require external providers, services, or packaging not available in this environment |
| Warehouse credit costing | Usage plus flat rate | Records, bytes, and runtime are attributed per connection; provider credit pricing is not implemented |
| Additional warehouse destinations | Postgres, MySQL, BigQuery, S3, and GCS destinations | S3/GCS JSONL object storage shipped; additional warehouses remain future additions |
| Binary columnar transport | Deferred | Requires process/container connector transport; in-process runtime has no wire to optimize |
| Cluster-native runner | Verified by staging-equivalent render | Staging runs this chart's pod specs with single-replica rolling restarts; a direct `helm install` of `deploy/helm/gasbyte` was not run |
| Multi-workspace isolation | Deferred | API is scoped to one workspace/token set; metadata already carries workspace identifiers |
| Billing-grade metering | Deferred | Usage attribution exists; billing reconciliation is not implemented |
| High-availability drain/failover | Partial | API readiness/drain, worker lease-token fencing, and scheduler lock failover shipped, covered by integration tests and the process-level kill harness; single-replica rolling restarts verified on a cluster; multi-replica cluster verification is an accepted deferral to the first production deployment |
| Throughput commitment | Re-baselined to ~26k rows/s for 100k rows; measured 26k–49k across batch 1k–10k with set-based writes and prefetch | Measured honestly; binary/columnar transport is the remaining optimization path |
| Container-isolated connectors | Deferred | No sandbox runtime in this environment |

---

## 4. Next

1. Add process/container connector transport with bounded binary transport.
2. Add binary or columnar destination writes to close the remaining throughput gap.
3. Add multi-workspace scoping and billing-grade usage reconciliation.
4. Verify multi-replica HA drain/failover (Service routing, scheduler leader kill, worker lease
   recovery) on the first production deployment; add distributed tracing alongside metrics.
5. Add CDC engines for additional data stores and replay from a chosen position.
6. Add additional warehouse destinations beyond Postgres, MySQL, BigQuery, S3, and GCS.
7. Add an isolated external transform runtime, declarative reconciliation, agent integration,
   identity federation, and browser-driven UI tests.

See [`PLAN.md`](PLAN.md) for sequencing and risks, [`RELEASE_CHECKLIST.md`](RELEASE_CHECKLIST.md)
for the active release gates, and [`PRD.md`](PRD.md) for requirements and acceptance criteria.
