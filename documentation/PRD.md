# Gasbyte — Product Requirements Document

**Version:** 1.5.3
**Status:** implemented through the current add-on slice
**License:** Apache-2.0

## 1. Product statement

Gasbyte is a self-hosted data-movement control plane. It moves records from operational sources
into a relational warehouse, supports both batch and change-data-capture workflows, and provides the
operational controls needed to run those pipelines without a managed service.

The product is a control plane plus a connector runtime. Connectors translate a source's native
interface into a versioned record/state protocol; the runtime owns scheduling, checkpointing,
schema policy, retries, visibility, and delivery guarantees.

## 2. Problem

Teams that need recurring data movement usually face one of two choices:

- a managed service with limited deployment control, opaque costs, or data-residency constraints; or
- a collection of scripts, schedulers, and one-off connectors with no shared checkpoint, schema, or
  recovery model.

Gasbyte targets the gap: a deployable, inspectable system with durable checkpoints, explicit sync
semantics, and first-class operator controls.

## 3. Users

| Persona | Primary need |
|---|---|
| Data engineer | Define connections, streams, keys, cursors, and sync modes; recover from failures |
| Platform operator | Run the control plane, manage access and secrets, monitor jobs, restore configuration |
| Analytics engineer | Consume well-typed destination tables; add post-load transforms and quality checks |
| Viewer / auditor | Inspect job history, logs, lineage, usage, and quality outcomes without changing configuration |

## 4. Goals

1. **Reliable delivery.** Every acknowledged checkpoint corresponds to committed destination data.
2. **Recoverability.** Process termination, transient errors, and cancellations must not silently lose
   progress or corrupt destination state.
3. **Explicit semantics.** Read mode, write mode, primary key, cursor, deduplication, deletion, and
   schema policy are declared per stream.
4. **Operability.** Durable queueing, scheduling, retries, leases, cancellation, alerts, audit, and
   backup/restore are part of the product, not deployment folklore.
5. **Extensibility.** A connector protocol and declarative connector path allow coverage without
   changing the runtime.
6. **Post-load usefulness.** Quality checks, dependency-ordered SQL transforms, lineage, and usage
   reporting close the gap between "data landed" and "data is usable".
7. **Self-hosting.** A single relational database is the only mandatory stateful dependency.

## 5. Non-goals

- Managed multi-tenant SaaS, billing, and hosted connector operations.
- A general-purpose orchestration platform.
- A BI or dashboarding product.
- A first-party fleet of hundreds of connectors.
- Exactly-once delivery across arbitrary destinations; the design uses at-least-once delivery plus
  destination-side deduplication or idempotent writes.
- Network-accessible connector marketplaces or third-party plugin distribution.

## 6. Functional requirements

### 6.1 Connections and streams

- Define a source, a destination, and one or more selected streams per connection.
- Support full-refresh and incremental read modes; support append, overwrite, and deduplicated write
  modes.
- Require a primary key for deduplicated and CDC modes.
- Persist per-stream state independently.
- Allow field selection, per-column destination renaming, cursor selection, primary-key selection,
  and stream enable/disable. Column selection and renaming are available while choosing streams
  during connection creation or addition, as well as after configuration. All columns stay selected
  with identity names unless the operator changes them.
- Validate mode combinations before writing configuration or starting a run.

### 6.2 Runtime

- Claim jobs from a durable queue without duplicate active work per connection.
- Renew leases, retry classified transient failures with backoff, and enforce job timeouts.
- Support cancellation and report a terminal status.
- Commit destination batches before persisting checkpoints.
- Persist enough state to resume interrupted work; restart overwrite runs from the beginning.
- Run selected streams with bounded concurrency; fail fast on stream errors.
- Expose structured logs and job history.

### 6.3 Scheduling and schema policy

- Support manual, interval, and calendar schedules.
- Use leader election so multiple scheduler processes do not double-enqueue.
- Skip stale scheduled runs according to a grace policy.
- Discover schema before sync at a bounded interval.
- Apply additive schema changes automatically, require approval, or pause, according to policy.
- Treat breaking changes conservatively.

### 6.4 Change data capture

- Provide a snapshot followed by streaming changes.
- Advance the source cursor/log position only after destination commit and durable state.
- Emit inserts, updates, and deletes with enough metadata to apply configurable delete behavior.
- Detect relation/schema changes and update destination structure before records that need it.
- Bound each run by a target position plus idle timeout so CDC fits the durable job model.
- Support Postgres logical replication and MySQL/MariaDB row-based binlog CDC.
- Support multiple active CDC streams per connection over one shared replication stream (a Postgres
  publication/slot or one MySQL binlog connection).

### 6.5 Data quality

- Define row-count, freshness, null-fraction, and duplicate-count checks on Postgres and BigQuery
  destination streams.
- Configure thresholds and fail closed on SQL or missing-column errors.
- Store observed values, messages, sample rows, and the previous passing timestamp.
- Run enabled checks after a successful sync and on demand.
- Emit an alert on failure without rolling back successfully loaded data.

### 6.6 SQL transforms

- Define named SQL models scoped to a connection.
- Declare dependencies between models.
- Execute in topological order against Postgres or BigQuery destinations in the destination SQL
  dialect.
- Continue independent models after a failure; skip dependents of failed models.
- On partial-stream syncs, run models whose referenced stream tables were all refreshed; skip
  models reading unselected, unresolved, or unanalyzable inputs with explicit per-model reasons.
- Expose manual runs and per-model control over running after successful syncs.
- Allow each model to run independently on a manual, interval, or cron schedule with timezone,
  without syncing source data first; scheduled runs execute the model and declared upstream
  dependencies in topological order.
- Record per-model status, duration, and failure text, and attribute runs to sync, manual, or
  schedule triggers.

### 6.7 Lineage and usage

- Derive a graph from sources through streams and destination datasets to transform models.
- Optionally emit standard lineage completion events to a configured endpoint.
- Report per-connection jobs, records, bytes, runtime, and optional flat-rate cost over a day window.

### 6.8 Interfaces

- REST API with token authentication and role-based access.
- Web UI for connections, stream editing, schedules, schema review, jobs, logs, quality, transforms,
  payload transformations, usage, event triggers, delivery history, and inbound webhooks.
- CLI for sources, destinations, connections, syncs, jobs, connectors, quality, transforms, usage,
  lineage, event triggers, and administrative backup/restore.
- Migration-based schema management.
- Encrypted secrets with immutable `secret://key` references, editable readable names, and
  redaction in logs.
- Audit events for mutating operations.

### 6.9 Deployment

- Container packaging and a local process mode.
- A compose-style deployment for the control plane and workers.
- A cluster package with separate API, worker, and scheduler workloads.
- External relational database for platform metadata.

### 6.10 Event triggers

- Emit lifecycle events for queued, started, retrying, succeeded, failed, cancelled, and
  lease-expired syncs, plus post-load quality, transform, schema, connection, and CDC events.
- Store reusable trigger definitions separately from connection bindings. A connection selects which
  events and filters use each trigger.
- Deliver at least once with durable outbox records, exponential retry, dead-letter visibility, and
  manual replay.
- Support generic HTTP, chat incoming webhooks, incident event APIs, and object-storage JSONL
  archives.
- Support optional bearer/header tokens, query parameters, headers, payload templates, HMAC
  signatures, SSRF policy, and encrypted secret references.
- Filter bindings by stream, error class, or payload path/value.
- Provide authenticated inbound webhooks that enqueue a sync with a hashed token, idempotency key,
  per-minute rate limit, enabled state, and audit trail.
- Preserve the legacy alerts API, CLI, and workspace-wide alert-channel behavior until migrated.

### 6.11 Pre-load payload transformations

- Define reusable external HTTP API or inline TypeScript transformations with a name, payload
  format (JSON object, JSON array; legacy auto normalizes to object), and typed input attribute
  names. External HTTP definitions add an endpoint, secret-referenced headers, timeout, retry count,
  process-wide concurrency cap, optional per-minute rate limit, idempotency header, and
  private-network policy. Inline TypeScript definitions store source that may import installed npm
  packages statically (for example `date-fns`), bundled before execution and run in an isolated
  QuickJS/WASM sandbox with no filesystem, network, environment, or Node APIs, memory and stack
  limits, and a timeout; relative, absolute, URL, Node/Bun built-in, dynamic import, and require
  imports are rejected. Scripts
  default-export a synchronous function receiving and returning JSON. The editor provides
  TypeScript syntax coloring, two-space Tab indentation, formatting, and an expanded modal view.
  Each stream binding may override the payload format independently of the execution mode,
  expected response format (`same`, object, or array), and optional response attribute that supplies
  the transformed row/batch while other response fields are ignored.
- Bind at most one transformation per stream from the column configuration. Every declared input
  attribute is configured independently as the entire row (per-row modes), the entire batch
  (per-batch mode), a dynamic destination column (duplicates allowed), or a typed manual value;
  choose per-row sequential, per-row parallel, or per-batch execution with configurable row and byte
  chunk limits.
- Send the configured payload as a JSON object or JSON array (array wraps the attribute object);
  validate the configured response format and either mirror wrapper keys, nested row keys, and row
  count or extract the selected response attribute; write returned values back to bound destination
  columns or replace the destination row before PII hashing and destination writes.
- Provide a draft transformation preview that reads one random source record, runs the transformation
  once, and shows the request payload and destination row without writing to the destination.
- Fail closed on transform errors, never falling back to untransformed row data; skip delete markers
  and rows with no non-null mapped values.
- Persist execution history for each real sync batch: connection, stream, mode, status, row counts,
  request/attempt/retry/rate-limit-hit counts, last HTTP status, duration, error message, and
  secret-redacted failure request/response diagnostics. Expose history on the Transformations page
  and API; viewer responses omit diagnostics; default retention is 30 days.
- Retry retryable HTTP statuses and timeouts with backoff and `Retry-After`, fail fast on
  non-retryable errors, send deterministic idempotency keys, and never log request or response bodies.
- Provide a synchronous test endpoint with sample payloads and a dedicated web navigation section;
  failures include redacted outgoing request and incoming response or script execution diagnostics
  in the UI.

## 7. Non-functional requirements

| Area | Requirement |
|---|---|
| Correctness | Checkpoint after destination commit; no silent data loss |
| Recovery | Restart-safe; bounded duplication under crash/retry; idempotent deduplicated writes |
| Security | Token auth, roles, encrypted secrets, redaction, workspace-scoped queries |
| Observability | Structured logs, job history, metrics exposition, lineage, usage attribution |
| Portability | Connector protocol is language-neutral; state is portable |
| Extensibility | Connector definitions can be added without runtime changes |
| Testability | Real-database integration tests for sync, recovery, CDC, quality, and transforms |
| Performance | Bounded memory; throughput benchmarked honestly; optimization opportunities documented |

## 8. Success measures

- Automated suite green, including real-database integration tests.
- End-to-end smoke path covers endpoint creation, connection creation, sync, and destination checks.
- Crash/retry tests demonstrate no silent loss and bounded duplication.
- Schema policy, RBAC, backup/restore, quality, transforms, lineage, and usage have direct tests or
  documented verification.
- Every deferred capability is listed explicitly; no placeholder behavior is presented as complete.

## 9. Release policy

Versions are semantic; `1.0.0` is the first stable release and `1.4.3` is the current
backward-compatible feature release. A release requires:

1. type checking;
2. the full automated suite;
3. the end-to-end smoke path;
4. production UI build;
5. documentation/version alignment;
6. explicit deferrals.

## 10. Current acceptance summary

The current `1.5.3` build adds BigQuery post-load transforms and quality checks, Postgres
connection recovery after dropped connections between batches, and Typeform admin URL and
form-not-found diagnostics. It implements batch and CDC ingestion for the relational path,
per-stream column selection and destination renaming, quality checks, SQL transforms, lineage,
usage reporting, and event triggers with inbound webhooks. The feature branch adds pre-load payload
transformations for external HTTP APIs and sandboxed inline TypeScript scripts. Verification is pending on tag
`v1.4.3`; the remaining scope is tracked in [`PLAN.md`](PLAN.md) and the active gates in
[`RELEASE_CHECKLIST.md`](RELEASE_CHECKLIST.md).
