# Gasbyte — Project Plan and Roadmap

**Current version:** 1.5.2

**Current status:** 1.4.3 release prepared; tag, CI verification, and image publication pending

**Requirements:** [`PRD.md`](PRD.md)

## 1. Delivery model

Gasbyte is delivered in phase-scoped slices. Each slice must be independently verifiable and must
preserve the previous slice's compatibility. A release is not considered complete because code
exists; it is complete when its acceptance checks run and deferred scope is explicit.

The core invariants across all phases:

- destination commit precedes checkpoint persistence;
- state is per connection and stream;
- one active job per connection;
- additive schema changes are preferred;
- operational history is separate from resumable state;
- third-party provider names do not enter tracked product documentation.

## 2. Milestones

| Phase | Milestone | Status | Outcome |
|---|---|---|---|
| P0 | Foundation | Delivered | Versioned connector protocol, runtime skeleton, migration and test harness |
| P1 | Minimum viable product | Delivered | Relational and HTTP sources, relational destination, checkpointing, minimal UI/API/CLI |
| P2 | Operational product | Delivered | Scheduler, retries, RBAC, schema policy, alerts, secrets, backup/restore, cluster package |
| P3 | Connector ecosystem | Delivered | Declarative connector path, custom connector lifecycle, compatibility adapter, certification |
| P4 | Scale and reliability | Partial | Parallel streams, resumable full refresh, state offload, queue fairness, metrics, benchmark |
| P5 | Change data capture and schema evolution | Partial | Postgres logical replication and MySQL/MariaDB binlog CDC delivered; snapshot handoff, deletes, additive schema evolution, PII hashing, lag metrics |
| P6 | Platform add-ons | Partial | Quality checks, dependency-ordered SQL transforms, lineage, usage reporting, event triggers |

## 3. Current release — 1.5.2

### Delivered

- Independent transform scheduling: SQL transform models support manual, interval, and cron
  schedules with timezone, per-model `run_after_sync` trigger control, next-run tracking, late-run
  suppression with audit, queued transform jobs with dependency closure and target merging, and
  manual run-now with dependency closure.
- Dependency-aware partial-stream SQL transforms: partial syncs run enabled models whose stream
  inputs were refreshed (including declared upstream model outputs) and skip unselected,
  unresolved, or unanalyzable dependencies with exact per-model reasons.
- BigQuery post-load transforms and quality checks: SQL transform models and quality checks run
  against Postgres or BigQuery destinations in the destination dialect, with BigQuery default
  project/dataset resolution, job timeouts, and cancellation.
- Postgres connection recovery: dropped source and destination connections between batches are
  classified as transient and retryable; read-only source sessions reconnect and retry queries on a
  fresh connection, and idle client errors no longer crash the worker.
- Typeform setup diagnostics: admin panel form URLs resolve to form IDs, API base URLs are
  normalized and validated, every configured form ID is checked, and form-not-found errors include
  the request URL and token workspace access guidance.

- Advanced per-stream column configuration: an advanced UI modal lists every source column with all
  columns selected by default, lets operators deselect columns to skip, and lets them rename any
  selected column for the destination. It is available both while choosing streams during connection
  creation or stream addition and after a stream is configured. The API persists the same selection
  and rename map for API- and CLI-created connections; the engine writes renamed destination columns
  and primary keys.

- Pre-load payload transformations: reusable external HTTP API or sandboxed inline TypeScript
  definitions under a dedicated Transformations page, with typed input attributes, default payload
  format (JSON object or JSON
  array; legacy `auto` normalizes to object), secret-referenced headers, SSRF policy,
  timeouts, retries, process-wide concurrency and optional rate limits, idempotency keys, and a
  synchronous test endpoint. A stream binds one transformation with one of three modes (per-row
  sequential, per-row parallel, or per-batch with row/byte chunking), may override payload format
  per binding, and independently assigns every declared attribute to the entire row (per-row
  modes), the entire batch (per-batch mode), a dynamic destination column, or a typed fixed value.
  Object sends one attribute object; array wraps that object in a JSON array. Bindings also configure
  the expected response format and optionally select one response attribute as the transformed
  row/batch source; otherwise responses mirror request keys, nested row keys, and row count. The
  engine rewrites bound columns or replaces the destination
  row before PII hashing and destination writes, fails closed on transform errors, and skips delete
  markers and empty mapped payloads. Stream configuration can fetch a random source record, run the
  transformation once, and show the destination row without writing to the destination. Inline
  TypeScript definitions import installed npm packages statically (for example `date-fns`),
  bundle them outside the sandbox with Bun, and run the result in a QuickJS/WASM sandbox with no
  host filesystem, network, environment, or Node APIs, memory and stack limits, and configurable
  timeouts; relative, absolute, URL, Node/Bun built-in, dynamic import, and require imports are
  rejected. The editor provides TypeScript syntax coloring, two-space Tab indentation, Prettier
  formatting, and an expanded modal view; script failures and timeouts are captured in execution
  history with redacted diagnostics.

- Transformation execution history: real sync batches record per-connection/stream transformation
  status, row counts, HTTP status, request/attempt/retry/429 counts, duration, error message, and
  secret-redacted failure request/response diagnostics. The Transformations page exposes a history
  drawer, viewer API responses omit diagnostics, and retention defaults to 30 days
  (`GASBYTE_TRANSFORM_EXECUTION_RETENTION_DAYS`).

- Event triggers: durable event outbox, connection-scoped bindings, lifecycle and post-load events,
  filters, signed/retried HTTP and chat/incident delivery, object-storage JSONL archives, delivery
  visibility and replay, and authenticated inbound webhooks with idempotency and rate limits.

- Durable queue, leases, retries, cancellation, timeouts, and job history.
- API readiness/drain, worker lease-token fencing with dedicated maintenance, and scheduler advisory-lock failover.
- Manual, interval, and calendar schedules with leader election.
- Schema discovery, manual approval, additive propagation, and pause policies.
- Relational source and destination connectors; S3/GCS JSONL object-storage destinations; HTTP
  source; Typeform source; declarative connectors; compatibility adapter for an external
  record/state protocol.
- Full-refresh and incremental reads; append, overwrite, and deduplicated writes.
- Resumable full refresh for declarative sources; large-state offload.
- CDC with snapshot handoff, commit-ordered log position advancement, delete policies, additive
  schema evolution, and lag reporting for Postgres logical replication and MySQL/MariaDB row-based
  binlog replication.
- CDC log-retention, slot/binlog, and privilege preflight with remediation text.
- Source-to-destination type-mapping matrix for the supported pairs.
- PII field hashing.
- Data quality checks with thresholds, samples, alerts, and last-good timestamps on Postgres and
  BigQuery destinations.
- Dependency-ordered SQL transform models with failure isolation on Postgres and BigQuery
  destinations.
- Derived lineage graph and optional lineage-event emission.
- Per-connection usage and optional flat-rate cost reporting.
- REST API, web UI, CLI, audit, encrypted secrets, backup/restore, metrics, and deployment packages.

### Verification gates

| Gate | Result |
|---|---|
| Type check | pending CI on tag `v1.4.3` |
| Automated suite | pending CI on tag `v1.4.3` |
| End-to-end smoke | pending CI on tag `v1.4.3` |
| Production UI build | pending CI on tag `v1.4.3` |
| Deployment manifest parse | pending CI on tag `v1.4.3` |
| Documentation links | pending CI on tag `v1.4.3` |
| Version references | pending CI on tag `v1.4.3` |

The current validation environment has no container daemon, cluster, external identity provider, or
streaming service. Browser checks use the local demo app. Cluster, SSO, and published-image surfaces
are represented by builds, parsed manifests, and unit or integration tests where possible; they are
not claimed as operationally verified.

## 4. Remaining work

### 4.1 Change data capture breadth

| Work | Priority | Dependency | Acceptance |
|---|---|---|---|
| Additional relational CDC engines | Medium | Engine-specific reader or runtime | Snapshot plus streaming changes, deletes, and schema changes for SQL Server/Oracle and other engines |
| Additional document-store CDC engine | Medium | Engine-specific reader | Snapshot and change stream with resume |
| Replay from a chosen position or timestamp | Medium | Historical diff surface | Replay reproduces deduplicated state; dry-run diff available |
| Multiple CDC streams per connection | Delivered | Shared replication stream | One read pass splits commit batches per stream; one Postgres publication/slot or one MySQL binlog connection captures all selected tables |
| Automatic drop/rename evolution | Low | Safe DDL policy | Explicit approval path; no silent destructive DDL |

### 4.2 Scale and reliability

| Work | Priority | Dependency | Acceptance |
|---|---|---|---|
| Binary columnar transport | Medium | Process/container connector transport | Throughput improvement with backpressure |
| Bounded state/log compaction | Medium | Storage policy | Retention and restore remain correct |
| Cluster-native runner | Medium | Cluster environment | Pod lifecycle and failure recovery verified |
| Multi-workspace isolation | High | Workspace-scoped API and quotas | Cross-workspace access fails closed |
| Billing-grade metering | Low | Usage reconciliation | Meter reconciles with destination counts |
| High-availability drain/failover | Medium | Multi-replica test environment | Kill any control-plane replica mid-run; one completion |
| Throughput target | Medium | Batch/COPY optimization | Re-baselined to ~26k rows/s for 100k rows; measured 26k–49k across batch 1k–10k with set-based writes and prefetch, with published capacity guidance |
| Container-isolated connectors | Medium | Sandbox runtime | Rootless isolation and egress policy verified |

### 4.3 Add-on modules

| Work | Priority | Dependency | Acceptance |
|---|---|---|---|
| External transform runner | Medium | Isolated runtime | Post-load project build runs after sync; failures reported separately (pre-load inline scripts delivered below) |
| Pre-load payload transformations | High | Transform definition and stream binding | **Delivered:** per-row/parallel/per-batch external HTTP API and sandboxed inline TypeScript transforms before destination writes |
| Transformation execution history | Medium | Persisted payload transform execution records | Delivered: per-batch execution counts, retries, rate-limit hits, duration, redacted failure diagnostics, API and history drawer, 30-day retention |
| Independent transform scheduling | Medium | Transform scheduler | **Delivered:** per-model schedules, post-sync opt-out, queued atomic transform runs, dependency closure, missed-schedule audit, and run-now |
| Event triggers | High | Durable event outbox and delivery dispatcher | **Delivered in 1.1.0:** sync lifecycle and post-load events delivered at least once to scoped webhook, chat, incident, and object-storage sinks with signatures, retries, filters, delivery visibility, replay, and inbound webhooks; see [`EVENT_TRIGGERS.md`](EVENT_TRIGGERS.md) |
| Data contracts | Low | Schema registry or local contract store | Violation blocks promotion |
| Agent integration protocol | Medium | API capability surface | List failed runs, inspect schema, and trigger retry |
| Reverse extract/load | Low | Destination-side reader | One destination adapter reused with field mapping |
| Streaming destinations | Medium | Streaming service | Idempotent append with keys |
| Declarative reconciliation | Medium | Git remote | Repository state reconciles; drift reported |
| Federated identity and provisioning | Medium | Identity provider | Login and deprovisioning verified |
| Edge/single-binary mode | Low | Packaging | Full sync with no external service beyond metadata DB |
| Additional warehouse destinations | High | Destination adapter | Row-count reconciliation and additive schema evolution |
| Object-storage destinations | Medium | Object-storage client | Round-trip schema and row count |
| Warehouse-credit costing | Low | Provider pricing feed | Cost attribution accuracy measured |

## 5. Sequencing

1. **Close correctness gaps first:** log-retention preflight, type-mapping matrix, and CDC breadth.
2. **Remove operational limits:** multi-workspace isolation, HA failover, and cluster runner.
3. **Improve throughput:** binary transport and set-based destination writes against a controlled
   benchmark.
4. **Ship remaining add-ons by user pull:** transform runtime, contracts, agent integration,
   reverse load, streaming destinations, declarative reconciliation, identity federation, edge
   packaging, additional destinations.
5. **Only then** pursue low-priority billing-grade metering and credit estimation.

## 6. Risks and mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| Connector contract changes break existing connectors | High | Version the protocol; conformance tests; compatibility adapter |
| Crash after destination commit but before checkpoint | High | Commit-ordered state; deduplicated merge; crash tests |
| CDC loses or duplicates changes at handoff | High | Snapshot position, commit-ordered acknowledgement, dedupe by key |
| Transform SQL is destructive | High | Editor-only access, connection-scoped models, dependency isolation, no automatic drops |
| Quality checks expose sensitive samples | High | Workspace-scoped read; document sample contents; future field redaction |
| Schema drift corrupts data | High | Conservative classification, approval gates, additive DDL |
| Throughput remains below target | Medium | Honest benchmark; optimize the measured bottleneck |
| Runtime dependencies are unavailable in validation | Medium | Explicit deferrals; test the parts that can run |
| Provider-specific docs leak into history | Medium | Local-only ignore rules; vendor-neutral PRD/PLAN only |

## 7. Definition of done for a slice

- Requirement behavior is implemented end to end.
- Every changed behavior has a direct test or an explicitly stated verification limit.
- Type check, full suite, end-to-end smoke, and UI build pass after the final edit.
- Deployment manifests parse.
- Documentation and version are aligned.
- Deferred items are listed with a reason, not silently omitted.
- No tracked document names a third-party provider or competing tool.

## 8. Release checklist

The active release gates and evidence live in [`RELEASE_CHECKLIST.md`](RELEASE_CHECKLIST.md).

1. Update version across package metadata, API health, API document, CLI, UI, and cluster package.
2. Run type check.
3. Run the full automated suite.
4. Run the end-to-end smoke path.
5. Build the production UI.
6. Parse deployment manifests.
7. Validate documentation links.
8. Confirm ignored local research documents remain outside version control.
9. State remaining scope and known limits.

On publication (or manual workflow dispatch), the release workflow runs CI on the tag, publishes the
image, then updates package/chart/Compose versions, the `README.md`/`PLAN.md`/`PRD.md`/`IMPLEMENTATION.md`
version markers, `RELEASE_CHECKLIST.md`, and `documentation/releases/<version>.md` on `main`. If
`main` is protected it opens a `chore/release-<version>` pull request instead of pushing directly.
