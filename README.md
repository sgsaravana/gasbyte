# Gasbyte

Self-hosted data-movement control plane for batch and change-data-capture pipelines. The project
combines a durable scheduler and queue, a versioned connector protocol, crash-safe stream state,
schema policy, change data capture, data quality checks, SQL transforms, lineage, and usage
reporting.

**Status:** `1.0.0-beta.10`. The automated suite has 108 tests across 17 files; 18 require live MySQL or BigQuery services and run in CI. It includes a three-process end-to-end smoke path and a production UI build.

---

## What works

### Data movement

- Versioned connector protocol with record/state messages and contract tests.
- Relational and warehouse sources: Postgres, MySQL, and BigQuery catalog discovery, paged full
  refresh, and incremental reads with cursor plus primary-key state.
- HTTP source: declarative authentication, pagination, field extraction, cursor injection, and schema
  inference.
- Relational and warehouse destinations: Postgres, MySQL, and BigQuery typed tables, raw records,
  history, additive schema evolution, append/overwrite modes, and key-based upserts for deduplicated
  modes.
- Destination-committed checkpoints; interrupted full refreshes resume when safe, while overwrite
  runs restart from the beginning.
- Change data capture: consistent snapshot handoff, bounded streaming runs, commit-ordered cursor
  advancement, delete policies, additive schema changes, and lag reporting.
- Optional field hashing before raw and typed writes.
- Per-stream refresh: clear destination data, reset state, and re-snapshot.

### Operations

- Durable queue with leases, retries with backoff, cancellation, timeouts, and log retention.
- Manual, interval, and calendar schedules with leader election and stale-run policy.
- Schema policy per connection: manual approval, additive propagation, or pause on change.
- Alert delivery for failed jobs, schema changes, paused connections, successful syncs, quality
  failures, and transform failures.
- Encrypted secrets with reference resolution and log redaction.
- Backup and restore of configuration, secrets, checkpoints, quality checks, and transform models.
- Role-based access for read-only, operator, and administrative roles.
- Audit history for mutating operations.

### Data quality and transformations

- Quality checks: row count, freshness, null fraction, and duplicate count.
- Configurable thresholds, observed values, failure samples, last-good timestamps, and alerts.
- Checks run after a successful sync and on demand.
- SQL transform models scoped to a connection, with declared dependencies and topological execution.
- Independent models continue after a failure; dependents are skipped.
- Transform and quality failures are recorded separately and do not roll back committed data.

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

- REST API with token authentication and role checks.
- Web UI for connections, schema-driven connector forms, secret management, stream editing,
  schedules, schema review, jobs, logs, quality, transforms, and usage.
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
docker compose pull
docker compose up -d
```

Open <http://localhost:3000>. If the GHCR package is private, authenticate first with a token that
has `read:packages`:

```bash
echo "$GHCR_TOKEN" | docker login ghcr.io -u <github-user> --password-stdin
```

The API token defaults to `dev-token-change-me`; change `GASBYTE_API_TOKEN` and
`GASBYTE_SECRET_KEY` in `.env` before exposing the instance. Data is kept in the `pgdata` and
`gasbyte-data` volumes. The same stack is available from `deploy/compose/`.

---

## CLI

```text
gb source add|list|discover|rm
gb dest add|list
gb secret set|list|rm
gb token create --name <name> --role admin|editor|viewer | list | rm
gb alert add --name <name> --url <webhook> --events <events> | list | rm
gb connection create|list|show|check|discover|sync|refresh|rm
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
| `GASBYTE_API_TOKEN` | generated | Bootstrap administrative bearer token |
| `GASBYTE_SECRET_KEY` | generated | Key material for secret encryption; share across processes |
| `GASBYTE_DATA_DIR` | `data` | Generated token/key storage |
| `GASBYTE_PORT` / `GASBYTE_HOST` | `3000` / `0.0.0.0` | API listen address |
| `GASBYTE_WEB_ROOT` | `web/dist` | Static web UI root |
| `GASBYTE_BATCH_SIZE` | `1000` | Records per commit |
| `GASBYTE_WORKER_POLL_MS` | `1000` | Worker idle poll |
| `GASBYTE_WORKER_CONCURRENCY` | `1` | Concurrent jobs per worker process |
| `GASBYTE_STREAM_CONCURRENCY` | `1` | Streams per job, capped |
| `GASBYTE_BLOB_DIR` | `data/blobs` | Large-state blob root |
| `GASBYTE_STATE_BLOB_THRESHOLD` | `65536` | State size before offload |
| `GASBYTE_PII_SALT` | workspace id | HMAC key for configured hashed fields |
| `GASBYTE_MAX_QUEUE_DEPTH` | `1000` | Pending jobs before enqueue fails |
| `GASBYTE_LOG_RETENTION_DAYS` | `14` | Job log pruning |
| `GASBYTE_SCHEMA_CHECK_SECONDS` | `86400` | Pre-sync schema discovery interval |
| `GASBYTE_SCHEDULER_INTERVAL_MS` | `15000` | Scheduler pass interval |
| `GASBYTE_SCHEDULE_GRACE_SECONDS` | `300` | Missed-run skip threshold |
| `GASBYTE_COST_PER_GB` | `0` | Optional flat rate for usage estimates |

Optional lineage delivery is configured through the deployment environment.

### API surface

- Health, connector catalog, API description, metrics.
- Sources, destinations, connections, streams, jobs, secrets, tokens, alerts, audit.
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
- the production web build;
- deployment manifest parsing;
- documentation link validation.

Current results: type check clean, **90 pass locally plus 18 live-service tests in CI**, **end-to-end
smoke pass**, production UI build passes. The benchmark harness reports roughly 25.7k–27.2k rows/s for 100k rows in this
validation environment, with roughly 106–113 MB peak process memory.

---

## Limits

- Browser interaction, container orchestration, and cluster lifecycle are not verified in the
  current environment.
- Change data capture is implemented for one relational engine; additional engines, replay from an
  arbitrary position, and multiple active change streams per connection remain future work.
- SQL transforms and quality checks currently target the Postgres destination and run after a sync or
  on demand; the MySQL and BigQuery destinations are sync-only for now.
- A transform or quality failure is recorded and alerted, but the data-load job remains successful.
- Quality failure samples may contain source data; access is workspace-scoped, and field redaction is
  future work.
- The remaining platform scope is described in [`PLAN.md`](PLAN.md).

---

## Documentation

- [`PRD.md`](PRD.md) — product requirements and acceptance criteria.
- [`PLAN.md`](PLAN.md) — phase status, remaining roadmap, risks, and release checklist.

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
