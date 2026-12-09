# Gasbyte 1.1.0 release checklist

- **Status:** Local release gates pass; tag and publish pending
- **Release:** `1.1.0`
- **Base:** `main` at `e85ad84` (merge of event-trigger phase 5) plus this close-out branch
- **Last reviewed:** 2026-12-09
- **Previous release:** [`archive/STABLE_RELEASE_CHECKLIST.md`](archive/STABLE_RELEASE_CHECKLIST.md)
  (archived 1.0 evidence)

## 1. Release scope

### Delivered

- Event triggers with a durable outbox and at-least-once dispatcher.
- Sync lifecycle events: queued, started, retrying, succeeded, failed, cancelled, and lease expiry.
- Post-load quality, transform, schema, connection, and CDC events.
- Reusable trigger definitions and connection-scoped bindings.
- Binding filters for streams, error classes, and payload paths.
- HTTP webhooks, generic chat and incident payload profiles, and S3/GCS JSONL archives.
- HMAC signatures, optional bearer/header tokens, query parameters, headers, templates, retries,
  dead-letter visibility, delivery history, replay, retention pruning, and delivery metrics.
- Authenticated inbound webhooks with hashed tokens, idempotency keys, per-minute rate limits,
  enable/disable, last-used tracking, and audit.
- Additive migrations `017_event_triggers.sql` and `018_event_filters_inbound.sql`.
- MySQL/MariaDB row-based binlog CDC, merged on `main` after 1.0.0.

### Deferred and not claimed

- Email/SMTP and message-broker trigger sinks.
- Provider-specific chat rate-limit/threading adapters.
- Strict per-connection delivery ordering.
- Workspace-wide bindings for newly created triggers.
- Per-binding URL/token/payload overrides.
- Custom CA, mutual TLS, or fixed egress addresses.
- Multi-workspace isolation.
- Inbound CLI commands, token rotation, filter editing/clearing, and record payloads on inbound
  requests.

## 2. Pre-tag gates

| Gate | Command | Result |
|---|---|---|
| Version references | `bun run verify` | Pass: all references at `1.1.0`; local documentation links pass |
| Type check | `bun run typecheck` | Pass |
| Full automated suite | `bun test` | Pass: 325 tests across 38 files; 295 pass, 30 live-service tests skipped, 0 fail |
| End-to-end smoke | `bun run scripts/e2e.ts` | Pass: API, source/destination, connection, sync, 30 destination rows, job history |
| Process HA | `bun run verify:ha-process` | Pass: API drain, worker lease recovery, scheduler failover |
| Production UI build | `bun run web:build` | Pass |
| Static manifest parse | `bun scripts/verify-manifests.ts docker-compose.yml deploy/compose/docker-compose.yml deploy/helm/gasbyte/examples/oauth2-proxy/*.yaml` | Pass: 9 documents in 6 files |
| Helm chart render | `helm lint` + `helm template` matrix in CI | Pending CI; Helm is not installed in this environment |
| Browser UI check | Demo app | Pass: trigger CRUD, bindings, filters, inbound token, delivery drawer, object-storage form |
| Cluster / SSO manual gates | [`TEST_PLAN.md`](TEST_PLAN.md) | Pending; requires Kubernetes and identity-provider access. Re-run if deployment, identity, or cluster behavior changed. |
| Git whitespace | `git diff --check` | Pass |

The 30 skipped tests require live MySQL, MariaDB, or BigQuery services; CI runs them when those
services are configured.

## 3. Upgrade and migration notes

- Migrations are forward-only and additive.
- `017_event_triggers.sql` adds trigger columns, connection bindings, event log, and delivery tables.
- `018_event_filters_inbound.sql` adds binding filters, inbound triggers, and inbound request
  idempotency/rate-limit records.
- Existing alert channels keep their URL, events, and legacy payload behavior. They remain
  workspace-wide until a binding is created.
- New trigger definitions store no legacy event subscription and are inert until bound.
- `/api/alerts` and `gb alert` remain available for one minor release.
- Workspace backups include trigger definitions and connection bindings. Event/delivery history and
  inbound request history are operational data and are excluded.
- Inbound tokens are stored only as SHA-256 hashes and shown once at creation.

## 4. Rollback notes

- The older image runs on the new schema and ignores the new tables and columns.
- Event delivery and inbound webhooks stop when rolling back to 1.0.x.
- Legacy alert channels continue through the old code path.
- Full schema rollback has no down migration; restore the metadata database from a pre-upgrade
  snapshot. See [`ROLLBACK.md`](ROLLBACK.md).

## 5. Release steps

- [ ] Merge the close-out branch to `main`.
- [ ] Confirm `bun run verify` reports `1.1.0` on the release commit.
- [ ] Tag `v1.1.0`.
- [ ] Run the release workflow and verify `verify` and `publish` jobs.
- [ ] Smoke-test the published image and chart, including amd64/arm64 indexes.
- [ ] Publish release notes with scope, upgrade/rollback notes, and deferrals. Draft:
      [`releases/1.1.0.md`](releases/1.1.0.md).
- [ ] Announce the 1.1.0 release.

## 6. Release notes outline

**Gasbyte 1.1.0 — event triggers**

- Durable event delivery with connection-scoped bindings and filters.
- Signed HTTP/chat/incident delivery, object-storage archives, retries, replay, and delivery history.
- Authenticated inbound webhooks for starting syncs with idempotency and rate limits.
- MySQL/MariaDB row-based binlog CDC included on `main`.
- Additive upgrade from 1.0.x; legacy alerts remain compatible.
- Known limits: at-least-once delivery, no strict ordering, no email/broker sinks, and no record
  payloads on inbound webhooks.
