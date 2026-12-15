# Event Triggers — Research, Requirements, and Implementation Plan

**Status:** Implemented in `1.1.0` (phases 1–5)

**Target:** `1.1.0`

**Related:** [`PRD.md`](PRD.md) §6.10; [`PLAN.md`](PLAN.md) §4.3;
[`IMPLEMENTATION.md`](IMPLEMENTATION.md) §1; [`RELEASE_CHECKLIST.md`](RELEASE_CHECKLIST.md)

## 1. Summary

An **event trigger** is a workspace-scoped subscription that delivers a control-plane event to an
external sink. The MVP events are sync lifecycle transitions:

- a sync is queued, starts, retries, succeeds, fails, or is cancelled;
- post-load quality and transform runs finish or fail;
- schema changes are detected, applied, or blocked;
- a connection is paused or resumed.

The existing alert-channel feature already covers a narrow version of this: terminal job success and
failure, schema changes, connection pauses, quality failures, and transform failures are POSTed as
JSON to a URL. It is not a trigger system. Delivery is fire-and-forget, there is no persistence,
retry, signature, per-connection scope, start event, cancellation event, or delivery visibility.

This document defines the requirements, the event and subscription model, the sink options, the
delivery contract, and a phased implementation plan. It recommends:

1. **Keep the existing table additively.** Evolve `alert_channels` in place with new columns; do not
   rename or replace it. The rollback policy forbids destructive migrations, and an older image must
   continue to read the table.
2. **Add a durable outbox.** New `event_log` and `event_deliveries` tables. Events are written in the
   same transaction as the state transition they describe, using a savepoint so trigger bookkeeping
   can never roll back a sync.
3. **Deliver at least once.** A dispatcher claims due deliveries with `FOR UPDATE SKIP LOCKED`,
   retries with exponential backoff and jitter, and records every attempt.
4. **Use a stable envelope and signature.** CloudEvents 1.0 JSON as the default payload shape;
   Standard Webhooks headers and HMAC-SHA256 for authenticity; a preserved legacy payload mode for
   existing alert channels.
5. **Ship transport-neutral HTTP first.** Generic HTTP webhooks cover chat incoming webhooks,
   incident-management event APIs, automation platforms, and internal services through a JSON payload
   template. First-class object-storage, email, and broker sinks follow.
6. **Separate reusable sinks from connection subscriptions.** A trigger definition owns the URL,
   token, params, headers, and default payload template. A per-connection binding selects which
   events use that trigger and may override the payload with per-event messages and variables.
   Connection settings can create a trigger inline, but the definition still lives on the trigger
   page and can be reused by other connections.

Outbound delivery is in scope. **Inbound event triggers** (an external event starts a sync) are a
separate feature and are deferred; see §14.

### Naming

`jobs.trigger` already means `manual | schedule | retry`. To avoid collision:

| Term | Meaning |
|---|---|
| **job trigger** | Why a job exists: manual, schedule, or retry |
| **event** | A fact emitted by the control plane, for example `sync.failed` |
| **event trigger** | A saved subscription that routes matching events to a sink |
| **delivery** | One attempt to send one event to one trigger |

The public API uses `/api/triggers`. The storage table remains `alert_channels` for rollback safety;
this is an internal name only.

### Documentation convention

Per [`PLAN.md`](PLAN.md) §1, tracked product documentation stays vendor-neutral. Concrete chat and
incident-management providers are supported through payload templates and adapters; this document
does not name them. A chat incoming webhook and an incident event API are both ordinary HTTP sinks
with different JSON shapes.

---

## 2. Current state

### 2.1 What exists

| Piece | Location | Behavior |
|---|---|---|
| Storage | `alert_channels` in `src/db/migrations/002_phase2.sql` | `id`, `workspace_id`, `name`, `url`, `events text[]`, `enabled`, `created_at`; unique per workspace/name |
| Repository | `src/db/repo.ts` | create, list, list enabled, delete; no update or read-one |
| Delivery | `src/runtime/alerts.ts` | `sendAlert` filters enabled channels by exact event or `*`, POSTs one JSON body, 5 s timeout, logs failures |
| Emitters | `src/runtime/worker.ts`, `schema.ts`, `quality.ts`, `transforms.ts` | six event names: `job_failed`, `schema_change`, `connection_paused`, `sync_succeeded`, `quality_failed`, `transform_failed` |
| API | `src/api/server.ts` | `GET/POST /api/alerts`, `DELETE /api/alerts/:id`; editor role |
| CLI | `src/cli/main.ts` | `gb alert add|list|rm` |
| Backup | `src/runtime/backup.ts` | includes `alert_channels` in export/import |
| Test | `tests/integration/phase2.test.ts` | one receiver verifies a single `job_failed` delivery |

### 2.2 Gaps against the requested feature

| Gap | Evidence | Impact |
|---|---|---|
| No `sync.started` event | only terminal `sendAlert` calls in `worker.ts` | cannot notify on start |
| No retry, cancellation, timeout, or lease-expiry events | `worker.ts` emits only on terminal success/permanent failure | operators miss the most common failure modes |
| Per-attempt failure is invisible | `scheduleRetry` path has no emit | transient failures and backoff are unobservable |
| Fire-and-forget delivery | `sendAlert` awaits `fetch` and discards the result | events are lost if the process dies or the receiver is down |
| No retry/backoff/dead-letter | same | a 5 s receiver outage drops the event |
| No delivery record | no table | no status, no troubleshooting, no replay |
| No scoping | channel matches every connection in the workspace | noisy, impossible to route per pipeline |
| No payload contract/version | ad-hoc `{ event, at, workspace_id, ...data }` | consumers break silently when fields change |
| No authentication or signature | URL only, no headers or HMAC | receivers cannot verify authenticity |
| No SSRF guard | `fetch(channel.url)` | a workspace editor can probe internal services |
| No update/test/enable-disable API | only create/list/delete | operational changes require delete/recreate |
| Workspace-wide only | `workspace_id` scoping | no per-connection or per-sink routing |
| Awkward worker coupling | delivery is awaited after job finish | up to 5 s added to worker turnaround per channel |

### 2.3 Constraints from the repository

- **Additive migrations only.** `tests/unit/migration-safety.test.ts` rejects `drop`, `rename`,
  `truncate`, and `delete from` in shipped SQL. New tables and nullable/defaulted columns are the
  supported path. See [`ROLLBACK.md`](ROLLBACK.md).
- **Delivery must never affect sync correctness.** Alerts are operational metadata; a webhook failure
  must not fail a sync or roll back committed data.
- **One relational database is the only mandatory stateful dependency** ([`PRD.md`](PRD.md) §4.7).
  The design cannot require an external queue or broker for core delivery.
- **Multiple workers and schedulers may run concurrently.** Delivery claiming must be safe under
  multiple processes (`SKIP LOCKED`).
- **Secrets use `secret://` references and are encrypted at rest.** Signing keys and bearer tokens
  must not be stored in plaintext or returned by the API.

### 2.4 Options considered

| Decision | Options | Choice | Why |
|---|---|---|---|
| Storage model | New `triggers` table; rename `alert_channels`; evolve `alert_channels` additively | Evolve additively | A rename/replacement breaks the rollback invariant and forces a data migration with no operational benefit; old images keep reading the table |
| Delivery mechanism | Inline `fetch`; database outbox + dispatcher; external queue/broker | Outbox + dispatcher | Survives process death, retries, and multi-worker contention without a new mandatory service; matches the commit-before-checkpoint discipline |
| Delivery guarantee | At-most-once; at-least-once; exactly-once | At-least-once | Exactly-once is not achievable across arbitrary HTTP receivers; stable event IDs make receiver dedupe practical |
| Payload shape | Ad-hoc legacy body only; CloudEvents 1.0; provider-specific bodies | CloudEvents default + legacy mode | Stable envelope, interoperable tooling, and a compatibility path for existing channels |
| Authentication | Shared URL only; HMAC signature; OAuth/mTLS | HMAC + optional secret headers | Receivers can verify without an identity provider; URL-only is unauthenticated; mTLS is deployment-specific |
| Sink strategy | One adapter per provider; generic HTTP + JSON template; both | Generic first, adapters later | Covers chat, incident, automation, and internal services with one transport and no vendor SDKs |
| Scope | Per-connection sink config; reusable sinks + connection bindings; workspace-only | Reusable triggers + per-connection event bindings | Solves routing and noise without duplicating URLs, tokens, and payload templates; per-stream filters wait for observed demand |
| Connection UX | Sink fields per event on the connection; select from a trigger list; inline create from the connection | Both: a separate trigger page plus connection-level selection and inline create | Keeps the connection screen fast while preserving central credential rotation, testing, and reuse |
| Inbound triggers | Include in the same slice; separate later | Separate | Inbound needs request auth, idempotency, rate limits, and a capability model; mixing them expands the threat surface |
| First-start tracking | `attempts = 1` check; job column flag | `jobs.start_notified` flag | A crash between claim and `markRunning` must not suppress or duplicate `sync.started`; the column is additive and ignored by old images |

---

## 3. Requirements

### 3.1 Functional

| ID | Requirement |
|---|---|
| F1 | Emit lifecycle events for queued, started, retrying, succeeded, failed, cancelled, and timed-out syncs. Terminal failures include retry exhaustion, non-retryable errors, timeout, and lease expiry. |
| F2 | Emit post-load events for quality failures and transform-run failures; optionally pass events. |
| F3 | Emit schema and connection events for pending, applied, and blocked schema changes, and connection pause/resume. |
| F4 | Separate reusable trigger definitions from connection-event bindings. A binding attaches one trigger to one connection for a non-empty set of event types; a trigger can be bound to many connections. Legacy workspace-wide alert channels remain supported until first bound. |
| F5 | Match subscriptions by exact event type, hierarchical prefix (`sync.*`), or legacy wildcard (`*`). |
| F6 | Support create, read, update, enable/disable, and delete through API and CLI; an editor can manage triggers, a viewer can read them and their deliveries. |
| F7 | Persist every emitted event and every delivery attempt with status, timestamps, attempt count, response code, and error text. |
| F8 | Deliver at least once. Retry transient failures with exponential backoff, jitter, and `Retry-After` handling; move terminal failures to a dead state. |
| F9 | Sign deliveries with HMAC-SHA256 and stable event IDs so receivers can verify authenticity and deduplicate. |
| F10 | Provide a test-delivery action and manual replay of a recorded delivery. |
| F11 | Preserve existing alert-channel behavior and payloads for channels created before the upgrade. |
| F12 | Include trigger configuration in workspace backup/export; exclude delivery history, like jobs and logs. |
| F13 | Record audit events for trigger create, update, delete, test, enable/disable, and replay. |
| F14 | Expose delivery health in the API and metrics; expose a trigger's disabled reason. |
| F15 | Never include credentials, secret values, source row data, or quality samples in a delivery payload. |
| F16 | Support generic HTTP, chat-incoming-webhook, and incident-event payload shapes through one transport and a safe JSON template. |
| F17 | Let connection settings select triggers for the primary lifecycle events (`sync.started`, `sync.succeeded`, `sync.failed`) and advanced events, plus create a trigger inline and attach it. |

### 3.2 Non-functional

| ID | Requirement |
|---|---|
| N1 | Trigger failure must never fail, delay, or roll back a sync beyond the bounded emit cost. |
| N2 | Delivery is at least once, never exactly once. Receivers must deduplicate by event ID. |
| N3 | Event emission adds one insert plus one fan-out insert per matching trigger; no network I/O in the sync path. |
| N4 | Outbox growth is bounded by retention and a per-workspace pending cap. |
| N5 | Worker replicas elect one dispatcher leader via advisory lock; claims remain safe under `SKIP LOCKED` during leader transitions. |
| N6 | The default path adds no new mandatory runtime dependency; HTTP uses the platform `fetch`. |
| N7 | The schema change is additive and an older image remains readable. |
| N8 | Secrets are resolved only at delivery time; API responses never expose secret values. |
| N9 | Delivery latency target is seconds under normal load, bounded by dispatcher poll interval, not by sync duration. |
| N10 | Documentation, OpenAPI, CLI help, and event schemas are aligned before the slice is called done. |

### 3.3 Acceptance criteria

1. A manually started sync emits `sync.queued`, `sync.started`, and `sync.succeeded` to a trigger
   bound to that connection, and each delivery is visible in the delivery log.
2. A retryable source failure emits `sync.retrying` for each attempt and exactly one `sync.failed`
   after the final attempt; a non-retryable failure emits one `sync.failed`.
3. Cancelling a running job emits `sync.cancelled`; a job killed by timeout emits `sync.failed` with
   `error.reason = "timeout"`.
4. A trigger bound to connection A for start and failure receives no success events and no events
   from connection B; an unbound legacy channel remains workspace-wide; two bound triggers both
   receive matching events.
5. A receiver returning `500` is retried; `429` honors `Retry-After`; `410` disables the trigger;
   other `4xx` responses are terminal without retry; `2xx` marks the delivery delivered.
6. A dispatcher restart after the job commit still delivers the event (outbox proof).
7. The signature verifies against the raw request body using the configured secret.
8. A pre-upgrade alert channel keeps its old URL, event names, and payload shape and still receives
   `job_failed`.
9. Delivery payloads contain no row data, samples, passwords, tokens, or resolved secrets.
10. `bun run typecheck`, the event-trigger tests, and `bun run verify` pass.

---

## 4. Event model

### 4.1 Event taxonomy

Event names are hierarchical and stable. Names are added, never renamed; a breaking payload change
creates a new event type. `sync.failed` is the single terminal failure event regardless of cause;
cause lives in `data.error.reason` (for example `timeout`, `lease_expired`, `max_attempts`,
`non_retryable`). This avoids forcing consumers to subscribe to a combinatorial set of failure names.

| Event | Fires when | Trigger point | Payload essentials | Phase |
|---|---|---|---|---|
| `sync.queued` | A new job is inserted (not an existing active job) | `enqueueJob` | job id, job trigger, priority, connection | 1 |
| `sync.started` | The first attempt transitions the job to `running` | `markRunning` with `start_notified = false` | job id, attempt, started time | 1 |
| `sync.retrying` | A retryable attempt failed and a retry was scheduled | `scheduleRetry` | attempt, error class/message, delay, next visible time, job duration | 1 |
| `sync.succeeded` | Job reaches terminal `succeeded` | `finishJob` | records, bytes, batches, job duration, transform/quality summary | 1 |
| `sync.failed` | Job reaches terminal `failed` | `finishJob`, lease reaper | attempts, error class/message, reason, retryable, job duration | 1 |
| `sync.cancelled` | Job reaches terminal `cancelled` | `finishJob` | attempts, requested-by/time, records/bytes, job duration | 1 |
| `quality.failed` | A quality check result is `failed` | `runQualityChecks` | check id/name/kind, stream, observed, message (no sample) | 1 |
| `quality.recovered` | A previously failing check passes | `runQualityChecks` | check id/name, previous failure time | 2 |
| `transform.run_failed` | A transform run finishes with failures/errors | `runTransforms` | run id, succeeded/failed/skipped, failing model names | 1 |
| `transform.run_succeeded` | A transform run completes fully | `runTransforms` | run id, counts, duration | 2 |
| `schema.change_pending` | Diff stored for manual approval | `applySchemaPolicy` | diff summary, breaking flag | 1 |
| `schema.change_applied` | Additive diff applied | `applySchemaPolicy` | changed stream/field counts | 1 |
| `schema.change_blocked` | Breaking diff pauses/rejects the connection | `applySchemaPolicy` | diff summary, reason | 1 |
| `connection.paused` | Connection status becomes `paused` | schema policy / API | reason, actor | 1 |
| `connection.resumed` | Connection status becomes `active` | API | actor | 2 |
| `cdc.snapshot_completed` | Snapshot hands off to streaming | CDC path | stream counts, final position summary | 2 |
| `cdc.lag_high` | Observed lag exceeds a configured threshold | CDC status update | stream, lag seconds, threshold | 2 |
| `cdc.retention_low` | Preflight reports dangerous log retention/slot state | preflight | check, severity, remediation text | 2 |
| `trigger.disabled` | Dispatcher disables a trigger after repeated failures or `410` | dispatcher | trigger id/name, reason, last error | 2 |

**Legacy aliases.** Existing channels subscribe to the old names. Matching maps both directions:

| Legacy name | Canonical event(s) |
|---|---|
| `job_failed` | `sync.failed` |
| `sync_succeeded` | `sync.succeeded` |
| `schema_change` | `schema.change_pending`, `schema.change_applied`, `schema.change_blocked` |
| `connection_paused` | `connection.paused` |
| `quality_failed` | `quality.failed` |
| `transform_failed` | `transform.run_failed` |
| `*` | all events |

Legacy payload mode keeps the old `event` field and old name. New payloads carry the canonical
`type`. A legacy channel subscribed to `schema_change` receives all three schema events, preserving
the old single-event behavior.

Every operational event carries a `connection_id` (or `null` for workspace-level events such as
`trigger.disabled`). Connection bindings filter on it; legacy workspace-wide channels receive all
matching events until a binding is created for them.

### 4.2 Default subscriptions

- A new **trigger definition** is a sink only; it has no implicit event subscription. It becomes
  active when a connection binding selects it for one or more events.
- The connection UI defaults a newly attached trigger to `sync.failed` unless the user chooses the
  start or success group. Start and success are opt-in to avoid noise.
- The deprecated `/api/alerts` and `gb alert` paths keep the old default of
  `["job_failed", "schema_change"]` for compatibility.
- Pre-existing alert channels keep their stored `events` array unchanged and remain workspace-wide
  until a binding is created for them. Once any binding exists, `events` is ignored.
- `sync.queued` and `sync.retrying` are opt-in. They are high-volume relative to terminal events.
- `trigger.disabled` is intended for operational self-monitoring; it is not enabled by default.

### 4.3 Ordering and volume

- Delivery order is **not guaranteed**. Events carry `id`, `time`, and per-event sequence-free
  timestamps. Consumers must deduplicate by `id` and order by `time` if they care.
- `sync.started` is emitted once per job, not per attempt. `sync.retrying` covers attempts.
  To make that exact under a crash after claim but before `markRunning`, add the additive column
  `jobs.start_notified boolean not null default false`; `markRunning` sets it and emits only when the
  update transitions it from false to true. An older image ignores the column.
- A CDC run still emits one `sync.succeeded` per job, not per batch.
- No progress events per batch or per record. That belongs to metrics/log streaming, not triggers.

---

## 5. Trigger configuration model

### 5.0 Recommended model: reusable definitions + connection bindings

Two separate concepts:

| Concept | Purpose | Storage |
|---|---|---|
| **Trigger definition** | Where and how to send: URL, token, query params, headers, payload template, signing secret, retry policy | `alert_channels` (physical name retained for rollback safety) |
| **Connection binding** | Which events on one connection use that trigger | `connection_triggers` |

A trigger definition is reusable across connections. A binding attaches one trigger to one connection
and selects the events. One trigger can serve many connections; one connection can use many triggers
for the same event. This keeps credential rotation, test delivery, payload changes, and delivery
history central.

The connection UI exposes three primary event groups plus advanced events:

| UI group | Binding event |
|---|---|
| On start | `sync.started` |
| On success | `sync.succeeded` |
| On failure | `sync.failed` |
| Advanced | `sync.queued`, `sync.retrying`, `sync.cancelled`, `quality.failed`, `transform.run_failed`, schema and CDC events |

If a trigger is selected for both start and failure, the binding is one row with
`events = ["sync.started", "sync.failed"]`.

**Why not store the webhook on the connection (the per-connection option):**

- URL, token, params, headers, and payload would be duplicated per connection and per event.
- Rotating a token means editing every connection that uses it.
- The same webhook cannot be reused, tested, or observed centrally.
- Multiple sinks per event multiply the duplication.
- Delivery logs and retries fragment by connection.

The per-connection convenience is preserved with an **inline "Create trigger and attach"** action on
the connection screen. The created definition still appears on the trigger page and remains reusable
by other connections.

**Legacy fallback.** Existing alert channels have `events` and no bindings. They remain
workspace-wide until the first binding is created. Once a trigger has any binding, its `events` array
is ignored and only bindings decide delivery. New trigger definitions store `events = '{}'`.

### 5.1 Trigger definition fields

A trigger definition is a row with the following logical fields. Storage uses existing
`alert_channels` columns plus additive columns from migration 017.

| Field | Type | Default | Meaning |
|---|---|---|---|
| `id` | uuid | generated | Delivery identity and replay scope |
| `workspace_id` | uuid | required | Tenant scope |
| `name` | text | required | Unique per workspace |
| `description` | text | null | Operator note |
| `events` | text[] | `{}` for new rows; legacy rows unchanged | Legacy workspace-wide subscription. Ignored once the trigger has any connection binding. |
| `kind` | text | `http` | `http`, `chat`, `incident`, later `object_storage`, `email`, `broker` |
| `url` | text | required for HTTP kinds | `http(s)://` or `secret://key` reference |
| `config` | jsonb | `{}` | Kind-specific settings: headers, auth, template, bucket, etc. |
| `secret_name` | text | null | Signing secret (`secrets` table name); HMAC-SHA256 |
| `payload_format` | text | `cloudevents` for new, `legacy_alert` for migrated | Envelope contract |
| `timeout_ms` | integer | `10000` | Per-attempt request timeout, clamped 1–30 s; the 60 s delivery lock is longer than the maximum |
| `max_attempts` | integer | `8` | Delivery attempts before dead |
| `allow_private_network` | boolean | `false` for new, `true` for migrated | SSRF policy exception; only admins may create, edit, test, replay, or bind private-network triggers |
| `enabled` | boolean | `true` | Dispatch switch |
| `disabled_reason` | text | null | Set by dispatcher or operator |
| `created_by` | text | null | Audit attribution |
| `created_at` | timestamptz | now | Existing column |
| `updated_at` | timestamptz | now | Last configuration change |

**Request configuration (`config`):**

| Key | Default | Meaning |
|---|---|---|
| `method` | `POST` | HTTP method; v1 sends `POST` and reserves other methods |
| `token` | null | Optional auth: `{ "secret": "name", "header": "Authorization", "prefix": "Bearer " }`. The secret is a workspace secret name, never a value. |
| `query` | `{}` | Query parameters appended to the URL; string values, `secret://` references allowed |
| `headers` | `{}` | Static request headers; `secret://` references allowed |
| `payload` | `{ "mode": "event" }` | `event` sends the canonical envelope; `template` sends the JSON template |
| `payload.template` | null | JSON object used when `payload.mode = "template"` |
| `content_type` | `application/json` | Request body content type; reserved for future formats |

`payload_format` selects the envelope contract (`cloudevents` or legacy); `config.payload.mode`
selects whether that envelope is sent whole or rendered through a custom JSON template.

**Connection binding fields (`connection_triggers`):**

| Field | Type | Meaning |
|---|---|---|
| `connection_id` | uuid | Owning connection |
| `trigger_id` | uuid | Reusable trigger definition |
| `events` | text[] | Non-empty exact, prefix, or `*` patterns for this connection |
| `filters` | jsonb | Optional stream, error-class, and payload filters |
| `payload` | jsonb | Optional per-event message/template overrides and `vars` |
| `enabled` | boolean | Per-binding mute; the trigger's own `enabled` still applies |
| `created_at` / `updated_at` | timestamptz | Audit fields |

Unique `(connection_id, trigger_id)`: one row per trigger/connection, with the `events` array holding
the selected groups. Binding creation validates that the connection and trigger belong to the same
workspace and that every event pattern is known.

### 5.2 Matching

```text
match(trigger, event):
  if not trigger.enabled: false
  bindings = bindingsFor(trigger, event.connection_id)
  if trigger.hasAnyBindings:
    for binding in bindings:
      if not binding.enabled: continue
      for pattern in binding.events:
        if eventPatternMatches(pattern, event.type): true
    return false
  // Legacy workspace-wide fallback: no bindings exist for this trigger.
  for pattern in trigger.events:
    if eventPatternMatches(pattern, event.type): true
  false
```

`eventPatternMatches` handles exact names, `sync.*` prefixes, `*`, and legacy aliases. Once a trigger
has any binding, its legacy `events` array is ignored for every connection. This avoids a trigger
silently sending to all connections after it was attached to one.

Validation rejects unknown exact names and unknown prefixes. A typo in an event name must fail at
create/update time, not silently deliver nothing. Allowed patterns are derived from the event
registry, plus the legacy names and `*`.

### 5.3 Configuration examples

Generic signed webhook definition, with optional token, query params, and the canonical event body:

```json
{
  "name": "ops-webhook",
  "kind": "http",
  "url": "https://hooks.example.internal/gasbyte",
  "config": {
    "method": "POST",
    "token": { "secret": "ops-webhook-token" },
    "query": { "source": "gasbyte", "team": "data" },
    "headers": { "X-Environment": "prod" },
    "payload": { "mode": "event" }
  },
  "secret_name": "gasbyte-webhook-signing",
  "timeout_ms": 10000,
  "max_attempts": 8
}
```

The `token` field is optional. With the default header and prefix, the request carries
`Authorization: Bearer <resolved secret>`. To use a custom header:

```text
"token": { "secret": "ops-api-key", "header": "X-API-Key", "prefix": "" }
```

Per-connection bindings select the events. This request can be sent from the connection settings
screen:

```http
PUT /api/connections/44444444-4444-4444-4444-444444444444/triggers
content-type: application/json

{
  "bindings": [
    {
      "trigger_id": "trg_ops",
      "events": ["sync.started", "sync.failed"],
      "payload": {
        "message_key": "message",
        "templates": {
          "sync.started": "{{connection.name}} started in {{vars.env}}",
          "sync.failed": "{{connection.name}} failed: {{error.message}}"
        },
        "vars": { "env": "prod" }
      }
    },
    { "trigger_id": "trg_chat", "events": ["sync.failed", "quality.failed"] },
    { "trigger_id": "trg_archive", "events": ["*"], "enabled": false }
  ]
}
```

A binding `payload` overrides the trigger definition's payload for that connection only. `templates`
maps an event type or pattern (plus `default`) to either a message string or a full JSON template.
`message_key` selects the top-level JSON attribute used for message strings (default `text`); set it
to `message`, `content`, or whatever the receiver expects. Full templates support the placeholders
below, so a binding may also send arbitrary structures. `vars` is an arbitrary JSON object exposed to
templates as `{{vars.<name>}}`. Resolution order: binding template for the event, binding pattern,
binding `default`, binding `template`, trigger `config.payload.template`, then the kind default or
CloudEvent envelope.

Chat trigger definition, where the URL itself is a secret reference and the body is a JSON template:

```json
{
  "name": "data-ops-chat",
  "kind": "chat",
  "url": "secret://data-ops-chat-webhook",
  "config": {
    "payload": {
      "mode": "template",
      "template": {
        "text": "{{connection.name}} {{event.type}}: {{error.message}} (job {{job.id}})"
      }
    }
  }
}
```

Incident trigger definition, with a stable deduplication key and a resolve action on success:

```json
{
  "name": "pipeline-incidents",
  "kind": "incident",
  "url": "secret://incident-events-url",
  "config": {
    "action_map": { "sync.failed": "trigger", "sync.succeeded": "resolve" },
    "severity_map": { "sync.failed": "error", "sync.succeeded": "info" },
    "payload": {
      "mode": "template",
      "template": {
        "event_action": "{{event.action}}",
        "dedup_key": "{{connection.id}}/sync",
        "payload": {
          "summary": "{{connection.name}} {{event.type}}",
          "severity": "{{event.severity}}",
          "source": "gasbyte",
          "custom_details": { "job": "{{job.id}}", "error": "{{error.message}}" }
        }
      }
    }
  }
}
```

Template rules:

- Templates are JSON objects, not arbitrary text. Render placeholders after parsing; values are
  JSON-escaped as strings. This prevents malformed JSON and injection into the envelope.
- Only a whitelisted variable set is available: `event.type`, `event.action` and `event.severity`
  (derived from `config.action_map` and `config.severity_map`), `connection.id/name`, `job.id`,
  `job.duration_ms`, `job.duration`, `attempt.n`, `error.class/message/reason`, `sync.*` counters, `quality.*` summary
  fields, `transform.*` summary fields, `trigger.id/name`, and binding `vars.*`. No raw config,
  secrets, row data, or samples.
- `job.duration_ms` is the elapsed time since the job first started, in milliseconds. It is present
  on `sync.retrying`, `sync.succeeded`, `sync.failed`, and `sync.cancelled` payloads; templates can
  reference it as `{{job.duration_ms}}` (the success payload also repeats it as
  `{{sync.duration_ms}}` for compatibility). `job.duration` is the same elapsed time formatted for
  humans, such as `1.5s` or `1m 5s`, and is available wherever `job.duration_ms` is.
- Per-connection binding templates have the same restrictions and enable different messages for
  `sync.started`, `sync.succeeded`, `sync.failed`, and any other event without duplicating trigger
  definitions. String messages use the binding's `message_key` (default `text`); use a JSON template
  when the receiver needs more than one field.
- Missing variables render as an empty string; tests cover that. A template that is not valid JSON
  fails validation at create/update time.

### 5.4 URL, token, and secret handling

- `url` accepts `https?://...` or `secret://key`. A resolved value must be `http(s)`. Webhook URLs
  for chat/incident sinks are commonly bearer secrets; storing them as `secret://` references keeps
  them out of API responses and backups in plaintext.
- `config.token.secret` is a workspace secret name. It is resolved only at send time and never
  returned by the API. The default placement is `Authorization: Bearer <value>`; `header` and
  `prefix` can override it for API-key style receivers.
- `config.query` and `config.headers` may contain `secret://` values. Resolve at send time. Never log
  resolved values.
- `secret_name` references a workspace secret used for HMAC signing. It is a name, not a value.
  Deleting a referenced secret is rejected while any trigger references it; remove the reference or
  delete the trigger first.
- Existing rows with plain URLs keep working. New rows may use either form.

---

## 6. Sink options

The transport layer is one HTTP sender plus adapters that shape the body. The sink list below is
ordered by implementation priority. A sink is not a separate delivery engine.

| Sink | Shape | Auth | Phase | Notes |
|---|---|---|---|---|
| Generic HTTP webhook | CloudEvents JSON or template | HMAC signature, bearer/basic via secret headers | 1 | Covers internal services, automation platforms, serverless functions, and log collectors |
| Chat incoming webhook | JSON message template | URL-as-secret, optional signature headers | 1 | No OAuth or app installation; incoming-webhook URLs are ordinary HTTP POSTs |
| Incident-management event API | JSON event template with dedup key/severity | URL/token secret | 1–2 | Needs stable dedup keys and a resolve action on success |
| Object-storage archive | JSONL append, partitioned by date | Existing object-storage credentials | 2 | Reuses the existing object-storage destination client; useful for audit and replay |
| Email (SMTP) | Subject/body template | SMTP credentials from deployment env | 3 | Requires an SMTP client dependency or a minimal SMTP sender; no per-trigger server config |
| Message broker | Event body | Broker credentials | 3 | AMQP or Kafka-compatible producer; adds a dependency and operational surface |
| Local command / script | process exec | None | Rejected | Remote code execution and container-escape risk; conflicts with the deferred container-isolation work |
| Inbound webhook → sync | HTTP request starts a job | Token + rate limit | Deferred | Separate feature; see §14 |

### 6.1 Why templates instead of provider-specific code first

Chat and incident APIs differ mainly in JSON shape, not transport. A validated JSON template gives
coverage without adding vendor SDKs, provider-specific tests, or documentation names. First-class
adapters can be added later for conveniences such as message threading, incident resolution, or
rate-limit profiles, while reusing the same delivery engine.

### 6.2 What not to build as a trigger

- **Local command execution.** It is a remote shell behind an editor role. Reject.
- **Row-level or record-level events.** Payload volume and data-exfiltration risk are unacceptable;
  use destination queries or metrics.
- **Synchronous in-sync hooks.** A slow receiver must never hold a source transaction or a stream
  worker.
- **A second queue system.** The metadata database is the queue; an external broker would add a
  mandatory stateful dependency.

---

## 7. Delivery design

### 7.1 Flow

```mermaid
flowchart LR
  ENG[Sync / schema / quality / transform] -->|same transaction| EV[(event_log)]
  EV -->|fan-out| DL[(event_deliveries)]
  DL -->|claim SKIP LOCKED| DISP[Event dispatcher]
  DISP -->|HTTP POST| SINK[Webhook / chat / incident]
  DISP -->|success| DONE[delivered]
  DISP -->|retryable| BACK[(pending, backoff)]
  BACK --> DISP
  DISP -->|terminal| DEAD[dead]
  DEAD -->|replay| BACK
  API[API / CLI] -->|read, test, replay| DL
```

### 7.2 Transactional outbox

`emitEvent(executor, event)` performs, in one database transaction:

1. insert one row into `event_log` with the canonical type, workspace, optional connection/job,
   occurrence time, and payload;
2. load enabled trigger definitions and the bindings for the event's connection;
3. match the event against each binding's patterns; for triggers with no bindings at all, fall back
   to the legacy workspace-wide `events` array;
4. insert one `event_deliveries` row per matching trigger, `unique (trigger_id, event_id)`.

`executor` is either the `Db` or a transaction client. Call sites that persist state and emit an
event must wrap both in `db.transaction`. For job transitions this means `finishJob`, `scheduleRetry`,
and `markRunning` need to accept a query executor (or gain a transactional wrapper) so the status
update and the event commit or roll back together. This closes the "committed but notification lost"
window.

**Savepoint invariant.** `emitEvent` must not let trigger bookkeeping fail a sync. When called inside
a transaction, wrap it in `SAVEPOINT event_emit`; on error, `ROLLBACK TO SAVEPOINT event_emit`, log,
and continue. The business update commits; the event is lost with a structured warning. This is a
deliberate tradeoff: correctness of data movement outranks notification completeness, and the
delivery log makes the loss visible. Outside a transaction, catch and log the same way.

### 7.3 Claiming and dispatch

A single function `dispatchDueDeliveries(db, deps, limit)`:

```sql
with due as (
  select id from event_deliveries
  where (status in ('pending', 'failed') and next_attempt_at <= now())
     or (status = 'delivering' and locked_until < now())
  order by next_attempt_at, id
  for update skip locked
  limit $1
)
update event_deliveries d
set status = 'delivering',
    attempts = d.attempts + 1,
    locked_until = now() + interval '60 seconds'
from due
where d.id = due.id
returning d.*;
```

Then, for each delivery:

1. load its trigger and event;
2. resolve the URL, headers, and signing secret;
3. build the body according to `payload_format` and `kind`;
4. POST with a timeout and no redirect following;
5. record `delivered`, `failed` with `next_attempt_at`, or `dead`.

The dispatcher runs in the worker process alongside the sync loop, bounded by a concurrency
setting. Worker replicas elect one dispatcher through a PostgreSQL session advisory lock; the
leader waits on the `gasbyte_events` notification channel (with a visibility/due-time fallback)
rather than polling. Multiple workers remain safe because claims use `SKIP LOCKED` and the lease
column if leadership transitions. A dedicated dispatcher process remains a phase-2 option for
deployments that want delivery isolated from sync load; the same function runs unchanged.

### 7.4 Retry policy

| Attempt | Delay after previous failure |
|---|---|
| 1 | immediate |
| 2 | 30 s |
| 3 | 2 min |
| 4 | 10 min |
| 5 | 30 min |
| 6 | 2 h |
| 7 | 6 h |
| 8 | 24 h |

- Add ±20% jitter to every delay to avoid synchronized retry storms.
- Honor `Retry-After` when present, capped at 24 h.
- `max_attempts` is per trigger (1–10, default 8). After the final attempt, status is `dead`.
- A `410 Gone` disables the trigger immediately and records `trigger.disabled`.
- Disabling a trigger (operator or `410`) marks its pending/failed deliveries `dead` with
  `last_error = "trigger_disabled"`. They remain visible and can be replayed after the trigger is
  re-enabled. The claim query also joins the trigger and requires `enabled`.

### 7.5 Response classification

| Response | Action |
|---|---|
| `2xx` | Delivered |
| `3xx` | Dead; redirects are not followed |
| `408`, `425`, `429` | Retry; honor `Retry-After` |
| `410` | Disable trigger, dead |
| Other `4xx` | Dead; configuration/auth problem |
| `5xx` | Retry |
| Timeout, connection reset, DNS failure | Retry |
| Response body | Read at most 64 KiB for diagnostics; never store the full body, never include it in logs if it may contain secrets |

### 7.6 Idempotency and replay

- `event_log.id` is the idempotency key; it is stable across retries and replay.
- The `webhook-id` header carries it. The raw-body signature covers it.
- Replay creates a new delivery attempt for the same event and trigger; it does not create a new
  event id. Receivers must deduplicate.
- Bulk replay is bounded by a time range and a maximum row count; it is an editor action and audited.

### 7.7 Backpressure and retention

- Default retention: 30 days for delivered/dead deliveries and their events
  (`GASBYTE_EVENT_RETENTION_DAYS`, `0` disables). Cleanup runs in the worker maintenance retention
  pass under its advisory lock with log/job/quality/audit retention, using the terminal-delivery
  creation-time index and the event-log cleanup index.
- Per-workspace pending cap (default 50,000). When exceeded, `emitEvent` refuses to insert new
  deliveries for that workspace, logs a warning, and records a metric. The sync still succeeds.
- The API exposes pending/dead counts so operators see a growing backlog before it hits the cap.

---

## 8. Payload and signature contract

### 8.1 Default envelope (CloudEvents 1.0 JSON)

```json
{
  "specversion": "1.0",
  "id": "8f14e45f-ea0b-4b7a-9a0f-3d2c1b0a9f11",
  "source": "urn:gasbyte:workspace:11111111-1111-1111-1111-111111111111",
  "type": "sync.failed",
  "time": "2026-12-08T12:34:56.789Z",
  "subject": "connection/44444444-4444-4444-4444-444444444444",
  "datacontenttype": "application/json",
  "dataschema": "urn:gasbyte:schema:sync.failed.v1",
  "data": {
    "workspace_id": "11111111-1111-1111-1111-111111111111",
    "connection": { "id": "44444444-4444-4444-4444-444444444444", "name": "orders" },
    "job": { "id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "trigger": "schedule" },
    "attempt": { "n": 3 },
    "error": {
      "class": "source",
      "message": "connection reset by peer",
      "reason": "max_attempts",
      "retryable": true
    },
    "links": {
      "job": "/api/jobs/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
      "connection": "/api/connections/44444444-4444-4444-4444-444444444444"
    }
  }
}
```

- `specversion`, `id`, `source`, `type` are required by CloudEvents; `time`, `subject`,
  `datacontenttype`, and `dataschema` are included for consumers.
- `type` is the canonical event name. `dataschema` is informational; schemas are published by
  `GET /api/event-types`.
- `links` are relative API paths. An optional `GASBYTE_PUBLIC_URL` can make them absolute at delivery
  time; otherwise consumers prepend their control-plane URL.
- Payload size cap: 64 KiB. Quality samples and transform SQL are never included.

### 8.2 Legacy payload

For `payload_format = "legacy_alert"`, the body remains exactly the current shape:

```json
{
  "event": "job_failed",
  "at": "2026-12-08T12:34:56.789Z",
  "workspace_id": "11111111-1111-1111-1111-111111111111",
  "connection": { "id": "..." },
  "job": { "id": "...", "attempts": 3 },
  "error": { "class": "source", "message": "..." }
}
```

Legacy channels keep `job_failed`, `sync_succeeded`, and the other old names. For a new event with no
legacy alias, such as `sync.started`, the `event` field carries the canonical type and the legacy
body spreads the canonical `data` at the top level. No signature headers are added unless the trigger
has `secret_name`; adding headers is backward compatible. This is the migration path: pre-existing
rows are marked `legacy_alert`, new rows default to `cloudevents`.

### 8.3 Headers and signing

Follow the Standard Webhooks conventions:

| Header | Value |
|---|---|
| `content-type` | `application/json` |
| `user-agent` | `gasbyte/<version>` |
| `webhook-id` | event id |
| `webhook-timestamp` | Unix seconds at attempt time |
| `webhook-signature` | `v1,<base64(HMAC-SHA256(secret, id + "." + timestamp + "." + rawBody))>` |
| `x-gasbyte-event` | canonical event type, for routing without parsing the body |

- The signature covers the exact bytes sent, including the id and timestamp, preventing replay of a
  captured body after the tolerance window.
- Receivers should reject timestamps older than 5 minutes and deduplicate on `webhook-id`.
- Secret values are 24–64 random bytes, base64-serialized with a `whsec_` prefix and stored through
  the existing encrypted secret store. HMAC uses the decoded bytes, matching the standard. Rotation
  is supported by allowing two space-separated signatures in the header during a rollover window
  (phase 2).
- If no `secret_name` is configured, no signature header is sent. Trigger creation warns that
  unsigned delivery is unauthenticated.

### 8.4 Redaction

The event payload is assembled from explicit fields, not by serializing a connection or job row.
Config, secrets, source records, destination URLs, SQL text, quality samples, and stack traces are
never passed through. Error messages pass through `publicError`-style redaction before emission.

---

## 9. Data model and migration

### 9.1 Migration 017 (additive only)

```sql
alter table jobs
  add column if not exists start_notified boolean not null default false;

alter table alert_channels
  add column if not exists description text,
  add column if not exists kind text not null default 'http',
  add column if not exists config jsonb not null default '{}'::jsonb,
  add column if not exists payload_format text not null default 'legacy_alert',
  add column if not exists secret_name text,
  add column if not exists timeout_ms integer not null default 10000,
  add column if not exists max_attempts integer not null default 8,
  add column if not exists allow_private_network boolean not null default false,
  add column if not exists updated_at timestamptz not null default now(),
  add column if not exists created_by text,
  add column if not exists disabled_reason text;

-- Existing channels keep their old payload and their old ability to reach private endpoints.
update alert_channels set allow_private_network = true;

create table if not exists connection_triggers (
  workspace_id uuid not null references workspaces(id) on delete cascade,
  connection_id uuid not null references connections(id) on delete cascade,
  trigger_id uuid not null references alert_channels(id) on delete cascade,
  events text[] not null
    check (cardinality(events) > 0),
  enabled boolean not null default true,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  primary key (connection_id, trigger_id)
);

create index if not exists connection_triggers_trigger
  on connection_triggers (trigger_id);

create index if not exists connection_triggers_events
  on connection_triggers using gin (events);

create table if not exists event_log (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  type text not null,
  connection_id uuid references connections(id) on delete set null,
  job_id uuid references jobs(id) on delete set null,
  occurred_at timestamptz not null,
  data jsonb not null,
  created_at timestamptz not null default now()
);

create index if not exists event_log_cleanup on event_log (created_at);
create index if not exists event_log_connection on event_log (connection_id, occurred_at desc);

create table if not exists event_deliveries (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  trigger_id uuid not null references alert_channels(id) on delete cascade,
  event_id uuid not null references event_log(id) on delete cascade,
  status text not null default 'pending'
    check (status in ('pending', 'delivering', 'delivered', 'failed', 'dead')),
  attempts integer not null default 0,
  next_attempt_at timestamptz not null default now(),
  locked_until timestamptz,
  last_status_code integer,
  last_error text,
  duration_ms integer,
  created_at timestamptz not null default now(),
  finished_at timestamptz,
  unique (trigger_id, event_id)
);

create index if not exists event_deliveries_due
  on event_deliveries (next_attempt_at, id)
  where status in ('pending', 'failed');

create index if not exists event_deliveries_trigger
  on event_deliveries (trigger_id, created_at desc);

create index if not exists event_deliveries_event
  on event_deliveries (event_id);
```

Notes:

- The table name stays `alert_channels` because a rename would violate the rollback guard. The
  repository layer names it a trigger everywhere above SQL.
- `payload_format` defaults to `legacy_alert` for migrated rows. New inserts explicitly set
  `cloudevents`.
- The `events` column default remains `{job_failed,schema_change}` for rollback compatibility. The
  new `/api/triggers` path explicitly writes `{}` and relies on `connection_triggers` bindings. The
  deprecated `/api/alerts` path keeps the old `events` behavior and remains workspace-wide until
  bound.
- `allow_private_network` is backfilled to `true` only for rows that existed at migration time;
  inserts after migration use the `false` default unless explicitly set. The API surfaces a
  "private egress" warning so operators can review legacy channels.
- `connection_triggers` is configuration and must be included in workspace export/import. Deleting a
  connection or trigger cascades its bindings.
- No `delete`, `rename`, `drop`, or `truncate` appears in the migration.
- Delivered event/delivery rows are operational history and are excluded from workspace backups.
  Trigger definitions, bindings, inbound trigger definitions, and `secret_name` references are
  included; secret values remain in the encrypted `secrets` table. Import preserves existing
  event/delivery and inbound request history instead of cascade-deleting referenced triggers.

### 9.2 Repository surface

New `src/db/event-repo.ts`:

- trigger CRUD over `alert_channels`, scoped by workspace;
- `listConnectionBindings(workspaceId, connectionId)` and `replaceConnectionBindings(...)`;
- `listTriggerUsage(workspaceId, triggerId)` for the "used by" view and delete warning;
- `listEventTypes()` from the registry, not the database;
- `insertEventAndFanout(client, event)` — used by `emitEvent`, applying bindings then legacy fallback;
- `listDeliveries(workspaceId, triggerId?, filters)`;
- `claimDueDeliveries(limit)`;
- `completeDelivery(id, outcome)`;
- `replayDelivery(workspaceId, deliveryId)`;
- `pruneEventHistory(retentionDays)`;
- `pendingDeliveryCount(workspaceId)`.

The existing `createAlertChannel`, `listAlertChannels`, `listEnabledAlertChannels`, and
`deleteAlertChannel` functions are replaced by the trigger repo; their callers (API, backup, tests)
move in the same change. `sendAlert` is deleted once call sites and tests use `emitEvent`. It is not a
public API, so no shim is needed.

---

## 10. API, CLI, and UI surfaces

### 10.1 API

All trigger routes are workspace-scoped and follow existing RBAC: `GET` requires viewer, mutations
require editor. Replay and private-network opt-in may require admin in a later policy pass; the
initial implementation follows the existing editor default.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/triggers` | List reusable definitions with enabled state, usage count, last delivery, pending/dead counts |
| `POST` | `/api/triggers` | Create definition; validates URL/secret, token, query, headers, payload template |
| `GET` | `/api/triggers/:id` | Read one definition and its usage summary |
| `PATCH` | `/api/triggers/:id` | Update name, description, URL, config, token, secret, enabled, limits |
| `DELETE` | `/api/triggers/:id` | Delete definition and cascade its bindings and delivery history |
| `POST` | `/api/triggers/:id/test` | Send a synthetic event synchronously; return status/latency/error; audit |
| `GET` | `/api/triggers/:id/connections` | List connections/events using the definition |
| `GET` | `/api/triggers/:id/deliveries` | Filter by status/event type/time; paginated |
| `POST` | `/api/triggers/:id/deliveries/:deliveryId/replay` | Reset a dead/failed delivery to pending |
| `GET` | `/api/connections/:id/triggers` | Return the connection's bindings and available trigger definitions |
| `PUT` | `/api/connections/:id/triggers` | Replace all bindings for the connection in one transaction |
| `GET` | `/api/event-types` | Event registry for the UI: names, descriptions, payload fields, legacy aliases |
| `GET` | `/api/events` | Optional event-log query for debugging (viewer) |

Backward compatibility:

- `/api/alerts` remains as a deprecated alias for one minor release, mapping to
  `kind = "http"`, `payload_format` inherited from the row, and the same event names. It returns the
  same response shape as before.
- `/api/alerts/:id` delete remains.
- After the deprecation window, remove the alias routes and the `gb alert` command; document the
  replacement in the release notes.

### 10.2 CLI

```text
gb trigger add --name <name> --url <url>|--url-secret <name> [--kind http|chat|incident]
               [--token-secret <name>] [--token-header <header>] [--token-prefix <text>]
               [--query <json>] [--headers <json>] [--payload event|template]
               [--payload-template <json>] [--secret <name>]
               [--max-attempts <n>] [--timeout-ms <n>]
gb trigger list
gb trigger show <id>
gb trigger edit <id> ...
gb trigger enable <id> | disable <id> [--reason <text>]
gb trigger test <id> [--event sync.failed]
gb trigger connections <id>
gb trigger deliveries <id> [--status dead|failed|delivered] [--limit <n>]
gb trigger replay <id> <delivery-id>
gb trigger rm <id>
gb connection triggers <connection> [--set <json>]
gb connection triggers add <connection> --trigger <id> --events <list>
gb connection triggers rm <connection> --trigger <id>
gb event types
```

`gb alert` stays as a deprecated alias for one minor release. CLI output uses the existing `print`
helper and JSON mode.

### 10.3 Web UI

There is no alert UI today, so this is a new page rather than a migration:

- **Settings → Event Triggers**: reusable definition table with name, sink kind, URL host, token
  presence, used-by count, enabled toggle, last delivery, pending/dead counts.
- **Create/edit drawer**: name, description, sink kind, URL or secret reference, method, optional
  token (secret picker, header, prefix), query params, headers, payload mode/template, signing
  secret, retry limits, private-network opt-in with a warning.
- **Usage tab**: which connections and event groups use the definition; deleting a used trigger
  shows those connections first.
- **Legacy scope badge**: a channel with a non-empty `events` array and no bindings is marked
  "All connections (legacy)" with an action to bind it to specific connections.
- **Connection detail → Event notifications**: an advanced section with a trigger binding list and
  per-binding payload messages. Each binding selects canonical events, an optional filter, an
  optional message/template per event plus connection-scoped `vars`, and a message attribute such as
  `text` or `message`; a trigger selected in two groups is one binding with two events. **Create
  trigger** opens the same drawer inline and attaches the result to the current group.
- **Connection save**: the card has its own save action or is included in the existing settings save;
  the API replaces the connection's bindings in one transaction.
- **Delivery log**: filter by status/event, expand payload (redacted), response code, error, replay
  button.
- **Test button**: sends a synthetic example for the selected event and shows the receiver response.
- Viewer role sees read-only pages and delivery logs; editor can mutate.

The UI must not fetch or render secret values; it shows secret names only. The three primary groups
are convenience labels over canonical events, not a separate event model.

### 10.4 OpenAPI and audit

- Add all routes to `src/api/openapi.ts`.
- Audit actions: `trigger.create`, `trigger.update`, `trigger.delete`, `trigger.enable`,
  `trigger.disable`, `trigger.test`, `trigger.replay`, `connection.triggers.update`.
- Audit detail includes trigger name, kind, binding event list, and changed field names, never
  URL/secret values. Existing request-level audit already records method, path, status, and actor.

---

## 11. Implementation plan

### Phase 0 — Contract freeze (S)

1. Freeze event names and payload fields in a registry module; add the legacy alias table.
2. Freeze the definition/binding split and the three primary connection event groups.
3. Freeze the v1 envelope and signing header names.
4. Add a short compatibility note to `PRD.md` and `PLAN.md`; no code behavior changes.
5. Write the event-schema fixtures used by tests and UI.

Exit: reviewed event list and payload examples; no open naming questions.

### Phase 1 — Core outbox and lifecycle events (M)

| Change | Files |
|---|---|
| Event registry, matcher, payload builders, redaction | `src/core/events.ts` (new) |
| Additive migration | `src/db/migrations/017_event_triggers.sql` (new) |
| Trigger definition CRUD, connection bindings, usage, event fan-out, delivery claim/update/replay | `src/db/event-repo.ts` (new) |
| HTTP sender, signature, template rendering, response classification | `src/runtime/event-delivery.ts` (new) |
| Dispatcher loop and maintenance tick | `src/runtime/event-dispatcher.ts` (new) |
| Replace alert emission | `src/runtime/alerts.ts` (delete), call sites in `worker.ts`, `queue.ts`, `schema.ts`, `quality.ts`, `transforms.ts` |
| Transactional job transitions | `src/db/queue.ts` (`markRunning`, `finishJob`, `scheduleRetry`, `reapExpiredLeases`), executor type |
| Dispatcher startup | `src/worker/main.ts`, `src/runtime/worker.ts` |
| Metrics | `src/runtime/metrics.ts` |
| Retention/pruning | `src/runtime/event-dispatcher.ts` or a maintenance function |
| Backup compatibility | `src/runtime/backup.ts` |
| Tests | `tests/unit/events.test.ts`, `tests/unit/webhook-signature.test.ts`, `tests/integration/event-triggers.test.ts` |

Exit: all Phase 1 acceptance criteria pass; existing alert test migrates to the new API and still
verifies the legacy payload.

### Phase 2 — API, CLI, and operations (M)

1. Add trigger definition routes, validation, test delivery, delivery listing, replay, event-type registry.
2. Add `GET/PUT /api/connections/:id/triggers` for bindings and usage, with one-transaction replacement.
3. Keep `/api/alerts` aliases and `gb alert` for one minor release.
4. Add audit actions and OpenAPI entries.
5. Add CLI commands and JSON output for definitions and connection bindings.
6. Add retention/prune and pending-cap metrics.
7. Add integration tests for RBAC, audit, backup/import, binding isolation, delivery log, replay, and deprecated aliases.

Exit: an operator can configure, test, inspect, replay, and disable a trigger without SQL.

### Phase 3 — UI (M)

1. Settings → Event Triggers list and create/edit drawer, including token, query, headers, and
   payload mode/template.
2. Connection detail → Event notifications advanced section with event selection, optional filters,
   per-event payload messages/templates, configurable message attribute, and variables; inline create
   and save.
3. Delivery log with filters and replay.
4. Test delivery result panel.
5. Empty, disabled, failing, and dead states; private-network warning for legacy channels.
6. Route-level tests for rendering and role gating where the existing test harness supports it;
   otherwise a production UI build plus a documented manual verification limit.

Exit: production UI build passes; the new page is usable for the acceptance path.

### Phase 4 — Additional sinks and adapters (L)

1. Object-storage JSONL archive, reusing the existing object-storage client and configuration.
2. First-class chat/incident adapters for rate-limit profiles, threading, and resolve actions.
3. Email/SMTP sink behind an optional dependency.
4. Broker sink behind an optional dependency and explicit deployment configuration.

Exit: each sink has a send/retry test against a local fake, and its configuration is documented.

### Phase 5 — Filters and inbound triggers (implemented)

- Connection bindings accept `filters` with `streams`, `error_classes`, and payload path/value
  matching. Filters are evaluated in the same fan-out transaction as the event pattern.
- Inbound webhooks enqueue a connection sync with a hashed bearer token, idempotency key, per-minute
  rate limit, enabled state, last-used tracking, and audit rows. Idempotency lookup, rate-limit
  accounting, job enqueue, request recording, and last-used tracking commit atomically under a
  per-trigger advisory lock, so concurrent requests cannot overshoot the limit or create duplicate
  jobs for one key.
- Public endpoint: `POST /api/inbound/:name` with `Authorization: Bearer <token>` and optional
  `Idempotency-Key`.
- Management endpoints: `GET/POST /api/connections/:id/inbound-triggers`,
  `PATCH/DELETE /api/inbound-triggers/:id`.
- Connection UI exposes binding filters and inbound webhook creation with a one-time token.
- Strict per-connection ordering remains deferred until a consumer use case requires it.

---

## 12. Test plan

### Unit

- Event matcher: exact, `sync.*`, `*`, legacy aliases, unknown name rejection, disabled trigger,
  disabled binding, connection binding isolation, and legacy fallback when no binding exists.
- Payload builder: canonical envelope, legacy envelope, redaction of secret-like fields, size cap.
- Template renderer: valid JSON, missing variable, values requiring escaping, invalid template
  rejection, whitelist enforcement.
- Signature: known HMAC-SHA256 vector; header format; timestamp tolerance verification on the
  receiver side.
- Response classification: `2xx`, `3xx`, `408`, `410`, `425`, `429` with `Retry-After`, other `4xx`,
  `5xx`, timeout, connection error.
- Backoff: schedule, jitter bounds, cap, attempt exhaustion.
- SSRF: loopback, link-local, metadata address, private range, allowed private flag, public address.

### Integration

- Migration from 016 with an existing alert channel: old fields preserved, `legacy_alert` format,
  private-network backfill, old payload still delivered.
- Trigger definition CRUD, validation, uniqueness, enable/disable, delete cascade.
- Connection binding CRUD: replace-in-one-transaction, unique per trigger/connection, event list
  validation, cross-workspace rejection, and usage counts.
- Binding isolation: a trigger bound to connection A for start/failure receives neither success nor
  connection B events; the same trigger bound to A and B delivers to both; disabling one binding
  does not disable the other.
- Legacy compatibility: an unbound alert channel remains workspace-wide; after the first binding it
  stops receiving workspace-wide events and follows only that binding.
- Fan-out to two triggers; no delivery to a disabled trigger, disabled binding, or another
  connection's trigger.
- Token, query params, and headers are applied to the request; secret values are resolved at send
  time and never returned by the API.
- Manual sync: `queued`, `started`, `succeeded`; delivery rows and payload fields.
- Retryable failure: `retrying` per attempt, one terminal `failed`; non-retryable failure: one
  `failed`.
- Cancellation and timeout: correct terminal event and reason.
- Quality failure and transform failure events; no sample rows in payload.
- Schema pending/applied/blocked and connection pause events.
- Dispatcher down during job completion, then started: event still delivered.
- Retry against a fake receiver returning `500` then `200`; `429` honors `Retry-After`;
  `410` disables; other `4xx` dead.
- Signature verification against the exact body.
- Delivery log filters, replay, pending cap, retention pruning.
- RBAC and audit matrix; backup/import round trip; deprecated `/api/alerts` alias.

### End-to-end

- Start a local HTTP receiver, create a trigger, run a sync, assert the received event sequence and
  signature.
- Kill/restart the dispatcher between commit and delivery, assert one delivery after restart.
- Assert no row data or secret values in any captured body.

### Verification commands

```bash
bun test tests/unit/events.test.ts tests/unit/webhook-signature.test.ts
bun test tests/integration/event-triggers.test.ts
bun run typecheck
bun run verify
```

The full suite and smoke path run once at the slice join, not per edit.

---

## 13. Risks and mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| Outbox insert failure rolls back a job | High | Savepoint around emit; business transition commits; log and metric on emit failure |
| Duplicate deliveries confuse consumers | Medium | Stable event id; document at-least-once; `webhook-id` dedupe; replay uses same id |
| Trigger misconfiguration silently delivers nothing | Medium | Validate event names/prefixes at write time; expose matched-delivery counts and last delivery |
| SSRF from a workspace editor | High | Default-deny private/link-local/metadata ranges; explicit per-trigger opt-in; no redirects; document egress policy |
| Legacy channels break after the upgrade | High | Additive columns; `legacy_alert` default; keep old event names; integration test with a pre-upgrade row |
| Deleting a shared trigger silently breaks many connections | Medium | Show used-by connections and event groups before delete; require confirmation; keep usage visible in the trigger list |
| Binding points at the wrong workspace or event | Medium | Validate connection/trigger workspace and event patterns at write time; foreign keys plus repo checks; test cross-workspace rejection |
| Table name `alert_channels` becomes misleading | Low | Repository and API use trigger terminology; keep the physical name for rollback safety |
| Event volume overwhelms the outbox | Medium | Failure-event default in the connection UI; opt-in start/retry; pending cap; retention; metrics |
| Delivery ordering surprises consumers | Medium | Document no ordering guarantee; event id/time; consumers dedupe and sort |
| Secret rotation breaks receivers | Medium | Dual signatures during rollover (phase 2); test endpoint; delivery log |
| Dispatcher starves under sync load | Medium | Separate loop in the worker; bounded concurrency; dedicated process option |
| Backups grow with delivery history | Low | Exclude event/delivery tables from configuration backups; prune independently |
| Template becomes an injection surface | Medium | JSON-only templates, whitelisted variables, escaped values, no code evaluation |
| Rollback to an older image | Medium | Additive migration; old image ignores new tables/columns; new trigger rows are inert until re-upgrade, documented in `ROLLBACK.md` |

### Open questions

1. Should `sync.started` be one per job or one per attempt? Recommendation: one per job, with
   `sync.retrying` for attempts. Per-attempt start is available as `sync.retrying` context.
2. Should terminal timeout be a separate event? Recommendation: no; `sync.failed` with
   `error.reason = "timeout"` keeps subscriptions simple.
3. Should lease-expiry failures emit `sync.failed` from the reaper? Recommendation: yes, with
   `error.reason = "lease_expired"`, even though there is no worker to own the emit; the reaper must
   return affected rows and fan out in the same transaction.
4. Should trigger failures disable the trigger automatically? Recommendation: only on `410` and
   repeated exhausted deliveries; otherwise keep it enabled and expose dead counts. Auto-disable
   after a fixed number of consecutive exhausted events is a phase-2 policy with an explicit
   `trigger.disabled` event to another sink.
5. Should signature headers be added to legacy channels? Recommendation: only when `secret_name` is
   configured; adding headers is backward compatible, but not all legacy receivers ignore them.
6. Should replays create a new event id? Recommendation: no; replay the same event id so consumers
   deduplicate. If an operator needs a new notification, use the test action or a new event.
7. Should delivery history survive workspace export/import? Recommendation: no; it is operational
   history, like jobs and logs. Triggers themselves are configuration and must survive.
8. How long is event history retained? Recommendation: delivered rows for 30 days by default,
   configurable by deployment. Pending rows are never pruned. Dead rows follow the same 30-day
   retention unless an operator extends it; age and count metrics make an unbounded backlog visible.
9. Should new triggers support a workspace-wide binding? Recommendation: no for v1. Legacy
   workspace-wide channels remain for compatibility; new delivery is always connection-scoped.
   A future "apply to all connections" feature needs explicit handling for connections created
   later.
10. Should a binding override the trigger URL, token, or payload? Recommendation: no. A connection
    that needs a different body or destination gets its own trigger definition. This keeps one
    source of truth and makes credential rotation predictable.
11. Should a binding select multiple triggers per event? Yes. The connection UI is multi-select;
    fan-out is already supported by the delivery model. There is no implicit deduplication between
    triggers.

---

## 14. Deferred scope

| Item | Reason |
|---|---|
| Inbound webhook → sync | Separate security model: request authentication, idempotency keys, rate limits, replay protection, and a capability model. Do not conflate with outbound triggers. |
| Local command/script sink | Remote code execution and container-escape risk; conflicts with deferred container isolation. |
| Row-level or record-level events | Data volume and exfiltration risk; destination queries are the right interface. |
| Strict ordering | Requires per-trigger serialization or sequence-based buffering; not needed for the MVP and conflicts with independent retries. |
| Exactly-once delivery | Impossible across arbitrary HTTP receivers; at-least-once plus receiver dedupe is the contract. |
| Per-stream and error-class filters | Useful after the base event volume is observed; phase 5. |
| Workspace-wide bindings for new triggers | Legacy channels cover the all-connections case; applying a new trigger to future connections needs explicit copy/default semantics. |
| Per-binding URL, token, or payload overrides | Duplicate configuration and unclear credential ownership; create a separate trigger definition instead. |
| Custom CA / mutual TLS / static source IPs | Deployment-specific networking; document an egress proxy pattern instead of building per-trigger TLS configuration. |
| Multi-workspace isolation | Existing deferred platform work; triggers inherit the current single-workspace token scope. |
| Email and broker sinks | Add dependencies and operational surface after HTTP coverage is proven. |

---

## 15. References

- CloudEvents 1.0 specification: <https://cloudevents.io/>
- Standard Webhooks specification: <https://www.standardwebhooks.com/>
- OWASP API Security Top 10, API7:2023 Server Side Request Forgery:
  <https://owasp.org/API-Security/editions/2023/en/0xa7-server-side-request-forgery/>
- Transactional outbox pattern: capture the state change and the delivery intent in one database
  transaction, then deliver asynchronously. This mirrors the sync engine's commit-before-checkpoint
  discipline.
- Repository references: `src/runtime/alerts.ts`, `src/runtime/worker.ts`, `src/db/queue.ts`,
  `src/db/migrations/002_phase2.sql`, `src/api/server.ts`, `src/runtime/backup.ts`.
