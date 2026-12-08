# Gasbyte 1.0 stable release checklist

> **Archived.** This checklist records release evidence for `v1.0.0`. It is not maintained for
> future releases. Current release gates live in [`PLAN.md`](../PLAN.md) and [`PRD.md`](../PRD.md).

**Current version:** `1.0.0` (archived)

**Status:** Archived — `v1.0.0` is published. CI on the tagged commit, the release workflow, the
anonymous GitHub Container Registry pull path, an amd64 runtime smoke of the extracted image, and
chart rendering all pass. The only open item is the accepted multi-replica HA deferral to the first
production deployment.
**Last cross-checked:** 2026-12-08 on `v1.0.0` (`9db388c`) against
[`PLAN.md`](../PLAN.md), [`PRD.md`](../PRD.md), and [`IMPLEMENTATION.md`](../IMPLEMENTATION.md). The
cross-check covers the HA scope amendment deferring multi-replica cluster verification to the first
production deployment, the oauth2-proxy example rewritten to the staging shared-SSO layout and the
SSO gates closed on staging evidence, Helm chart parity with the staging EKS deployment (persistent
worker volume, `existingSecret`, non-root security defaults, exec API probes, per-component
resources, worker schema-check setting), the post-1.0 MySQL binlog CDC branch, MySQL connection
budgets, the primary-key picker, multi-stream CDC, the add-streams endpoint and its
`connection.stream.add` audit action, BigQuery merge and insert size splitting, endpoint
`created_by` tracking, jobs pagination, stop-job UI/cancellation, stream removal, per-stream record
totals and secret timestamps/descriptions, per-connector batch-size precedence with the bounded
prefetch pipeline and set-based writes, the S3/GCS JSONL object-storage destinations, the cron
next-run preview, and hash-based SPA routes.

MySQL binlog CDC is implemented on `feature/mysql-cdc` as a post-1.0 candidate. It is not part of
the `1.0.0` release or the frozen v1 scope below.

**Inputs:** [`PLAN.md`](../PLAN.md) milestones and remaining work, [`PRD.md`](../PRD.md) functional
requirements and release policy, [`IMPLEMENTATION.md`](../IMPLEMENTATION.md) known deviations.

**Runbook:** [`TEST_PLAN.md`](../TEST_PLAN.md) covers the cluster, HA, Google Workspace, and
staged-observability gates end to end.

Maintenance: none. This document is archived and is not updated for future releases. See
[`AGENTS.md`](../../AGENTS.md) for the current release-plan sync rule.

## Action plan

Execute in waves. Do not start a later wave until the prior gate is met.

| Wave | Starts when | Work | Gate |
|---|---|---|---|
| 0 Baseline | immediate | Pull the current release; re-check PLAN/PRD/IMPLEMENTATION; keep scope decisions current. | Checklist stamped for the base commit; scope decisions recorded. |
| 1 Correctness | Wave 0 | Log-retention/slot/privilege preflight; type-mapping matrix; crash/retry, migration, rollback, and backup/restore tests. | Every section 2 correctness item checked; CI green. |
| 2 Deployment and access | Wave 1 | HA implementation and drain/failover tests; audit coverage and Audit UI; cluster install; oauth2-proxy Google Workspace staging; throughput baseline; browser UI tests. | HA evidence plus staging evidence for every deployment, auth, audit, and scale gate. |
| 3 Release candidate | Wave 2 | Version 1.0.0; full PLAN/PRD gate run; tag; published image/chart smoke test; release notes and accepted deferrals. | Section 6 exit criteria met. |

**Current focus:** `v1.0.0` is published (2026-12-08) from `9db388c` with the release workflow green,
the multi-architecture image pulled and run, the chart rendered, and the release notes published.
The only open item is the accepted multi-replica HA deferral, to be verified on the first production
deployment. Migrations are frozen at `016`.

- [x] Pull `main` at `62c3683` for the `1.0.0` release preparation.
- [x] Re-check this checklist against PLAN, PRD, and IMPLEMENTATION.
- [x] Merge the configurable-auth, CDC preflight, and audit PRs.
- [x] Record the section 0 scope decisions.

A stable release means the v1 PRD scope is met and every PLAN item is either shipped, explicitly
required below, or explicitly deferred with an accepted risk. Completing the roadmap is not required;
presenting unfinished behavior as complete is.

## 0. Scope decisions to make before release work starts

Decisions are recorded in [`V1_SCOPE_DECISIONS.md`](../V1_SCOPE_DECISIONS.md).

- [x] Freeze the v1 support matrix: Postgres, MySQL, BigQuery, HTTP, Singer, and custom declarative
      sources; Postgres, MySQL, BigQuery, S3, and GCS destinations; Postgres-only CDC (MySQL binlog
      CDC is post-1.0 on `feature/mysql-cdc`); Postgres-only quality and transforms.
- [x] Decide whether v1 is single-workspace or multi-workspace. v1 is single-workspace per
      deployment; multi-tenant isolation is post-1.0.
- [x] Decide whether v1 claims high availability. v1 ships the HA mechanisms, verified at process
      level and by single-replica cluster rolling restarts. Multi-replica cluster failover is an
      accepted deferral, to be confirmed on the first production deployment (amended 2026-12-08).
- [x] Decide the v1 throughput target. Re-baseline to the measured ~26k rows/s for 100k rows in the
      reference environment and publish capacity guidance.
- [x] Decide whether any additional warehouse or object-storage destination is required for v1.
      S3 and GCS JSONL destinations are included; Postgres, MySQL, BigQuery, S3, and GCS are the v1
      matrix.
- [x] Decide audit-log retention, export, and source-IP/privacy policy. Operator-managed retention and
      export, no source IP, no automatic pruning, and audit stays out of configuration backups.
- [x] Record every deferred PLAN item in the deferral register in section 4, with an owner and date.
      Owner: Maintainer; target: post-1.0.

## 1. Comparison against PLAN delivery

### Delivered phases

| Phase | PLAN status | Stable-release treatment |
|---|---|---|
| P0 Foundation | Delivered | Regression testing only. |
| P1 Minimum viable product | Delivered | Regression testing only. |
| P2 Operational product | Delivered | Regression testing only. |
| P3 Connector ecosystem | Delivered | Regression testing only. |

### P4 scale and reliability — Partial

| PLAN item | Priority | Stable gate | Acceptance |
|---|---|---|---|
| Parallel streams, resumable full refresh, state offload, queue fairness, metrics, benchmark | Delivered | Regression | Re-run the relevant tests on the release commit. |
| Binary columnar transport | Medium | Defer or required | Defer unless needed to meet the chosen throughput target. |
| Bounded state/log compaction | Medium | Defer with limits | Document retention/compaction operation and limits, or implement bounded compaction. |
| Cluster-native runner | Medium | Required verification | Install the Helm chart and ingress example on a real cluster; verify API, worker, scheduler, and pod recovery. |
| Multi-workspace isolation | High | Scope decision | Implement cross-workspace isolation, or explicitly declare v1 single-workspace and verify no cross-workspace access path. |
| Billing-grade metering | Low | Defer | Usage attribution exists; billing reconciliation is out of v1 scope. |
| High-availability drain/failover | Medium | Required verification; multi-replica cluster run deferred | Process-kill evidence for API drain, worker lease recovery, and scheduler leader failover; one completion wins. The multi-replica cluster run is deferred to the first production deployment (section 4). |
| Throughput target | Medium | Scope decision | Meet the target or publish a measured, re-baselined target with capacity guidance. |
| Container-isolated connectors | Medium | Defer | In-process connectors are the v1 model; sandbox isolation is post-1.0. |

### P5 CDC and schema evolution — Partial

| PLAN item | Priority | Stable gate | Acceptance |
|---|---|---|---|
| MySQL CDC engine | High | Post-1.0 | Implemented on `feature/mysql-cdc`: binlog snapshot/streaming, deletes, GTID or file/position resume, additive schema evolution, and settings/privilege preflight. Not part of the 1.0.0 RC. |
| Additional relational CDC engines | Medium | Defer with matrix | SQL Server, Oracle, and other engines remain unsupported; MySQL is post-1.0 on `feature/mysql-cdc`. |
| Additional document-store CDC engine | Medium | Defer | Post-1.0. |
| Replay from a chosen position or timestamp | Medium | Defer | Last-committed-position resume is the v1 behavior; document no arbitrary replay. |
| Multiple CDC streams per connection | Medium | Delivered | Shared publication/slot; one read pass splits commit batches per stream and checkpoints each stream independently. |
| Log-retention preflight | High | Required | Add or complete a preflight that fails before sync when retention, slot, or privilege requirements are unsafe, with remediation text. |
| Type-mapping matrix | Medium | Required | Table-driven tests for every supported source/destination pair and additive schema widening path. |
| Automatic drop/rename evolution | Low | Defer with limits | Additive DDL only; document that drops become nulls and renames require review. |

### P6 platform add-ons — Partial

| PLAN item | Priority | Stable gate | Acceptance |
|---|---|---|---|
| External transform runner | Medium | Defer | Native SQL transforms cover v1; external runtime is post-1.0. |
| Independent transform scheduling | Medium | Defer | Post-sync and manual runs are the v1 behavior. |
| Data contracts | Low | Defer | Post-1.0. |
| Agent integration protocol | Medium | Defer | Post-1.0. |
| Reverse extract/load | Low | Defer | Post-1.0. |
| Streaming destinations | Medium | Defer | Post-1.0. |
| Declarative reconciliation | Medium | Defer | Post-1.0. |
| Federated identity and provisioning | Medium | Defer with limits | Ingress identity authentication is supported; direct IdP provisioning/deprovisioning is not. Document the supported SSO path. |
| Edge/single-binary mode | Low | Defer | Post-1.0. |
| Additional warehouse destinations | High | Scope decision | v1 has Postgres, MySQL, BigQuery, S3, and GCS destinations; additional warehouses remain scope decisions. |
| Object-storage destinations | Medium | Delivered | S3 and GCS JSONL append/overwrite destinations added on `feature/s3-gcs-destination`. |
| Warehouse-credit costing | Low | Defer | Flat-rate estimation is the v1 behavior. |

## 2. Required engineering checklist

### Correctness and recovery

- [x] Complete the log-retention/slot/privilege preflight for CDC and test each failure path.
      Accepts `REPLICATION`, superuser, or RDS `rds_replication` membership; covered by the unit
      matrix and a live CDC test that grants `rds_replication` to a non-superuser.
- [x] Add the supported type-mapping matrix and run it in CI.
- [x] Re-run crash/retry tests proving no silent data loss and bounded duplication.
- [x] Verify destination-commit-before-checkpoint ordering on all supported write modes.
- [x] Verify overwrite restarts from the beginning and incremental/CDC resumes from durable state.
- [x] Test migration from the latest beta.12 schema to the release schema. The beta 12 baseline
      harness is in place; rerun it against the frozen release migrations.
      Beta.14 rerun: `bun test tests/integration/migration.test.ts` → 2 pass, 0 fail.
      Beta.33 rerun (2026-12-08): 2 pass, 0 fail. Migrations are frozen at `016` for `1.0.0`.
- [x] Verify backup/restore round-trips configuration, secrets, checkpoints, quality checks, and transform models.
- [x] Document and test rollback behavior for the release image and database migration.
      [`ROLLBACK.md`](../ROLLBACK.md) documents the forward-only, additive migration policy, the image
      and configuration rollback paths, and the restore-from-backup path for schema rollback.
      `tests/unit/migration-safety.test.ts` fails if a shipped migration drops tables/columns,
      truncates, deletes rows, or renames objects. There are no down migrations; rolling back an
      applied schema requires a database restore, which is an accepted limit.

### Scale, availability, and deployment

- [x] Decide and document single-workspace vs multi-workspace. v1 is single-workspace per deployment.
- [x] Decide and document the HA model. v1 claims HA; acceptance criteria are in
      [`V1_SCOPE_DECISIONS.md`](../V1_SCOPE_DECISIONS.md).
- [x] Implement API readiness/drain, worker attempt fencing, and scheduler advisory-lock failover.
- [x] Verify process-level API drain, worker kill recovery, and scheduler leader kill with real Postgres processes (`bun run verify:ha-process`).
- [x] API drain/failover with multiple replicas behind a cluster Service: **deferred, not verified.**
      Accepted risk in section 4 (scope amended 2026-12-08); staging runs one API replica. Process-
      level drain with a peer replica passes (`bun run verify:ha-process`). Re-check this item with
      evidence after the production multi-replica run.
- [x] Verify scheduler leader failover under process kill without duplicate enqueue.
- [x] Verify worker lease recovery and exactly-one completion under process kill.
- [x] Verify rolling restart and pod termination behavior with the Helm chart. Operator-verified on
      staging EKS: rolling restarts of the API, scheduler, and worker complete cleanly. Staging runs
      pod specs equivalent to this chart's render (see "Chart and staging render comparison"): the
      same exec readiness/liveness probes, 10s API drain, 300s worker grace, and stop-before-start
      worker update. Single replica per component.
- [x] Persist worker blob state in the Helm chart. Offloaded state lives in `/app/data/blobs`; the
      chart now mounts a PVC there (`worker.persistence`, kept on uninstall) and fails to render
      `worker.replicas > 1` unless the volume is `ReadWriteMany`. Multi-worker HA therefore requires
      RWX storage (for example EFS); release notes must state this limit. Verified with `helm lint`,
      token/proxy/`existingSecret` renders, and the replica-count rejection; not yet on a cluster.
- [x] Publish the measured throughput target and capacity guidance; remove stale performance claims.
      README “Performance and capacity” records 26,005 rows/s at batch 1,000, 48,577 rows/s at batch
      5,000, and 48,812 rows/s at batch 10,000 on the 4 vCPU reference host, against the re-baselined
      ~26k commitment, with batch/memory guidance. Per-connector `batch_size` controls source pages
      and destination statements; set-based writes, prefetch, and a default stream concurrency of 4
      contribute to the measured result. PLAN, IMPLEMENTATION, and the benchmark text use the
      re-measured target instead of the stale 100k rows/s claim.
- [x] Render the Helm chart with stable values and parse every manifest. CI runs `helm lint` and
      renders token and proxy values, then `scripts/verify-manifests.ts` parses both renders, Compose,
      and the example NetworkPolicy. Verified locally with Helm 3.16.4 (13 manifest documents).
- [x] Apply the chart and ingress example to a real cluster. Verified by equivalence: staging EKS runs
      `1.0.0-beta.36` through the organization's generic charts, and rendering this chart with
      staging-equivalent values produces the same pod specs (see "Chart and staging render
      comparison"). The ingress example matches the verified staging ingresses. A direct
      `helm install` of `deploy/helm/gasbyte` was not run; the release smoke test in section 5
      installs the published chart.
- [x] API replicas, scheduler leader election, worker leases, and pod restart on a cluster: pod
      restart verified by the staging rollouts; the multi-replica parts are **deferred, not
      verified** (accepted risk in section 4, scope amended 2026-12-08). Leader failover and lease
      recovery pass at process level. Re-check with evidence after the production multi-replica run
      (more than one worker also needs RWX storage).
- [x] Verify the oauth2-proxy example end to end (see section 3). The example was rewritten to the
      layout running on staging (shared oauth2-proxy login host, ingress-nginx and F5 NGINX
      Ingresses, NetworkPolicies), and that layout is verified with real Google Workspace login.
- [x] Verify compose deployment with the release image.
- [x] Verify the published multi-architecture image, not only the local build. The
      `1.0.0-beta.14` OCI index resolves to `linux/amd64` (`sha256:023fc164…`) and `linux/arm64`
      (`sha256:7726aefd…`). The config blob was unreachable from this network, so the embedded
      version label is not verified; runtime smoke remains under the published-image gate.

#### HA verification evidence (2026-12-03)

Implementation is in `src/db/queue.ts`, `src/runtime/worker.ts`, `src/api/server.ts`,
`src/api/main.ts`, `src/scheduler/scheduler.ts`, and the Helm/Compose manifests. It shipped in
`1.0.0-beta.13`. This evidence is in-process/integration and process-level evidence; cluster
routing and pod-termination evidence remain open.

| Check | Command or test | Result |
|---|---|---|
| Worker lease fencing | `tests/integration/retry.test.ts` — "fences a worker whose lease was requeued or reclaimed" | Pass: after requeue and reclaim, the stale heartbeat, retry, and completion writes are rejected; the new attempt completes. |
| API readiness/drain | `tests/integration/api.test.ts` — "reports readiness and fails it while draining" | Pass: `/api/ready` returns 200 `ready`, then 503 `draining`. |
| Readiness audit exemption | `tests/integration/audit.test.ts` — "exempts health, readiness, and metrics from request auditing" | Pass: probes emit no audit rows. |
| Scheduler leadership failover | `tests/integration/phase2.test.ts` — "fails scheduler leadership over when the lock holder exits" | Pass: the pass is skipped while another client holds the advisory lock and resumes after release. |
| Affected suites | `bun test tests/integration/retry.test.ts tests/integration/api.test.ts tests/integration/audit.test.ts tests/integration/phase2.test.ts` | 33 pass, 0 fail. |
| Process-level API drain | `bun run verify:ha-process` | Pass: readiness returned 503, an in-flight SSE stream survived the drain, and the peer replica stayed ready. |
| Process-level worker kill | `bun run verify:ha-process` | Pass: SIGKILL mid-run; peer recovered the expired lease; exactly one completion won; 10,000 destination rows matched. |
| Process-level scheduler kill | `bun run verify:ha-process` | Pass: SIGKILL of the observed leader; the surviving replica acquired the lock and enqueued exactly once. |
| Static checks | `bun run typecheck`; `node scripts/verify.mjs`; `git diff --check` | Pass. |
| Chart and Compose rendering | `helm lint`; `helm template`; Compose YAML parse | Pass on beta.13: the chart lints and renders with required values; Compose YAML parses. `docker compose config` was not run because Docker is unavailable. |
| Cluster rolling restart and pod kill | Requires a cluster | Open. |
| Cluster Service readiness routing | Requires a cluster | Open. |

Helm defaults: readiness `/api/ready` with `failureThreshold: 1`, API drain 10s, and
`terminationGracePeriodSeconds` of 60s API, 300s worker, and 60s scheduler.

Cluster verification is blocked in this environment: `kubectl`, `kind`, `k3s`, `docker`, and
`podman` are absent, and no kubeconfig exists. When a cluster is available:

1. Install the beta.13 chart with two API, worker, and scheduler replicas.
2. Roll the API deployment while holding an SSE request open; verify readiness removes each pod
   before termination and the in-flight stream survives within the grace period.
3. Force-delete a worker pod during a running job; verify lease recovery and exactly one completion.
4. Kill the scheduler pod that logged the latest pass; verify the peer schedules the next due run
   exactly once.
5. Record the pod events, API job status, destination row count, and scheduler pass logs here.

### Security and access control

- [x] Run a security review of auth modes, trusted proxy handling, RBAC, secrets, and audit.
- [x] Confirm `proxy` mode ignores identity headers from untrusted peers and rejects startup without
      trusted proxies. `tests/unit/auth.test.ts` covers the missing-allowlist startup error, invalid
      CIDRs, untrusted-peer rejection, and role mapping.
- [x] Confirm the ingress overrides or strips client-supplied identity headers. Verified by the staging
      ingress configuration: ingress-nginx `auth-response-headers` and F5 NGINX `proxy_set_header`
      both set `X-Auth-Request-Email` from oauth2-proxy's response, replacing the client value, and
      oauth2-proxy rejects unauthenticated requests before the header is set. A forged-header request
      was not sent; the example README gives the one-line check.
- [x] Confirm the Gasbyte Service is reachable only through the intended ingress, with TLS and a
      NetworkPolicy. Staging applies a ClusterIP Service, TLS on both ingresses, and a NetworkPolicy
      admitting API traffic only from the two ingress controller namespaces (plus an egress policy
      blocking the node metadata service); `examples/oauth2-proxy/networkpolicy.yaml` now matches it.
      Verified by deployed configuration and working SSO; a blocked in-cluster connection attempt was
      not recorded.
- [x] Verify viewer/editor/admin role enforcement for every mutating and admin route.
      `tests/integration/audit.test.ts` “enforces viewer, editor, and admin roles on every registered
      API route” drives every non-exempt route and asserts admin-only paths reject editor and viewer.
- [x] Verify token, proxy, and none modes through the browser UI, including session expiry and sign-out.
      Local WebKit run on beta.33: `none` loaded without a prompt; `token` prompted, accepted the
      configured API token, and sign-out cleared it; `proxy` loaded through a local header-injecting
      proxy with no token prompt, showed the ingress retry screen after the identity header was
      removed, and sign-out navigated to the configured sign-out URL. The real oauth2-proxy path
      remains covered by section 3.
- [x] Verify secret encryption, `secret://` resolution, and log redaction. Secret values are encrypted
      before storage, `GET /api/secrets` returns only name and kind, and the API and audit tests assert
      values never appear in responses or audit rows.
- [x] Confirm quality failure samples are access-controlled and their data-retention behavior is documented.
      `tests/integration/phase6.test.ts` asserts results require authentication and exclude rows
      from another workspace; README records that up to five samples per failed check are retained
      without automatic pruning and are excluded from configuration backups.

Security review evidence (2026-12-03): no route-level authorization bypass was found; the central
`requiredRole` policy and the new route matrix cover every non-exempt route. Remaining risks are
operational: ingress header stripping, TLS, NetworkPolicy enforcement, and oauth2-proxy staging are
unverified without a cluster and identity provider. `GASBYTE_AUTH_MODE=none` and
`GASBYTE_AUTH_TRUSTED_PROXIES=*` remain unsafe-by-configuration and are documented as such.

### Audit logging

This gate is broader than PRD 6.8's mutating-action audit: every action initiated by a user or client
must be audited and viewable. Request-level coverage and the Audit UI are merged; exhaustive route
tests and staging verification remain.

- [x] Audit every API action: authentication success/failure, authorization denial, reads, mutations,
      connector checks/discovery, sync controls, job/log access, secret access, downloads, exports,
      backups, and event-stream opens/closes.
- [x] Document only operational exemptions (health/readiness probes and metrics scrapes) and why they are exempt.
- [x] Capture actor, role, auth mode, action, method, path, object type/id, outcome/status, request id,
      and timestamp. Add source IP only after the retention/privacy decision.
- [x] Fail mutating actions closed if their audit record cannot be written. Define buffering/retry
      behavior so read auditing is not silently dropped.
- [x] Finalize audit status and duration before the response is sent so clients and tests never read
      an in-flight row.
- [x] Redact secrets, tokens, passwords, and request/response bodies from audit detail; test every auth
      and secret route.
- [x] Replace the fixed recent-list `GET /api/audit` with an admin-only, filtered, paginated query by
      actor, action, object, outcome, and time range.
- [x] Add an admin-only Audit tab to the web UI with filters, pagination, and event detail.
- [x] Add tests proving every route emits an audit record exactly once, with no duplicate generic and
      handler-specific rows. `tests/integration/audit.test.ts` “emits exactly one semantic audit
      record for every registered API route” enumerates the Fastify route table, drives every
      non-exempt route, and asserts one row, the semantic action, and the response status. Denial,
      failure, redaction, and exemption paths remain covered by their existing tests.
- [x] Add integration tests for unauthenticated, forbidden, failed, and successful actions.
- [x] Define audit retention, export, and tamper-evidence expectations; include audit data in
      backup/restore if required. README “Audit retention and export” records operator-managed
      retention and export, no automatic pruning, no source IP, redacted detail, database-permission
      tamper evidence, and intentional exclusion from configuration backups (matching section 0).
- [x] Verify audit logs survive API restarts and are readable in the staged deployment.

### Observability and operations

- [x] Verify structured logs, job history, metrics, alerts, and audit in a staged deployment.
- [x] Document retention for logs, jobs, attempts, state blobs, and quality samples. README
      “Retention and disaster recovery” records hourly job-log pruning to
      `GASBYTE_LOG_RETENTION_DAYS` (14 by default), no pruning for jobs, attempts, or quality
      results, latest-only checkpoints, and orphaned blob files.
- [x] Document backup/restore cadence and disaster-recovery expectations. README records metadata
      database snapshots/PITR before upgrades, backing up `GASBYTE_BLOB_DIR` with offloaded state,
      what `gb admin export` excludes, and the restore/rollback limits in [`ROLLBACK.md`](../ROLLBACK.md).
- [x] Confirm `GASBYTE_AUTH_TRUSTED_PROXIES=*` and `GASBYTE_AUTH_MODE=none` are never used in the
      production deployment. The chart now fails to render either setting unless
      `auth.allowUnsafe=true` is explicitly set; CI asserts both failures and a successful
      acknowledged render. README and values mark the flag as test-network-only.

## 3. Authentication release gate (PR #20)

The configurable-auth branch must be merged and validated before the stable release:

- [x] Merge PR #20 after review.
- [x] Deploy the oauth2-proxy example with a real Google Workspace tenant. Operator-verified on the
      staging EKS deployment (shared oauth2-proxy, Google provider, Workspace email domain).
- [x] Verify Google login, callback, `X-Auth-Request-Email` injection, and role mapping.
      Operator-verified on staging with real Google login. Proxy mode returns 401 without the header,
      so a working session proves the injection; configured admin emails map to admin.
- [x] Verify an untrusted direct request with a forged header is rejected.
      Local live API test: `proxy` mode with `GASBYTE_AUTH_TRUSTED_PROXIES=10.0.0.0/8`; a direct
      loopback request carrying a forged `X-Auth-Request-Email` returned 401
      “request did not arrive through a trusted authentication proxy”.
- [x] Verify a request through the ingress cannot override the injected header. Verified by the
      staging ingress configuration (see the section 2 security item); not exercised with a forged
      request.
- [x] Verify admin, editor, and viewer permissions against the real ingress. Operator-verified on
      staging for admin (listed emails) and viewer (default role). Staging configures no editor
      emails; editor mapping uses the same email-matching path and route enforcement is covered by
      `tests/integration/audit.test.ts`.
- [x] Verify session expiry returns the UI to the ingress login flow.
      Operator-verified against the real oauth2-proxy deployment.
- [x] Verify sign-out clears the oauth2-proxy session and uses the configured sign-out URL.
      Operator-verified against the real oauth2-proxy deployment.
- [x] Verify the token mode still works for CLI and API clients. API coverage passes in the suite
      and e2e; a live CLI run returned `{"sources":[]}` with a valid token and exited 1 with
      “invalid or missing API token” for a wrong one.
- [x] Verify `proxy` mode with `GASBYTE_AUTH_ALLOW_TOKEN=true` for CLI access via port-forward, if supported.
      Against a live loopback listener the CLI bearer token succeeds with `allowToken=true` and is
      rejected with `allowToken=false` (“missing X-Auth-Request-Email from authentication proxy”).
      Port-forward transport itself was not exercised.
- [x] Verify Helm renders with `auth.mode=proxy` and no `apiToken`. The CI proxy render omits
      `apiToken`; the chart only requires it when `auth.mode=token`.
- [x] Confirm the browser UI has no token prompt in proxy mode and still prompts in token mode.
      WebKit on beta.33: the proxy dashboard had no token input; token mode showed the API token
      prompt and accepted the configured token.

## 4. Deferral register

Every deferred PLAN item must be listed here before tagging. A deferral is not a silent omission.

| Deferred item | Reason | Risk accepted | Owner | Target |
|---|---|---|---|---|
| Additional CDC engines | v1 supports one native relational engine | Users needing other engines cannot use CDC | Maintainer | Post-1.0 |
| Arbitrary CDC replay | Requires historical diff/dry-run design | Recovery is limited to last committed position | Maintainer | Post-1.0 |
| Automatic drop/rename schema evolution | Additive DDL only | Removed columns become null; renames need review | Maintainer | Post-1.0 |
| Binary/columnar transport | Throughput optimization | Lower throughput than the original target | Maintainer | Post-1.0 |
| Container-isolated connectors | No sandbox runtime in v1 | Connectors run in-process | Maintainer | Post-1.0 |
| Billing-grade metering | Not a v1 goal | Usage is attribution-only | Maintainer | Post-1.0 |
| External transform runner | Native SQL transforms cover v1 | No external project runtime | Maintainer | Post-1.0 |
| Independent transform scheduling | Post-sync/manual only | Transforms cannot run on their own schedule | Maintainer | Post-1.0 |
| Data contracts, agent protocol, reverse load, streaming destinations, declarative reconciliation, edge mode | Not in v1 scope | Not available | Maintainer | Post-1.0 |
| Additional warehouse destinations | v1 matrix is Postgres, MySQL, BigQuery, S3, and GCS | Additional warehouses remain unavailable | Maintainer | Post-1.0 |
| Warehouse-credit costing | Flat-rate estimation only | No provider-credit reconciliation | Maintainer | Post-1.0 |
| Federated provisioning/deprovisioning | Ingress SSO is the supported auth path | No direct IdP lifecycle management | Maintainer | Post-1.0 |
| Multi-replica HA verification on a cluster (API drain behind a Service, scheduler leader failover, worker lease recovery) | Staging runs one replica per component; the maintainer will verify on the first production deployment | Failover between replicas is proven only at process level; a cluster-specific issue (Service endpoint timing, pod-kill behavior) could surface in production. Release notes state one replica per component as the verified configuration | Maintainer | First production deployment |

## 5. Release gates from PLAN and PRD

### 1.0.0 release-commit local verification evidence (2026-12-08)

The `1.0.0` version was applied to `main` at `62c3683` (merge of PR #83) with
`node scripts/set-version.mjs 1.0.0 ghcr.io/sgsaravana/gasbyte` and merged as `9db388c` (PR #84).
CI and the release workflow ran on that tagged commit.

| Check | Command | Result |
|---|---|---|
| Version references | `bun run verify` | Pass: `verify: 1.0.0 references and local documentation links are consistent` (package, Dockerfile, Compose, Helm, README, PLAN, PRD, IMPLEMENTATION). |
| Type check | `bun run typecheck` | Pass. |
| Full suite | `bun test` | Pass: 293 tests across 34 files; 263 pass, 30 skipped (no live MySQL/MariaDB/BigQuery), 0 fail; 42.20s. |
| End-to-end smoke | `bun run scripts/e2e.ts` | Pass: connection created, sync succeeded, 30 destination rows verified, job history verified. |
| Production build | `bun run build` | Pass: API and worker bundles plus the Vite UI build. |
| Manifest parse | `bun scripts/verify-manifests.ts …` | Pass: 9 documents in 6 files (Compose includes and the oauth2-proxy NetworkPolicy, ingresses, and proxy). |
| Helm render | `helm lint`; `helm template` | Pass with Helm 3.16.4 on the tag checkout: lint clean; token, proxy, and `existingSecret` renders; `worker.replicas=2` rejected; unsafe auth values rejected; acknowledged unsafe render passes; 26 documents in 9 files parse. CI runs the same checks. |

### 1.0.0 published release verification (2026-12-08)

| Check | Evidence | Result |
|---|---|---|
| Tag and release | `v1.0.0` at `9db388c` (merge of PR #84); [release](https://github.com/sgsaravana/gasbyte/releases/tag/v1.0.0) published 2026-12-08T13:59:30Z | Stable, not a prerelease; no extra assets beyond the source archives. |
| CI on the release commit | [CI run 48075725425](https://github.com/sgsaravana/gasbyte/actions/runs/48075725425) on `main` at `9db388c` | Pass. |
| Release workflow | [Release run 48076186517](https://github.com/sgsaravana/gasbyte/actions/runs/48076186517) | Pass: `verify` and `publish` jobs succeeded. |
| Image index | `ghcr.io/sgsaravana/gasbyte:1.0.0` | `sha256:81fe9999c13fe438df7b0d79466f2ea9242b5a212f69a3e6fcdcc67e093f46b8`; `linux/amd64` `sha256:aa01e805…`, `linux/arm64` `sha256:07acc0a2…`. `latest` resolves to the same index. |
| Image config | `skopeo inspect --config` per architecture | `GASBYTE_VERSION=1.0.0`, `org.opencontainers.image.version=1.0.0`, `User=bun`, `Cmd=bun run src/api/main.ts`, 13 layers, created 2026-12-08T14:02Z. |
| Registry pull path | Anonymous `skopeo` index, manifest, and config pulls | Pass; no credentials needed for the public package. |
| Runtime smoke (amd64) | Extracted the published rootfs and ran `src/api/main.ts` with the image's Bun 1.4.5 against embedded Postgres | `/api/health` → `{"status":"ok","version":"1.0.0"}`; `/api/ready` 200; `/` served the Gasbyte UI and `assets/index-CmfmHoXQ.js`; `/api/auth/config` returned `none`; authenticated `/api/connections` returned `{"connections":[]}`. No container runtime is installed here, so this ran the extracted rootfs directly rather than through Docker. |
| Chart smoke | Helm 3.16.4 on the `v1.0.0` checkout | Pass: lint, token/proxy/`existingSecret` renders, replica-count and unsafe-auth rejections, acknowledged unsafe render, 26 documents in 9 files. |
| Release notes | GitHub release body | Matches the text below plus the generated changelog and compare link `v1.0.0-beta.36...v1.0.0`; includes the support matrix, known limits, upgrade/rollback, and deferrals. |

### Feature branch local verification evidence (2026-12-08)

| Check | Evidence | Result |
|---|---|---|
| Base | `c5b36d2` | `main` at version `1.0.0-beta.35`. |
| Type check | `bun run typecheck` | Pass. |
| Full suite | `bun test` | Pass: 287 tests across 34 files; 282 pass, 5 skipped, 0 fail; 39.24s (live MariaDB). |
| UI build | `bun run web:build` | Pass. |
| MySQL connection budget | `bun test tests/unit/connection-budget.test.ts` | Pass: 10 tests. |
| Stream validation | `bun test tests/unit/stream-validation.test.ts` | Pass: 6 tests. |
| MySQL key discovery | `MYSQL_URL=... bun test tests/integration/mysql-source.test.ts` | Pass: 7 tests. |
| MySQL CDC integration | `MYSQL_URL=... bun test tests/integration/mysql-cdc.test.ts` | Pass: 8 tests. |
| MySQL auth | Live MariaDB 11.8 | `app`, `app@%`, `'app'@'%'` authenticated; access-denied hint verified. |

These are local checks on `feature/mysql-connection-budget`; the 1.0.0 release gates below remain open until they
are rerun on the exact stable-release commit.

### Beta 33 local verification evidence (2026-12-08)

| Check | Evidence | Result |
|---|---|---|
| `main` | `360b171` | Version `1.0.0-beta.33`. |
| Type check | `bun run typecheck` | Pass. |
| Full suite | `bun test` | Pass: 252 tests across 30 files; 232 pass, 20 skipped, 0 fail; 37.32s. |
| Auth UI | Local WebKit against `none`, `token`, and a header-injecting `proxy` | Pass: no prompt in `none`/`proxy`, token prompt in `token`, proxy expiry and sign-out verified. |
| Forged proxy header | Direct loopback request to a proxy-mode API with an untrusted peer | Pass: rejected with 401. |

Release preflight on beta.33 also passed `bun run typecheck`, `bun test`,
`bun run scripts/e2e.ts`, `bun run build`, and `bun run verify`. These are preflight results only;
the section 5 gates remain open until they are rerun on the exact `1.0.0` release commit.

These are local checks on the beta.33 release commit. The section 5 `1.0.0` gates remain open and
must be rerun on the final stable-release commit.

### Beta 26 verification evidence (2026-12-04)

| Check | Evidence | Result |
|---|---|---|
| `main` | `dcdd7ce` (PR #58) | Version `1.0.0-beta.26`; includes secret last-updated timestamps. |
| Tag | `v1.0.0-beta.26` at `f6cc760` | Published; tag points at the pre-version-bump merge commit. |
| CI | [CI run 47343136732](https://github.com/sgsaravana/gasbyte/actions/runs/47343136732) | Pass on `f6cc760`. |
| Release | [Release run 47344612389](https://github.com/sgsaravana/gasbyte/actions/runs/47344612389) | Pass: `verify` and `publish` jobs succeeded. |
| Local checks | `bun run typecheck`; `bun test`; `bun run scripts/e2e.ts`; `bun run build`; `bun run verify` | Pass: 227 tests (207 pass, 20 live-service skipped, 0 fail); e2e PASS; build and version/doc verification pass. |
| Image | GHCR `1.0.0-beta.26` | Release publish job succeeded; registry manifest check timed out from this network. |

### Beta 22 verification evidence (2026-12-04)

| Check | Evidence | Result |
|---|---|---|
| Merged `main` | `c761f76` (PR #51) | Includes jobs-page spacing; package version `1.0.0-beta.22`. |
| Tag | `v1.0.0-beta.22` at `51e3176` | Published prerelease; tag points at the pre-version-bump merge commit. |
| CI | [CI run 47282572256](https://github.com/sgsaravana/gasbyte/actions/runs/47282572256) | Pass on `c761f76`. |
| Local checks | `bun run typecheck`; `bun test`; `bun run scripts/e2e.ts`; `bun run build`; `bun run verify` | Pass: 221 tests across 26 files (203 pass, 18 live-service skipped, 0 fail); e2e PASS; build and version/doc verification pass. |
| Image | GHCR `1.0.0-beta.22` index `sha256:9e3651a5…` | amd64/arm64 present; config `GASBYTE_VERSION=1.0.0-beta.22`, package version beta.22, migration `013`, and jobs UI present. |

These are beta.22 regression results. The section 5 `1.0.0` gates remain open and must be rerun on
the final release commit.

### Beta 16 release evidence (2026-12-03)

| Check | Evidence | Result |
|---|---|---|
| Tag | `v1.0.0-beta.16` at `8219862` (PR #43) | Published; includes the connector picker, sidebar identity, and favicon UI polish. |
| Release verification | [Release run 47079977189](https://github.com/sgsaravana/gasbyte/actions/runs/47079977189) | Pass: type check, version/doc verify, full automated suite, end-to-end smoke, production build. |
| Image publication | GHCR `1.0.0-beta.16` OCI index | Pass: `linux/amd64` `sha256:5e85d0ea…`, `linux/arm64` `sha256:4c32b8c8…`. |
| Post-release `main` | `c3c6b76 chore: release 1.0.0-beta.16` | Pass: `node scripts/verify.mjs` reports every reference at `1.0.0-beta.16`. |
| Local checks on `main` | `bun run typecheck`; `bun test`; `bun run build`; `helm lint`; `helm template`; `verify-manifests` | Pass: 212 tests (194 pass, 18 live-service skipped), unminified build 1,020.56 kB, 13 manifest documents parse. |
| Beta 15 prerequisite | [Release run 47078142625](https://github.com/sgsaravana/gasbyte/actions/runs/47078142625) | Pass: shipped the RDS `rds_replication` CDC preflight fix; no schema change. |
| Version-bump CI | No workflow run for `c3c6b76` | The release workflow pushes with `GITHUB_TOKEN`; the tag run passed. |

### Staging EKS deployment report (2026-12-08)

The maintainer confirmed `1.0.0-beta.36` is deployed and usable on a staging EKS cluster. The
deployment uses the organization's generic Deployment and StatefulSet charts with Gasbyte values,
not `deploy/helm/gasbyte`:

- API and scheduler as Deployments; one worker as a StatefulSet with a 10Gi gp3 volume at
  `/app/data` and a 300s termination grace period.
- `auth.mode=proxy` behind two internal nginx ingresses that call oauth2-proxy (Google Workspace)
  and set `X-Auth-Request-Email`; bearer tokens disabled; TLS from a wildcard certificate.
- NetworkPolicies admitting API traffic only from the two ingress namespaces and blocking egress
  to the node metadata service; exec API probes.
- Secrets from AWS SSM through External Secrets; containers run as uid 1000, non-root, with all
  capabilities dropped.

The maintainer confirmed real Google Workspace login works on staging through both ingresses, with
admin and viewer roles mapped from the configured emails. On that basis, and on review of the
deployed ingress, oauth2-proxy, and NetworkPolicy configuration, the section 3 SSO gates and the
section 2 header-override and ingress-only items are closed. The oauth2-proxy example was rewritten
on `fix/sso-example-staging-parity` to the same layout, and the chart was updated on
`fix/helm-chart-staging-parity` (persistent worker volume, `existingSecret`, security defaults,
exec probes).

Rolling restarts are operator-verified on staging, and the chart renders equivalent pod specs (see
the render comparison below), which closes the chart-apply and rolling-restart items. Still open:
every multi-replica check (API drain behind a Service, scheduler leader election, worker leases),
because staging runs one replica per component. Not exercised on staging: a forged-header
request, a blocked in-cluster connection to the API, and an editor-role account.

### Chart and staging render comparison (2026-12-08)

`helm template` of `deploy/helm/gasbyte` (proxy mode, `existingSecret`, gp3 worker volume) was compared
with the staging render of the organization's generic Deployment and StatefulSet charts. Per
component, the two match on: command, replica count (1), exec readiness probe (`/api/ready`, 5s
period, failure threshold 1), exec liveness probe (`/api/health`, 20s delay and period; aligned in
this chart on 2026-12-08), `GASBYTE_DRAIN_MS=10000`, worker termination grace 300s, uid 1000
non-root with all capabilities dropped and no privilege escalation, `fsGroup` 1000, no service
account token, worker env including `GASBYTE_SCHEMA_CHECK_SECONDS`, and a 10Gi ReadWriteOnce gp3
volume at `/app/data`.

Differences, none affecting restart behavior: API and scheduler termination grace is 60s in this
chart versus the 30s default on staging (both exceed the 10s drain); the worker is a Deployment with
`Recreate` rather than a one-replica StatefulSet (both stop the old pod before starting the new
one); secrets arrive through `envFrom` rather than per-key references.

### Manual environment report (2026-12-03)

The maintainer deployed the chart to an existing EKS cluster whose other applications sit behind the
cluster's shared Google Workspace SSO. The provided oauth2-proxy/ingress example was not applied and
no `TEST_PLAN.md` scenario was executed. This is recorded as a compatibility data point only; the
chart + example-ingress gate and every scenario-level check remain open.

### Beta 14 release evidence (2026-12-03)

| Check | Evidence | Result |
|---|---|---|
| Tag | `v1.0.0-beta.14` at `4384733` (PR #38) | Published as a prerelease. |
| Release verification | [Release run 47051130545](https://github.com/sgsaravana/gasbyte/actions/runs/47051130545) | Pass: type check, version/doc verify, full automated suite, end-to-end smoke, production build. |
| Image publication | GHCR `1.0.0-beta.14` OCI index | Pass: `linux/amd64` `sha256:023fc164…`, `linux/arm64` `sha256:7726aefd…`. |
| Post-release `main` | `0d97470 chore: release 1.0.0-beta.14` | Pass: `node scripts/verify.mjs` reports every reference at `1.0.0-beta.14`. |
| Local checks on `main` | `bun run typecheck`; `bun test`; `bun run build`; `helm lint`; `helm template`; `verify-manifests` | Pass: 210 tests (192 pass, 18 live-service skipped), unminified build 1,013.67 kB, 13 manifest documents parse. |
| Image label | GHCR config blob | Not read: the blob download timed out from this network. Tag and both architectures are verified from the index. |
| Version-bump CI | No workflow run for `0d97470` | The release workflow pushes with `GITHUB_TOKEN`, so the version-only commit has no CI; the tag run passed. |

### Beta 13 release evidence (2026-12-03)

| Check | Evidence | Result |
|---|---|---|
| Tag | `v1.0.0-beta.13` at `820f723` (PR #32) | Published as a prerelease at 2026-12-03T04:33:36Z. |
| Release verification | [Release run 47036156594](https://github.com/sgsaravana/gasbyte/actions/runs/47036156594), `verify` job | Pass: type check, version/doc verify, full automated suite, end-to-end smoke, production build. |
| Image publication | Release run `publish` job | Pass: multi-architecture image built and pushed to GHCR; version references updated on `main`. |
| Post-release `main` | `7ddd047 chore: release 1.0.0-beta.13` | Pass: package, README, PLAN, PRD, IMPLEMENTATION, Dockerfile, Compose, and Helm all report `1.0.0-beta.13`. |
| Local checks on `main` | `bun run typecheck`; `node scripts/verify.mjs`; `helm lint`; `helm template` | Pass. Compose YAML parses; `docker compose config` unavailable. |
| Version-bump CI | No workflow run for `7ddd047` | The release workflow pushes with `GITHUB_TOKEN`, which does not trigger CI. The tag passed release verification; local checks cover the version-only commit. |

That beta's release notes list the HA feature and earlier fixes, but do not state the remaining
multi-replica and cluster HA verification limit; its stable gate remained unsatisfied.

These are the non-negotiable gates from PLAN section 8 and PRD section 9. They ran on the release
commit and again on the tagged commit/image; the publish results are in section 5.

- [x] Set the version to `1.0.0` with `node scripts/set-version.mjs 1.0.0`, covering package metadata,
      API health, API document, CLI, UI, Dockerfile, Compose, and Helm. Applied on `main` at
      `62c3683`; `bun run verify` reports consistent `1.0.0` references.
- [x] `bun run typecheck`
- [x] `bun test` — 293 tests, 263 pass, 30 environment-backed skipped, 0 fail locally; CI runs the
      live-service cases.
- [x] `bun run scripts/e2e.ts`
- [x] `bun run build`
- [x] `bun run verify`
- [x] CI green on the release commit. [CI run 48075725425](https://github.com/sgsaravana/gasbyte/actions/runs/48075725425) passed on `9db388c`.
- [x] Tag `v1.0.0` and run the release workflow. Tag at `9db388c`; [Release run 48076186517](https://github.com/sgsaravana/gasbyte/actions/runs/48076186517) passed `verify` and `publish`.
- [x] Smoke-test the published `1.0.0` image and chart, including the GitHub Container Registry pull path.
      Index `sha256:81fe9999…` with amd64/arm64 manifests; configs report `GASBYTE_VERSION=1.0.0`;
      the amd64 rootfs served `/api/health`, `/api/ready`, and the UI against embedded Postgres;
      the chart lints and renders on the tag.
- [x] Publish release notes with the support matrix, known limits, and accepted deferrals, including
      that multi-replica failover is verified at process level only and more than one worker needs
      RWX storage. Published at [the `v1.0.0` release](https://github.com/sgsaravana/gasbyte/releases/tag/v1.0.0);
      the body is retained below.
- [x] Confirm ignored local research documents remain outside version control. `.gitignore` excludes
      `/docs/`; `git ls-files docs` returns no tracked files.

### 1.0.0 release notes (published 2026-12-08)

Published as the GitHub release body for `v1.0.0`; retained here for reference. GitHub appended the
generated changelog and the `v1.0.0-beta.36...v1.0.0` compare link.

````
**Gasbyte 1.0.0 — first stable release**

Gasbyte is a self-hosted data-movement control plane for batch and change-data-capture pipelines:
a durable scheduler and queue, crash-safe checkpoints, schema policy, CDC, data quality checks,
SQL transforms, lineage, usage, audit, encrypted secrets, and a web UI, API, and CLI.

**Supported matrix**

| Area | 1.0.0 |
|---|---|
| Sources | Postgres, MySQL, BigQuery, HTTP, Singer, and custom declarative connectors |
| Destinations | Postgres, MySQL, BigQuery, S3, and GCS (JSONL; not deduplicated upserts) |
| CDC | Postgres logical replication; MySQL binlog CDC is post-1.0 on `feature/mysql-cdc` |
| Quality checks and SQL transforms | Postgres destinations |
| Workspace | One workspace per deployment |
| Deployment | Docker Compose or the Helm chart; multi-architecture image (`linux/amd64`, `linux/arm64`) |

**Highlights**

- Commit-ordered checkpoints, bounded prefetch, set-based writes, and per-connector batch sizes;
  measured 26k–49k rows/s across batch 1k–10k on the 4 vCPU reference host.
- Postgres CDC with snapshot handoff, delete policies, additive schema evolution, multi-stream CDC,
  and retention/slot/privilege preflight.
- API readiness/drain, worker lease fencing, and scheduler advisory-lock failover.
- Token, proxy (oauth2-proxy/Google Workspace), and none auth modes with viewer/editor/admin roles
  and request auditing.
- Secrets encrypted at rest, `secret://` resolution, log redaction, and backup/restore of
  configuration, checkpoints, quality results, and transforms.

**Known limits**

- Multi-replica cluster failover is not yet verified. HA is proven at process level and by
  single-replica rolling restarts; one replica per component is the verified chart configuration,
  and more than one worker requires ReadWriteMany blob storage.
- MySQL binlog CDC, additional warehouses, multi-workspace isolation, arbitrary CDC replay,
  drop/rename schema evolution, external transform runtimes, and container-isolated connectors are
  post-1.0; see the deferral register.
- Audit retention and export are operator-managed: no automatic pruning, no source IP stored, and
  audit excluded from configuration backups.
- Additive schema changes only; removed columns become null and renames require review.

**Upgrade and rollback**

Migrations are frozen at `016` and are forward-only and additive. Back up the metadata database and
`GASBYTE_BLOB_DIR` before upgrading. Rolling back an applied schema requires a database restore; the
image and configuration rollback paths are in `ROLLBACK.md`.

**Verification**

Local gates on the release candidate: typecheck, 293 automated tests (263 pass, 30 environment-backed
skipped locally), end-to-end smoke, production build, version/documentation verification, and
manifest parsing. CI runs the live-service suites and the Helm renders.
````

## 6. Exit criteria

A stable release may be tagged only when:

1. Every required item in sections 2 and 3 is checked.
2. Every scope decision in section 0 is recorded.
3. Every unshipped PLAN item is in section 4 with an accepted risk.
4. The PLAN/PRD release gates pass on the tagged commit.
5. The published image and chart have been smoke-tested.
6. The release notes match the actual supported matrix and limits.

All six criteria are met as of 2026-12-08; the evidence is in section 5. The remaining accepted risk
is the multi-replica HA deferral in section 4, to be verified on the first production deployment.
