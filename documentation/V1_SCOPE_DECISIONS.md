# Gasbyte v1 scope decisions

**Status:** accepted 2026-12-03; amended 2026-12-07 for S3/GCS destinations; amended 2026-12-08 for
the HA verification scope; amended 2026-12-18 for BigQuery post-load support
**Owner:** Maintainer  
**Checklist:** [`STABLE_RELEASE_CHECKLIST.md`](archive/STABLE_RELEASE_CHECKLIST.md)

## Decisions

| Area | Decision |
|---|---|
| Support matrix | Sources: Postgres, MySQL, BigQuery, HTTP, Typeform, Singer, and custom declarative connectors. Destinations: Postgres, MySQL, BigQuery, S3, and GCS. CDC: Postgres only. Quality checks and SQL transforms: Postgres and BigQuery destinations. |
| Workspace model | Single workspace per deployment. Multi-tenant isolation is post-1.0; run separate deployments for separate workspaces. |
| High availability | v1 ships the HA mechanisms (API readiness/drain, worker lease fencing, scheduler advisory-lock failover), verified at process level with real Postgres processes and by single-replica rolling restarts on a cluster. Multi-replica failover on a cluster is not yet verified: it is an accepted deferral, to be confirmed by the maintainer on the first production deployment. Until then the verified chart configuration is one replica per component; higher counts are supported by design but unverified on a cluster. |
| Throughput | Re-baseline the v1 target to the measured ~26k rows/s for 100k rows in the reference environment. Publish batch-size and memory guidance; remove the stale 100k claim. |
| Destinations | Ship Postgres, MySQL, BigQuery, S3, and GCS destinations. Additional warehouses are post-1.0. S3/GCS writers are JSONL with append/overwrite modes, not deduplicated upserts. |
| Audit retention | Operator-managed database retention and export. No automatic pruning, no source IP stored, audit excluded from configuration backups, append-only through application and database permissions. |
| Deferral owner | Maintainer, with accepted risks recorded in the checklist deferral register. |

## HA acceptance criteria

Before `1.0.0`, each criterion must pass at process level (`bun run verify:ha-process`), and the
control-plane restart and deployment criteria must also pass on a cluster. The multi-replica cluster
runs of the API, scheduler, and worker criteria are deferred to the first production deployment
(amended 2026-12-08); record the results in the checklist when done.

- **API:** rolling restart with multiple replicas; in-flight requests finish, new traffic moves to a healthy replica, readiness fails before shutdown, and no request is silently dropped.
- **Scheduler:** kill the leader during a scheduling pass; another replica acquires leadership, continues scheduling, and does not double-enqueue due work.
- **Worker:** kill a worker mid-run; its lease expires, another worker requeues the job, one completion wins, and no silent data loss occurs. Deduplicated write modes bound duplicate application.
- **Control-plane restart:** restart any API, scheduler, or worker process mid-run without corrupting state or leaving a permanently claimed job.
- **Deployment:** document the supported replica counts, termination grace period, readiness/liveness behavior, and the remaining HA limits.
- **Evidence:** record the kill/failover commands and observed results in the release checklist before tagging.

## Deferred scope

All deferred PLAN items remain in the checklist deferral register with the Maintainer as owner and
a post-1.0 target. Multi-workspace isolation, additional CDC engines, object storage, additional
warehouses, billing-grade metering, and federated provisioning remain out of v1.
