# Gasbyte v1 scope decisions

**Status:** accepted 2026-12-03; amended 2026-12-07 for S3/GCS destinations
**Owner:** Maintainer  
**Checklist:** [`STABLE_RELEASE_CHECKLIST.md`](STABLE_RELEASE_CHECKLIST.md)

## Decisions

| Area | Decision |
|---|---|
| Support matrix | Sources: Postgres, MySQL, BigQuery, HTTP, Singer, and custom declarative connectors. Destinations: Postgres, MySQL, BigQuery, S3, and GCS. CDC: Postgres only. Quality checks and SQL transforms: Postgres destination only. |
| Workspace model | Single workspace per deployment. Multi-tenant isolation is post-1.0; run separate deployments for separate workspaces. |
| High availability | v1 claims HA. API, scheduler, and worker drain/failover must be implemented and verified before `1.0.0`. |
| Throughput | Re-baseline the v1 target to the measured ~26k rows/s for 100k rows in the reference environment. Publish batch-size and memory guidance; remove the stale 100k claim. |
| Destinations | Ship Postgres, MySQL, BigQuery, S3, and GCS destinations. Additional warehouses are post-1.0. S3/GCS writers are JSONL with append/overwrite modes, not deduplicated upserts. |
| Audit retention | Operator-managed database retention and export. No automatic pruning, no source IP stored, audit excluded from configuration backups, append-only through application and database permissions. |
| Deferral owner | Maintainer, with accepted risks recorded in the checklist deferral register. |

## HA acceptance criteria

`1.0.0` is blocked until all of these pass:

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
