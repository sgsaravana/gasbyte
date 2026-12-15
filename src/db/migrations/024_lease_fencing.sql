-- Fencing token for worker leases. Every claim issues a fresh token; state,
-- progress, heartbeat, and completion writes must present the current token.

alter table jobs add column if not exists lease_id uuid;

create index if not exists jobs_running_lease
  on jobs (lease_expires_at)
  where status in ('claimed', 'running');
