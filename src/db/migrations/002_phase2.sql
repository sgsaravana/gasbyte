alter table connections add column if not exists schedule jsonb not null default '{"type":"manual"}'::jsonb;
alter table connections add column if not exists schema_policy text not null default 'manual'
  check (schema_policy in ('propagate_fields', 'propagate_all', 'manual', 'pause'));
alter table connections add column if not exists auto_backfill boolean not null default false;
alter table connections add column if not exists next_run_at timestamptz;
alter table connections add column if not exists last_schema_check_at timestamptz;
alter table connections add column if not exists pending_catalog jsonb;
alter table connections add column if not exists pending_diff jsonb;

create index if not exists connections_due
  on connections (next_run_at)
  where status = 'active' and next_run_at is not null;

alter table jobs add column if not exists timeout_seconds integer not null default 86400;

create table if not exists api_tokens (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  name text not null,
  token_hash text not null unique,
  role text not null check (role in ('admin', 'editor', 'viewer')),
  created_at timestamptz not null default now(),
  last_used_at timestamptz,
  unique (workspace_id, name)
);

create table if not exists alert_channels (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  name text not null,
  url text not null,
  events text[] not null default '{job_failed,schema_change}',
  enabled boolean not null default true,
  created_at timestamptz not null default now(),
  unique (workspace_id, name)
);
