create table if not exists schema_migrations (
  version integer primary key,
  applied_at timestamptz not null default now()
);

create table if not exists workspaces (
  id uuid primary key,
  name text not null unique,
  created_at timestamptz not null default now()
);

create table if not exists connector_defs (
  name text primary key,
  actor_type text not null check (actor_type in ('source', 'destination')),
  version text not null,
  protocol_version text not null,
  spec jsonb not null,
  capabilities jsonb not null,
  updated_at timestamptz not null default now()
);

create table if not exists secrets (
  workspace_id uuid not null references workspaces(id) on delete cascade,
  name text not null,
  encrypted jsonb not null,
  created_at timestamptz not null default now(),
  primary key (workspace_id, name)
);

create table if not exists sources (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  connector text not null,
  name text not null,
  config jsonb not null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (workspace_id, name)
);

create table if not exists destinations (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  connector text not null,
  name text not null,
  config jsonb not null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (workspace_id, name)
);

create table if not exists connections (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  source_id uuid not null references sources(id) on delete cascade,
  destination_id uuid not null references destinations(id) on delete cascade,
  name text not null,
  status text not null default 'active' check (status in ('active', 'paused')),
  discovered_catalog jsonb,
  schema_hash text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (workspace_id, name)
);

create table if not exists stream_configs (
  connection_id uuid not null references connections(id) on delete cascade,
  namespace text not null,
  stream text not null,
  selected boolean not null default true,
  read_mode text not null check (read_mode in ('full_refresh', 'incremental')),
  write_mode text not null check (write_mode in ('append', 'overwrite', 'append_deduped', 'overwrite_deduped')),
  cursor_field text,
  primary_keys text[] not null default '{}',
  selected_fields text[],
  schema jsonb not null,
  is_resumable boolean not null default true,
  updated_at timestamptz not null default now(),
  primary key (connection_id, namespace, stream)
);

create table if not exists jobs (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  connection_id uuid not null references connections(id) on delete cascade,
  trigger text not null default 'manual' check (trigger in ('manual', 'schedule', 'retry')),
  status text not null default 'pending'
    check (status in ('pending', 'claimed', 'running', 'succeeded', 'failed', 'cancelled')),
  visible_at timestamptz not null default now(),
  lease_expires_at timestamptz,
  attempts integer not null default 0,
  max_attempts integer not null default 10,
  cancel_requested boolean not null default false,
  error_class text,
  error_message text,
  created_at timestamptz not null default now(),
  started_at timestamptz,
  finished_at timestamptz
);

create unique index if not exists jobs_one_active_per_connection
  on jobs (connection_id) where status in ('claimed', 'running');
create index if not exists jobs_ready on jobs (visible_at, id) where status = 'pending';

create table if not exists attempts (
  id uuid primary key,
  job_id uuid not null references jobs(id) on delete cascade,
  n integer not null,
  status text not null default 'running'
    check (status in ('running', 'succeeded', 'failed', 'cancelled')),
  started_at timestamptz not null default now(),
  finished_at timestamptz,
  records bigint not null default 0,
  bytes bigint not null default 0,
  error_class text,
  error_message text,
  unique (job_id, n)
);

create table if not exists states (
  connection_id uuid not null references connections(id) on delete cascade,
  namespace text not null,
  stream text not null,
  version integer not null,
  data jsonb not null,
  updated_at timestamptz not null default now(),
  primary key (connection_id, namespace, stream)
);

create table if not exists job_logs (
  id bigserial primary key,
  job_id uuid not null references jobs(id) on delete cascade,
  attempt integer not null,
  ts timestamptz not null default now(),
  level text not null,
  message text not null
);
create index if not exists job_logs_job on job_logs (job_id, id);

create table if not exists audit_log (
  id bigserial primary key,
  workspace_id uuid,
  actor text not null default 'api',
  action text not null,
  object_type text,
  object_id text,
  detail jsonb,
  ts timestamptz not null default now()
);
