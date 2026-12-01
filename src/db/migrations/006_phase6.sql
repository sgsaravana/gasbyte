create table if not exists quality_checks (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  connection_id uuid not null references connections(id) on delete cascade,
  namespace text not null,
  stream text not null,
  name text not null,
  kind text not null check (kind in ('row_count', 'freshness', 'null_fraction', 'duplicate_count')),
  column_name text,
  config jsonb not null default '{}'::jsonb,
  enabled boolean not null default true,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (connection_id, name)
);

create index if not exists quality_checks_connection on quality_checks (connection_id, stream, name);

create table if not exists quality_results (
  id bigserial primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  check_id uuid not null references quality_checks(id) on delete cascade,
  job_id uuid references jobs(id) on delete set null,
  status text not null check (status in ('passed', 'failed', 'error')),
  observed double precision,
  message text,
  sample jsonb,
  last_good_at timestamptz,
  checked_at timestamptz not null default now()
);

create index if not exists quality_results_check on quality_results (check_id, checked_at desc);
create index if not exists quality_results_workspace on quality_results (workspace_id, checked_at desc);

create table if not exists transform_models (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  connection_id uuid not null references connections(id) on delete cascade,
  name text not null,
  sql text not null,
  depends_on text[] not null default '{}',
  enabled boolean not null default true,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (connection_id, name)
);

create index if not exists transform_models_connection on transform_models (connection_id, name);

create table if not exists transform_runs (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  connection_id uuid not null references connections(id) on delete cascade,
  job_id uuid references jobs(id) on delete set null,
  status text not null check (status in ('succeeded', 'partial', 'failed')),
  results jsonb not null default '[]'::jsonb,
  error_message text,
  started_at timestamptz not null default now(),
  finished_at timestamptz,
  duration_ms integer not null default 0
);

create index if not exists transform_runs_connection on transform_runs (connection_id, started_at desc);
