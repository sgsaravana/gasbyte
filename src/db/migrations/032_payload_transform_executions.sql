create table if not exists payload_transform_executions (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  connection_id uuid not null references connections(id) on delete cascade,
  job_id uuid,
  transform_id uuid references payload_transforms(id) on delete set null,
  transform_name text not null,
  namespace text not null,
  stream text not null,
  mode text not null check (mode in ('row', 'row_parallel', 'batch')),
  status text not null check (status in ('succeeded', 'failed', 'cancelled')),
  job_attempt integer not null default 0,
  input_rows integer not null default 0,
  matched_rows integer not null default 0,
  transformed_rows integer not null default 0,
  skipped_rows integer not null default 0,
  requests integer not null default 0,
  attempts integer not null default 0,
  retries integer not null default 0,
  rate_limit_hits integer not null default 0,
  status_code integer,
  duration_ms integer not null default 0,
  error_message text,
  diagnostics jsonb,
  created_at timestamptz not null default now()
);

create index if not exists payload_transform_executions_transform
  on payload_transform_executions (workspace_id, transform_id, created_at desc);

create index if not exists payload_transform_executions_connection
  on payload_transform_executions (connection_id, created_at desc);

create index if not exists payload_transform_executions_cleanup
  on payload_transform_executions (created_at);
