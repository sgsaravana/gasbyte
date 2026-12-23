create table if not exists payload_transforms (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  name text not null,
  description text,
  url text not null,
  headers jsonb not null default '{}'::jsonb,
  attributes jsonb not null default '[]'::jsonb,
  timeout_ms integer not null default 10000,
  max_attempts integer not null default 3,
  max_concurrency integer not null default 4,
  rate_limit_per_minute integer,
  idempotency_header text not null default 'Idempotency-Key',
  allow_private_network boolean not null default false,
  enabled boolean not null default true,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (workspace_id, name)
);

create table if not exists stream_transformations (
  connection_id uuid not null,
  namespace text not null,
  stream text not null,
  transform_id uuid not null references payload_transforms(id) on delete restrict,
  mode text not null check (mode in ('row', 'row_parallel', 'batch')),
  mapping jsonb not null default '{}'::jsonb,
  batch_size integer not null default 100,
  max_bytes integer not null default 1048576,
  concurrency integer not null default 4,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  primary key (connection_id, namespace, stream),
  constraint stream_transformations_stream_fk foreign key (connection_id, namespace, stream)
    references stream_configs (connection_id, namespace, stream) on delete cascade
);

create index if not exists stream_transformations_transform_idx
  on stream_transformations (transform_id);
