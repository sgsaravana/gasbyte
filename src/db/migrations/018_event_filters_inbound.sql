alter table connection_triggers
  add column if not exists filters jsonb not null default '{}'::jsonb;

create table if not exists inbound_triggers (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  connection_id uuid not null references connections(id) on delete cascade,
  name text not null,
  token_hash text not null unique,
  enabled boolean not null default true,
  rate_limit_per_minute integer not null default 60
    check (rate_limit_per_minute > 0),
  last_used_at timestamptz,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (workspace_id, name)
);

create index if not exists inbound_triggers_connection
  on inbound_triggers (workspace_id, connection_id);

create table if not exists inbound_requests (
  id uuid primary key,
  inbound_id uuid not null references inbound_triggers(id) on delete cascade,
  idempotency_key text not null,
  job_id uuid references jobs(id) on delete set null,
  created_at timestamptz not null default now(),
  unique (inbound_id, idempotency_key)
);

create index if not exists inbound_requests_rate
  on inbound_requests (inbound_id, created_at desc);
