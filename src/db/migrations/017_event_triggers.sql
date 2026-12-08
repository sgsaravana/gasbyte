alter table jobs add column if not exists start_notified boolean not null default false;

alter table alert_channels
  add column if not exists description text,
  add column if not exists kind text not null default 'http',
  add column if not exists config jsonb not null default '{}'::jsonb,
  add column if not exists payload_format text not null default 'legacy_alert',
  add column if not exists secret_name text,
  add column if not exists timeout_ms integer not null default 10000,
  add column if not exists max_attempts integer not null default 8,
  add column if not exists allow_private_network boolean not null default false,
  add column if not exists updated_at timestamptz not null default now(),
  add column if not exists created_by text,
  add column if not exists disabled_reason text;

-- Channels that existed before scoped triggers keep their previous ability to
-- reach private endpoints. New definitions default to deny.
update alert_channels set allow_private_network = true;

create table if not exists connection_triggers (
  workspace_id uuid not null references workspaces(id) on delete cascade,
  connection_id uuid not null references connections(id) on delete cascade,
  trigger_id uuid not null references alert_channels(id) on delete cascade,
  events text[] not null check (cardinality(events) > 0),
  enabled boolean not null default true,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  primary key (connection_id, trigger_id)
);

create index if not exists connection_triggers_trigger
  on connection_triggers (trigger_id);

create index if not exists connection_triggers_events
  on connection_triggers using gin (events);

create table if not exists event_log (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  type text not null,
  connection_id uuid references connections(id) on delete set null,
  job_id uuid references jobs(id) on delete set null,
  occurred_at timestamptz not null,
  data jsonb not null,
  created_at timestamptz not null default now()
);

create index if not exists event_log_cleanup on event_log (created_at);
create index if not exists event_log_connection on event_log (connection_id, occurred_at desc);
create index if not exists event_log_type on event_log (workspace_id, type, occurred_at desc);

create table if not exists event_deliveries (
  id uuid primary key,
  workspace_id uuid not null references workspaces(id) on delete cascade,
  trigger_id uuid not null references alert_channels(id) on delete cascade,
  event_id uuid not null references event_log(id) on delete cascade,
  status text not null default 'pending'
    check (status in ('pending', 'delivering', 'delivered', 'failed', 'dead')),
  attempts integer not null default 0,
  next_attempt_at timestamptz not null default now(),
  locked_until timestamptz,
  last_status_code integer,
  last_error text,
  duration_ms integer,
  created_at timestamptz not null default now(),
  finished_at timestamptz,
  unique (trigger_id, event_id)
);

create index if not exists event_deliveries_due
  on event_deliveries (next_attempt_at, id)
  where status in ('pending', 'failed');

create index if not exists event_deliveries_trigger
  on event_deliveries (trigger_id, created_at desc);

create index if not exists event_deliveries_event
  on event_deliveries (event_id);
