alter table connection_triggers
  add column if not exists payload jsonb not null default '{}'::jsonb;
