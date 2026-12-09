alter table stream_configs
  add column if not exists column_renames jsonb not null default '{}'::jsonb;
