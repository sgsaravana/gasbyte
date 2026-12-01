-- Runtime columns required by the connector registry, CDC, PII hashing, and blob-backed state.

alter table connector_defs add column if not exists builtin boolean not null default false;
alter table connector_defs add column if not exists description text;
alter table connector_defs add column if not exists support_level text not null default 'certified';
alter table connector_defs add column if not exists manifest jsonb;

alter table stream_configs add column if not exists hashed_fields text[] not null default '{}';
alter table stream_configs add column if not exists delete_mode text not null default 'soft'
  check (delete_mode in ('soft', 'hard', 'ignore'));

alter table stream_configs drop constraint if exists stream_configs_read_mode_check;
alter table stream_configs add constraint stream_configs_read_mode_check
  check (read_mode in ('full_refresh', 'incremental', 'cdc'));

alter table states add column if not exists blob_uri text;
alter table states alter column data drop not null;

create table if not exists cdc_status (
  connection_id uuid not null references connections(id) on delete cascade,
  namespace text not null,
  stream text not null,
  slot text,
  last_lsn text,
  lag_seconds double precision,
  updated_at timestamptz not null default now(),
  primary key (connection_id, namespace, stream)
);
