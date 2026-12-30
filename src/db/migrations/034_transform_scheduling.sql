alter table transform_models
  add column if not exists schedule jsonb not null default '{"type":"manual"}'::jsonb;

alter table transform_models
  add column if not exists run_after_sync boolean not null default true;

alter table transform_models
  add column if not exists next_run_at timestamptz;

create index if not exists transform_models_schedule_due
  on transform_models (next_run_at)
  where enabled = true and next_run_at is not null;

alter table transform_runs
  add column if not exists trigger text not null default 'sync'
    check (trigger in ('sync', 'manual', 'schedule'));

update transform_runs
   set trigger = 'manual'
 where job_id is null and trigger = 'sync';

alter table jobs
  add column if not exists kind text not null default 'sync'
    check (kind in ('sync', 'transform'));

alter table jobs
  add column if not exists transform_targets text[];
