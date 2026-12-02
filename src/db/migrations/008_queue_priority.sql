-- Queue priority ordering. Higher values are claimed first; pending jobs with equal
-- priority remain ordered by visibility and id.

alter table jobs add column if not exists priority integer not null default 0;

drop index if exists jobs_ready;
create index if not exists jobs_ready on jobs (priority desc, visible_at, id) where status = 'pending';
