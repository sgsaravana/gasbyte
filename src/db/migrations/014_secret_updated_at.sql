alter table secrets add column if not exists updated_at timestamptz;

update secrets set updated_at = created_at where updated_at is null;

alter table secrets alter column updated_at set default now();
alter table secrets alter column updated_at set not null;
