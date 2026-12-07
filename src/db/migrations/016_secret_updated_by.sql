alter table secrets add column if not exists updated_by text not null default '';
