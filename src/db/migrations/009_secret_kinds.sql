alter table secrets add column if not exists kind text not null default 'string'
  check (kind in ('string', 'number', 'json'));
