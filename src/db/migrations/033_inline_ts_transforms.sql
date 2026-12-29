alter table payload_transforms
  add column if not exists kind text not null default 'http'
    check (kind in ('http', 'inline_ts')),
  add column if not exists script_source text;
