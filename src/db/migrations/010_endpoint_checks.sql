alter table sources
  add column if not exists last_checked_at timestamptz,
  add column if not exists last_check_ok boolean,
  add column if not exists last_check_message text;

alter table destinations
  add column if not exists last_checked_at timestamptz,
  add column if not exists last_check_ok boolean,
  add column if not exists last_check_message text;
