alter table audit_log
  add column if not exists method text,
  add column if not exists path text,
  add column if not exists status integer,
  add column if not exists request_id text,
  add column if not exists auth_mode text,
  add column if not exists role text,
  add column if not exists duration_ms integer;

create index if not exists audit_log_workspace_id on audit_log (workspace_id, id desc);
create index if not exists audit_log_workspace_actor on audit_log (workspace_id, actor, id desc);
create index if not exists audit_log_workspace_action on audit_log (workspace_id, action, id desc);
create index if not exists audit_log_workspace_status on audit_log (workspace_id, status, id desc);
create index if not exists audit_log_workspace_ts on audit_log (workspace_id, ts desc);
