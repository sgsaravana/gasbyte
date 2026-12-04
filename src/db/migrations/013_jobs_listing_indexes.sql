create index if not exists jobs_workspace_created_at on jobs (workspace_id, created_at desc);
create index if not exists jobs_connection_created_at on jobs (connection_id, created_at desc);
