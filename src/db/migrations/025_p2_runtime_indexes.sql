create index if not exists job_logs_ts on job_logs (ts);

create index if not exists quality_results_checked_at on quality_results (checked_at);

create index if not exists audit_log_ts on audit_log (ts);

create index if not exists jobs_terminal_finished_at
  on jobs ((coalesce(finished_at, created_at)))
  where status in ('succeeded', 'failed', 'cancelled');

create index if not exists event_deliveries_terminal_created_at
  on event_deliveries (created_at)
  where status in ('delivered', 'dead');
