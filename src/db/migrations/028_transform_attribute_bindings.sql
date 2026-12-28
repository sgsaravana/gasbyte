alter table stream_transformations
  add column if not exists payload_attribute text,
  add column if not exists attribute_values jsonb not null default '{}'::jsonb;
