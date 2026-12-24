alter table stream_transformations
  add column if not exists payload_shape text not null default 'mapped'
  check (payload_shape in ('mapped', 'row'));
