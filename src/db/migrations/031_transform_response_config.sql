alter table stream_transformations
  add column if not exists response_format text not null default 'same'
    check (response_format in ('same', 'object', 'array')),
  add column if not exists response_attribute text;
