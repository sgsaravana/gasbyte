alter table payload_transforms
  add column if not exists payload_format text not null default 'auto'
    check (payload_format in ('auto', 'object', 'array')),
  add column if not exists attribute_types jsonb not null default '{}'::jsonb;

-- Convert legacy mapped/row bindings into per-attribute source bindings.
update stream_transformations
   set attribute_values = (
         select coalesce(
           jsonb_object_agg(key, jsonb_build_object('source', 'column', 'column', value)),
           '{}'::jsonb
         )
           from jsonb_each_text(mapping)
       )
 where payload_shape = 'mapped' and mapping <> '{}'::jsonb;

update stream_transformations
   set attribute_values = jsonb_set(
         attribute_values,
         array[payload_attribute],
         '{"source":"row"}'::jsonb,
         true
       )
 where payload_shape = 'row'
   and payload_attribute is not null
   and payload_attribute <> '';
