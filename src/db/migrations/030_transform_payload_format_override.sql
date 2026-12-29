alter table stream_transformations
  add column if not exists payload_format text
    check (payload_format in ('object', 'array'));

-- Payload format no longer depends on mode; legacy auto defaults to a JSON object body.
update payload_transforms
   set payload_format = 'object'
 where payload_format = 'auto';

-- Per-batch bindings now use the entire batch source instead of the row source.
with batch_row_sources as (
  select distinct st.transform_id, e.key as attribute
    from stream_transformations st
    cross join lateral jsonb_each(st.attribute_values) e
   where st.mode = 'batch'
     and e.value->>'source' = 'row'
)
update payload_transforms pt
   set attribute_types = jsonb_set(pt.attribute_types, array[brs.attribute], '"array"'::jsonb, true)
  from batch_row_sources brs
 where pt.id = brs.transform_id
   and pt.attribute_types->>brs.attribute = 'object';

update stream_transformations
   set attribute_values = (
         select coalesce(
           jsonb_object_agg(
             key,
             case when value->>'source' = 'row' then '{"source":"batch"}'::jsonb else value end
           ),
           '{}'::jsonb
         )
           from jsonb_each(attribute_values)
       )
 where mode = 'batch'
   and exists (
     select 1 from jsonb_each(attribute_values) e where e.value->>'source' = 'row'
   );
