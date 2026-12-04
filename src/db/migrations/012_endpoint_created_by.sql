alter table sources add column if not exists created_by text;
alter table destinations add column if not exists created_by text;

-- Recover the creator for rows created before this column existed. Audit rows carry the
-- actor and the new endpoint id, so they are the only durable source for this history.
update sources s
set created_by = audit.actor
from (
  select object_id, min(actor) as actor
  from audit_log
  where action = 'source.create' and object_type = 'source' and object_id is not null
  group by object_id
) audit
where s.id::text = audit.object_id and s.created_by is null;

update destinations d
set created_by = audit.actor
from (
  select object_id, min(actor) as actor
  from audit_log
  where action = 'destination.create' and object_type = 'destination' and object_id is not null
  group by object_id
) audit
where d.id::text = audit.object_id and d.created_by is null;
