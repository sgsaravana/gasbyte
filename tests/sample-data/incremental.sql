-- Run after the first successful sync to exercise incremental reads and CDC.
-- Load with:
--   docker compose -f docker-compose.yml -f tests/sample-data/docker-compose.yml \
--     exec -T testdb psql -U testuser -d testdb < tests/sample-data/incremental.sql

insert into customers (id, name, email, metadata)
values (4, 'Margaret', 'margaret@example.com', '{"tier":"gold"}')
on conflict (id) do nothing;

update customers
set name = 'Ada Lovelace', updated_at = now()
where id = 1;

insert into orders (id, customer_id, product_id, quantity, total, status)
values (6, 4, 1, 3, 29.97, 'pending')
on conflict (id) do nothing;

update orders
set status = 'shipped', updated_at = now()
where id = 1;

-- Incremental batch reads do not observe deletes; this requires CDC or a refresh.
delete from orders where id = 2;
