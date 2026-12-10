# Sample source data and BigQuery setup

Use this stack to exercise Gasbyte before the 1.0.0 release:

- a containerized Postgres source with full-refresh, incremental, and CDC-friendly settings;
- seeded tables and post-sync changes;
- a BigQuery destination service account and encrypted credential flow.

All commands below run from the repository root.

## 1. Start the app and test database

The compose file is an override for the root stack. Save both files as they are in
`tests/sample-data/`.

```bash
docker compose -f docker-compose.yml -f tests/sample-data/docker-compose.yml pull
docker compose -f docker-compose.yml -f tests/sample-data/docker-compose.yml up -d
docker compose -f docker-compose.yml -f tests/sample-data/docker-compose.yml ps
```

Connection URLs:

| Caller | URL |
|---|---|
| App containers | `postgres://testuser:testpass@testdb:5432/testdb` |
| Host / psql | `postgres://testuser:testpass@localhost:5433/testdb` |

`testuser` is a Postgres superuser, and the database runs with `wal_level=logical`, 10
replication slots, and 10 WAL senders so `source-postgres-cdc` works.

Open the app at <http://localhost:3000>.

## 2. Load seed data

```bash
docker compose -f docker-compose.yml -f tests/sample-data/docker-compose.yml \
  exec -T testdb psql -U testuser -d testdb < tests/sample-data/seed.sql
```

This creates `customers`, `products`, `orders`, and the `order_summary` view. Verify:

```bash
docker compose -f docker-compose.yml -f tests/sample-data/docker-compose.yml \
  exec -T testdb psql -U testuser -d testdb \
  -c "select 'customers' as table, count(*) from customers union all select 'products', count(*) from products union all select 'orders', count(*) from orders;"
```

## 3. Create the Postgres source

In the app, create a source:

**Batch source** (`source-postgres`):

```json
{
  "url": "postgres://testuser:testpass@testdb:5432/testdb",
  "schemas": ["public"],
  "batch_size": 1000
}
```

**CDC source** (`source-postgres-cdc`):

```json
{
  "url": "postgres://testuser:testpass@testdb:5432/testdb",
  "schemas": ["public"],
  "publication": "gasbyte_pub",
  "slot": "gasbyte_slot",
  "idle_ms": 1000
}
```

Use `localhost:5433` instead of `testdb:5432` only when Gasbyte runs outside Docker.
The CDC connector creates the publication/slot and requires the source user to have
replication privileges; the sample `testuser` does.

Select `customers`, `products`, `orders`, and optionally `order_summary`. Use
`append_deduped` for upserts or `overwrite` for clean loads.

## 4. BigQuery destination credentials

### Create the dataset

1. Select or create a GCP project.
2. Enable **BigQuery API** under **APIs & Services → Library**.
3. Open BigQuery and create a dataset, for example `gasbyte_beta`, in a location such
   as `US`.
4. Record the **project ID**, **dataset ID**, and **location**.

### Create a least-privilege service account

1. Open **IAM & Admin → Service Accounts → Create service account**.
2. Name it `gasbyte-bigquery`.
3. Grant:
   - **BigQuery Job User** (`roles/bigquery.jobUser`) on the project.
   - **BigQuery Data Editor** (`roles/bigquery.dataEditor`) on the dataset, or on the
     project if you also want Gasbyte to create datasets.
4. Open the service account → **Keys → Add key → Create new key → JSON**.
5. Download the JSON key and never commit it.

### Store the key as an encrypted secret

In the Gasbyte UI:

1. Open the **secrets** tab.
2. Name the secret `gcp-bigquery`.
3. Choose type **json**.
4. Paste the full service account JSON into **Value**.
5. Click **Save secret**.

The value is encrypted at rest and never displayed again. The destination form can
now select `secret: gcp-bigquery` for the `credentials_json` field, which submits the
reference `secret://gcp-bigquery`.

For automation, the same secret can be created through the API:

```bash
export GASBYTE_API_TOKEN=dev-token-change-me   # match .env / compose

jq -Rs '{key:"gcp-bigquery", name:"BigQuery service account", kind:"json", value:.}' ./gasbyte-bigquery-key.json \
  | curl -fsS -X POST http://localhost:3000/api/secrets \
      -H "Authorization: Bearer $GASBYTE_API_TOKEN" \
      -H "Content-Type: application/json" \
      --data-binary @-
```

### Create the destination

Use connector `destination-bigquery`:

```json
{
  "project_id": "your-gcp-project-id",
  "dataset": "gasbyte_beta",
  "location": "US",
  "credentials_json": "secret://gcp-bigquery",
  "batch_size": 1000
}
```

`credentials_json` also accepts the JSON string directly, but that stores the key in
the destination configuration instead of the encrypted secret store. `key_file` is
also supported if you mount a key into the container.

The same credential works for `source-bigquery`; `BigQuery Data Editor` includes read
access.

### Run and verify

Create the connection, run a sync, then query BigQuery:

```sql
select count(*) from `your-gcp-project-id.gasbyte_beta.customers`;
select count(*) from `your-gcp-project-id.gasbyte_beta.orders`;
```

Expected tables include `customers`, `_raw_customers`, `customers__history`, and the
same pattern for every selected stream. Keep `location` equal to the dataset location.

## 5. Test incremental and CDC behavior

After the first sync:

```bash
docker compose -f docker-compose.yml -f tests/sample-data/docker-compose.yml \
  exec -T testdb psql -U testuser -d testdb < tests/sample-data/incremental.sql
```

Then sync again:

- batch incremental: expect the new customer/order and updated rows;
- CDC: expect inserts, updates, and the deleted order according to the stream’s delete
  mode. Incremental batch reads do not observe deletes.

## 6. Reset

Stop the stack without deleting the app metadata:

```bash
docker compose -f docker-compose.yml -f tests/sample-data/docker-compose.yml down
```

Reset only the sample source database:

```bash
docker compose -f docker-compose.yml -f tests/sample-data/docker-compose.yml rm -sf testdb
docker volume rm gasbyte_testdb-data
```

Do not use `down -v` unless you also intend to delete the Gasbyte metadata and blob
volumes.
