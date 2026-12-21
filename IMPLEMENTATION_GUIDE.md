# CDEBite Data Platform Implementation Guide

This is the operational reference for the implementation described in
`README.md`, based on the organizer's brief in `project_brief.md`. It records
the architecture, profiling notes, commands, and current operating procedures.
For a narrative explanation of how the work fits together and how to defend the
design, see `docs/PROJECT_WALKTHROUGH.md`. Keep all three documents aligned
with the code and verified deployment state.

## 1. Project outcome

Build a repeatable, testable platform that combines CDEBite's PostgreSQL
transactions, S3 Parquet events and telemetry, and four operational Google
Sheets. The platform should support:

- Finance: order-level contribution analysis and payment reconciliation.
- Operations: delivery lifecycle and delay analysis.
- Marketing: promotion performance, conversion funnels, and repeat ordering.
- Engineering: traceable ingestion, quality checks, recovery, and cost control.

The source inventory is twelve datasets: six PostgreSQL tables, two S3
datasets, and four Google Sheets. `project_brief.md` preserves the supplied
wording, which says eleven entities; its own list contains twelve datasets.
Use the enumerated list as the working inventory unless the project team
clarifies otherwise.

## 2. Chosen architecture

The current implementation is **local-first**: private Parquet snapshots feed
DuckDB and dbt, orchestrated by a manually triggered local Airflow DAG. An
optional cloud path publishes only standardized staged Parquet to project S3,
then uses Redshift Serverless and a one-shot Fargate dbt runner. The supplied
source S3 data remains unchanged; do not load all raw telemetry into Redshift.

```text
Supabase PostgreSQL ─┐
Source S3 Parquet ───┼─> Python snapshot extractors
Google Sheets ───────┘             |
                                    v
                       Private local Parquet snapshots
                                    |
                         Manual Airflow DAG
                                    |
                  DuckDB staging + dbt local marts
                                    |
                  Finance / Operations / Marketing
                                    |
                     (opt-in cloud warehouse path)
                                    v
               Project S3 staged files -> Redshift COPY
                                    |
                        Fargate dbt runner -> marts
```

| Concern | Initial choice |
|---|---|
| Cloud and region | AWS; use `eu-central-1` for AWS resources unless source location, residency, or cost analysis gives a reason not to |
| Raw storage | Private local Parquet snapshots by default; optional project S3 snapshots/manifests |
| Ingestion | Python connectors for PostgreSQL, S3, and Google Sheets |
| Warehouse | Redshift Serverless |
| Transformations | dbt Core with the Redshift adapter |
| Orchestration | Apache Airflow, packaged in Docker |
| Infrastructure | Terraform with remote state in S3 |
| Registry and CI/CD | Amazon ECR and GitHub Actions using AWS OIDC for runner-image publishing |
| Secrets | IAM roles and AWS SSM Parameter Store / Secrets Manager; never commit credentials |

Airflow currently runs locally in Docker Compose; a hosted scheduler is not
implemented. Redshift Serverless and on-demand Fargate incur costs, so the
cloud path is explicitly opt-in and should not be treated as free.

## 3. Rules before starting

1. Never commit AWS keys, database passwords, Google service-account JSON, `.env`
   files, or secret values. Keep local secret files ignored and use restricted
   IAM roles at runtime.
2. Do not print decrypted SSM values or credentials into terminal logs, CI logs,
   Airflow task logs, or notebooks.
3. Keep the supplied S3 source data unchanged. Copy or process it into the
   project-owned raw zone and retain source object/batch lineage.
4. Make every ingestion and transformation safe to retry. Use stable keys,
   manifests/watermarks, staging loads, and deduplication or `MERGE` logic.
5. Do not invent business measures when a required input is missing. Record the
   limitation and ask for the definition or data.
6. Use placeholders in the commands below for account IDs, bucket names,
   repository names, and dates. Replace them with values stored in configuration,
   not hard-coded secrets.

## 4. Phase 1 - Discover and profile the sources

### 4.1 Confirm local tools and AWS identity

Run from the repository root:

```bash
git status --short
python3 --version
docker --version
docker compose version
```

If `terraform version` reports that Terraform is not installed, check the Snap
package details and publisher:

```bash
snap info terraform
```

If you trust the publisher, install Terraform with the classic confinement it
requires:

```bash
sudo snap install terraform --classic
terraform version
```

If `aws --version` reports that the command is not found, install AWS CLI v2
using AWS's official installer. The Ubuntu package may not be enabled in every
APT configuration. First check the machine architecture and whether `unzip` is
available:

```bash
uname -m
unzip -v
```

On `x86_64` (including typical Ubuntu amd64 machines), run:

```bash
sudo apt install unzip
cd /tmp
curl "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o awscliv2.zip
unzip awscliv2.zip
sudo ./aws/install
aws --version
```

On `aarch64`, use the corresponding `awscli-exe-linux-aarch64.zip` download
instead. Follow AWS's official instructions for updates or other Linux
variants:
https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html

The AWS CLI is a system tool; activating `.venv` is not required to install or
run it. First check whether a profile is already configured:

```bash
aws configure list-profiles
aws sts get-caller-identity
```

This project uses two AWS accounts and two local CLI profiles. Keep their roles
separate:

- `cdebite-project` is the source-data account profile. Use it for read-only
  access to the supplied source S3 bucket and its approved prefixes.
- `cdebite` is the `jumoke-cdeBite` project account profile. Use it for
  Terraform and project-owned infrastructure, including remote state, the raw
  S3 bucket, Redshift Serverless, ECR, and ECS/Fargate resources.

The source bucket remains in the source account; Terraform-managed resources
belong in the project account. Do not use the source profile for Terraform, or
assume that access to one account grants access to the other. Before an AWS
operation, check the identity for the profile that command will use. Never put
credentials in this guide, project files, Docker images, or GitHub. Prefer
short-lived credentials and IAM roles for workloads; do not use root access
keys.

Verify both configured profiles and source-bucket read access:

```bash
aws configure list-profiles
aws sts get-caller-identity --profile cdebite-project
aws s3 ls s3://cde-capstone-project/ --region eu-central-1 --profile cdebite-project
aws sts get-caller-identity --profile cdebite
```

The two identity checks should report the expected, distinct accounts. Use
`eu-central-1` for the source bucket and project resources. If either profile
needs interactive reauthentication, use the login method configured for that
profile (for IAM Identity Center, `aws sso login --profile <profile>`). Source
database credentials in SSM may be in a separate account; verify their owning
account and permissions before selecting a profile, and never print decrypted
parameter values as a connectivity test.

At runtime, keep source reads and destination writes distinct. Local source
extractors use `AWS_PROFILE=cdebite-project`; optional raw-snapshot publishing
uses the restricted `cdebite-raw-writer` role, which assumes into the project
account through `cdebite`. Hosted workloads should use workload IAM roles
rather than developer profiles.

### 4.2 Profile PostgreSQL

Use pgAdmin 4 for interactive schema discovery. The connection details are in
the SSM parameter identified in `project_brief.md`. Use the values you have already
obtained; do not paste them into this guide, chat, screenshots, or the Git
repository. In application code, retrieve the parameter at runtime through an
IAM role and keep the decrypted value in memory.

#### Connect with pgAdmin 4

1. Open pgAdmin and right-click **Servers → Register → Server**.
2. On **General**, give the connection a descriptive name, such as
   `CDEBite Supabase`.
3. On **Connection**, enter the exact values from the provided connection
   details:
   - **Host name/address:** database host
   - **Port:** supplied port (commonly `5432`; do not assume)
   - **Maintenance database:** supplied database name (often `postgres`)
   - **Username** and **Password:** supplied database credentials
4. On **SSL**, set **SSL mode** to `Require`, unless the supplied connection
   string specifies a stricter verified mode. Do not disable SSL. If using
   `Verify-CA` or `Verify-Full`, configure the supplied/trusted root certificate.
5. Leave **Save password** unchecked on a shared machine. Click **Save**, then
   expand the server and connect.

If connection fails, verify the host, port, database, username, password, and
SSL mode against the supplied details. Supabase direct connections may require
IPv6; if the host is unreachable over your network, ask the project team for
the approved session-pooler connection details rather than guessing a
replacement host or port.

#### Inspect metadata without dumping records

Open **Tools → Query Tool** on the connected database and run these metadata
queries. They list table/column structure and approximate row counts without
selecting customer records:

```sql
SELECT table_schema, table_name
FROM information_schema.tables
WHERE table_schema NOT IN ('pg_catalog', 'information_schema')
  AND table_type = 'BASE TABLE'
ORDER BY table_schema, table_name;
```

The inspected tables are in the `cde_capstone_project` schema, not the default
`public` schema. The connection label (`CDEBite Supabase`) is not the schema
name. If an unqualified `SELECT * FROM orders` returns
`relation "orders" does not exist`, identify the table's schema and confirm
which database/schema your Query Tool is using:

```sql
SELECT current_database() AS database_name,
       current_schema() AS current_schema,
       current_schemas(true) AS search_path;

SELECT table_schema, table_name
FROM information_schema.tables
WHERE lower(table_name) = 'orders'
  AND table_type = 'BASE TABLE';
```

The correct qualified form for the inspected table is
`SELECT count(*) FROM cde_capstone_project.orders;`. If a table lookup returns
no rows, verify that pgAdmin is connected to the expected database and that
the table name matches the table listing.
Avoid `SELECT *` when profiling source data; use metadata and aggregate queries
so customer records are not unnecessarily displayed.

```sql
SELECT table_schema, table_name, ordinal_position, column_name, data_type, is_nullable
FROM information_schema.columns
WHERE table_schema = 'cde_capstone_project'
  AND table_name IN (
      'couriers', 'orders', 'order_items', 'payments', 'restaurants', 'users'
  )
ORDER BY table_schema, table_name, ordinal_position;
```

```sql
SELECT schemaname, relname AS table_name, n_live_tup AS approximate_rows
FROM pg_stat_user_tables
ORDER BY schemaname, relname;
```

Check primary and foreign keys:

```sql
SELECT
    ns.nspname AS table_schema,
    tbl.relname AS table_name,
    CASE con.contype
        WHEN 'p' THEN 'PRIMARY KEY'
        WHEN 'f' THEN 'FOREIGN KEY'
    END AS constraint_type,
    pg_get_constraintdef(con.oid) AS definition
FROM pg_catalog.pg_constraint AS con
JOIN pg_catalog.pg_class AS tbl ON tbl.oid = con.conrelid
JOIN pg_catalog.pg_namespace AS ns ON ns.oid = tbl.relnamespace
WHERE ns.nspname = 'cde_capstone_project'
  AND tbl.relname IN (
      'couriers', 'orders', 'order_items', 'payments', 'restaurants', 'users'
  )
  AND con.contype IN ('p', 'f')
ORDER BY table_schema, table_name, constraint_type;
```

For an initial data profile, run this aggregate query if table sizes allow.
It scans the six tables but returns no individual records or PII.

```sql
SELECT 'users' AS table_name, count(*) AS rows,
       count(*) FILTER (WHERE user_id IS NULL) AS null_pk,
       count(user_id) - count(DISTINCT user_id) AS duplicate_pk_extras,
       count(*) FILTER (WHERE city IS NULL) AS null_context,
       min(signup_at)::text AS first_timestamp, max(signup_at)::text AS last_timestamp
FROM cde_capstone_project.users
UNION ALL
SELECT 'restaurants', count(*),
       count(*) FILTER (WHERE restaurant_id IS NULL),
       count(restaurant_id) - count(DISTINCT restaurant_id),
       count(*) FILTER (WHERE city IS NULL),
       min(created_at)::text, max(created_at)::text
FROM cde_capstone_project.restaurants
UNION ALL
SELECT 'orders', count(*),
       count(*) FILTER (WHERE order_id IS NULL),
       count(order_id) - count(DISTINCT order_id),
       count(*) FILTER (WHERE user_id IS NULL OR restaurant_id IS NULL),
       min(placed_at)::text, max(placed_at)::text
FROM cde_capstone_project.orders
UNION ALL
SELECT 'order_items', count(*),
       count(*) FILTER (WHERE order_item_id IS NULL),
       count(order_item_id) - count(DISTINCT order_item_id),
       count(*) FILTER (WHERE order_id IS NULL),
       min(created_at)::text, max(created_at)::text
FROM cde_capstone_project.order_items
UNION ALL
SELECT 'payments', count(*),
       count(*) FILTER (WHERE payment_id IS NULL),
       count(payment_id) - count(DISTINCT payment_id),
       count(*) FILTER (WHERE order_id IS NULL),
       min(created_at)::text, max(created_at)::text
FROM cde_capstone_project.payments
UNION ALL
SELECT 'couriers', count(*),
       count(*) FILTER (WHERE courier_id IS NULL),
       count(courier_id) - count(DISTINCT courier_id),
       count(*) FILTER (WHERE city IS NULL),
       min(created_at)::text, max(created_at)::text
FROM cde_capstone_project.couriers
ORDER BY table_name;
```

Check observed order and payment status values rather than assuming an enum:

```sql
SELECT order_status, count(*) AS rows
FROM cde_capstone_project.orders
GROUP BY order_status
ORDER BY rows DESC, order_status;

SELECT payment_status, payment_method, count(*) AS rows
FROM cde_capstone_project.payments
GROUP BY payment_status, payment_method
ORDER BY rows DESC, payment_status, payment_method;
```

The first aggregate profile found 15,500 orders, 38,754 order items, and
17,327 payment rows, with zero null or duplicate primary keys in all six
tables. The sampled context field was also non-null in every table. This is
not a full null profile or a foreign-key integrity check. Order items average
about 2.5 rows per order; payment rows average about 1.12 per order, which may
reflect retries and should be checked against payment statuses and attempt
numbers. Orders, items, and payments cover October 2026; users, restaurants,
and couriers have earlier/later reference-data ranges. These are source
observations, not evidence that the tables are incrementally maintained.

Check payment attempts without exposing transaction references:

```sql
SELECT attempt_number, payment_status, payment_method, currency,
       count(*) AS payment_rows
FROM cde_capstone_project.payments
GROUP BY attempt_number, payment_status, payment_method, currency
ORDER BY attempt_number, payment_status, payment_method, currency;
```

Reconcile payment attempts at order grain to check missing payments, repeated
successful payments, and whether payment outcomes align with order statuses:

```sql
WITH payment_by_order AS (
    SELECT order_id,
           count(*) AS payment_rows,
           count(*) FILTER (WHERE payment_status = 'succeeded') AS successful_attempts,
           count(*) FILTER (WHERE payment_status = 'failed') AS failed_attempts
    FROM cde_capstone_project.payments
    GROUP BY order_id
)
SELECT o.order_status,
       count(*) AS orders,
       count(*) FILTER (
           WHERE coalesce(p.payment_rows, 0) = 0
       ) AS orders_without_payment,
       count(*) FILTER (
           WHERE coalesce(p.successful_attempts, 0) = 0
       ) AS orders_without_successful_payment,
       count(*) FILTER (
           WHERE coalesce(p.successful_attempts, 0) > 1
       ) AS orders_with_multiple_successful_attempts,
       count(*) FILTER (
           WHERE coalesce(p.payment_rows, 0) > 1
       ) AS orders_with_multiple_payment_attempts
FROM cde_capstone_project.orders AS o
LEFT JOIN payment_by_order AS p ON p.order_id = o.order_id
GROUP BY o.order_status
ORDER BY o.order_status;
```

Confirm each payment attempt number occurs at most once per order:

```sql
SELECT attempt_number,
       count(*) AS payment_rows,
       count(DISTINCT order_id) AS distinct_orders,
       count(*) - count(DISTINCT order_id) AS duplicate_attempt_rows
FROM cde_capstone_project.payments
GROUP BY attempt_number
ORDER BY attempt_number;
```

Check that relationship keys resolve. This query returns only aggregate
orphan counts:

```sql
SELECT 'orders -> users' AS relationship, count(*) AS orphan_rows
FROM cde_capstone_project.orders AS o
LEFT JOIN cde_capstone_project.users AS u ON u.user_id = o.user_id
WHERE u.user_id IS NULL
UNION ALL
SELECT 'orders -> restaurants', count(*)
FROM cde_capstone_project.orders AS o
LEFT JOIN cde_capstone_project.restaurants AS r ON r.restaurant_id = o.restaurant_id
WHERE r.restaurant_id IS NULL
UNION ALL
SELECT 'orders -> couriers (assigned only)', count(*)
FROM cde_capstone_project.orders AS o
LEFT JOIN cde_capstone_project.couriers AS c ON c.courier_id = o.courier_id
WHERE o.courier_id IS NOT NULL AND c.courier_id IS NULL
UNION ALL
SELECT 'order_items -> orders', count(*)
FROM cde_capstone_project.order_items AS i
LEFT JOIN cde_capstone_project.orders AS o ON o.order_id = i.order_id
WHERE o.order_id IS NULL
UNION ALL
SELECT 'payments -> orders', count(*)
FROM cde_capstone_project.payments AS p
LEFT JOIN cde_capstone_project.orders AS o ON o.order_id = p.order_id
WHERE o.order_id IS NULL;
```

Observed order statuses were `delivered` (12,402), `cancelled` (1,098),
`picked_up` (819), `preparing` (744), and `placed` (437). Payment rows were
`succeeded` (14,402) or `failed` (2,925), all in EUR across card,
bank-transfer, cash-on-delivery, and wallet methods. Attempt 1 had 15,500 rows
(12,714 succeeded; 2,786 failed); attempt 2 had 1,827 rows (1,688 succeeded;
139 failed). The order-level reconciliation found no orders without a payment,
no non-cancelled orders without a successful payment, and no orders with
multiple successful attempts. Every cancelled order had failed payment
attempts and no success; every non-cancelled order had exactly one success.
Attempt 1 appeared exactly once for each of the 15,500 orders. Attempt 2
appeared once for each of 1,827 orders: 1,688 non-cancelled orders succeeded
on retry, while 139 cancelled orders had a second failed attempt. The
remaining 959 cancelled orders had only one failed attempt. All five tested
relationship orphan counts were zero.

These observed results reconcile payment outcomes to order status for this
October source snapshot. Keep the validation in the pipeline so future loads
can detect deviations rather than treating this one-time profile as a
permanent guarantee.

The connected database exposes these six lowercase tables in
`cde_capstone_project`: `couriers`, `orders`, `order_items`, `payments`,
`restaurants`, and `users`. These actual names supersede the mixed-case labels
in the README. The screenshots confirm UUID primary keys and several
date/timestamp, numeric, status, and relationship columns; consult the
information-schema query above for the complete column list. The tables also
contain direct identifiers/contact details, restaurant addresses, and delivery
coordinates. Avoid sharing unredacted screenshots, using `SELECT *`, or
copying PII into the repository. If exact counts are required, agree on a safe
query window first because `COUNT(*)` may scan a large table.

The information-schema output confirms 61 columns across the six tables:
`couriers` (6), `order_items` (8), `orders` (18), `payments` (10),
`restaurants` (11), and `users` (8). Most fields are required. Nullable fields
include courier/user phone numbers, order-item category, order courier/promo
and delivery lifecycle fields, payment provider transaction reference, and
restaurant coordinates/prep-time estimate. Treat lifecycle timestamps as
state-dependent rather than filling them in. Orders have no currency column
while payments do, so confirm the order currency convention before financial
reconciliation. Column metadata alone does not establish foreign keys; verify
constraints using the catalog query above.

Record:

- Primary and foreign keys, data types, and approximate row counts.
- Whether `updated_at` is reliable and whether deletes must be captured.
- The meaning of payment statuses and how successful attempts are reconciled.
- Whether order and payment amounts use consistent currencies and units.
- Whether `order_items` and `couriers` are immutable after creation.

Tables with `updated_at` can use incremental extraction with an overlap window.
For tables without it, confirm immutability; otherwise plan periodic
reconciliation or another change-tracking mechanism. Deletes are not captured
by a timestamp watermark unless the source exposes tombstones or CDC.

#### Run the local PostgreSQL snapshot extractor

`src/cdebite/ingestion/postgres/snapshot.py` retrieves the JSON credential
parameter from SSM in memory using the active AWS identity, opens a TLS-required
read-only repeatable-read transaction, and streams the six allowlisted source
tables in batches of 2,000 rows. It orders each table by its primary key,
preserves PostgreSQL column types where supported (including exact decimals),
and writes Parquet plus a metadata manifest under
`~/.local/share/cdebite/raw/postgres`. Output files are private (mode `600`);
the extractor prints counts and paths only. These snapshots include direct
identifiers and contact details, so keep them local and do not share or commit
them. No destination S3 bucket is required.

The initial load is a full snapshot of each table. Repeated runs compare a
content hash and skip creating a duplicate version when a table is unchanged.
Keep this simple full-snapshot approach for the current source size; introduce
incremental extraction only after confirming `updated_at` semantics and delete
handling.

With the project virtual environment active and AWS access configured:

```bash
export AWS_PROFILE=cdebite-project
export AWS_DEFAULT_REGION=eu-central-1
export PYTHONPATH=src
python -m cdebite.ingestion.postgres.snapshot
```

The default SSM parameter is
`/production/supabase/database/credentials`; override it with `--ssm-parameter`
if the approved parameter name changes. Unit tests use a fake database and do
not require AWS or PostgreSQL:

```bash
PYTHONPATH=src pytest -q tests/unit/test_postgres_snapshot.py
```

### 4.3 Profile source S3 Parquet

List a bounded sample of source object metadata in the Frankfurt region, then
inspect representative Parquet schemas, partitions, date coverage, nested
fields, and late-arrival patterns. Do not dump every key or download the full
bucket just to inspect it. Use the project-team profile:

```bash
aws s3api list-objects-v2 \
  --bucket cde-capstone-project \
  --max-items 30 \
  --query 'Contents[].{Key:Key,Size:Size,LastModified:LastModified}' \
  --output table \
  --region eu-central-1 \
  --profile cdebite-project
```

Use the returned keys to identify the two dataset prefixes and partition
layout. Check candidate object sizes before choosing one for schema inspection;
use a small representative Parquet object rather than a large telemetry file.
Use PyArrow for Parquet footer/schema inspection and DuckDB for full reads and
aggregate profiling of these source files; PyArrow 19 has a known full-read
issue with the GPS files. Keep repeatable profiling logic and eventual
production ingestion in Python modules/scripts, not notebook-only code. Record
conclusions in the data dictionary. Do not paste customer-level data or
sensitive object names into public channels.

#### Initial S3 observation

The first observed object is under
`cdebite/app_events/year=2026/month=10/day=01/`, named
`part-000.snappy.parquet`. It is 216,539 bytes and its S3 last-modified time is
2026-11-25. The single object's partition date and last-modified date differ;
profile a full range and compare row-level `event_timestamp` and `ingested_at`
before determining whether events or S3 delivery are late.

PyArrow inspection of this sample confirmed 2,499 rows and these columns:
`event_id`, `session_id`, `user_id`, `order_id`, `restaurant_id`, `event_name`,
`event_timestamp`, `ingested_at`, `promo_code`, `device_platform`,
`app_version`, `city`, and `event_properties`. The fields are nullable;
timestamps are UTC-adjusted microseconds; and `event_properties` is physically
stored as a string, not a Parquet struct. Validate whether that string contains
JSON before parsing it in the cleaned layer. The `year`, `month`, and `day`
partition values are in the S3 path and are not columns in this sample file.

The initial GPS sample contained three daily objects for 2026-10-01 through
2026-10-03, with sizes 246,255, 239,861, and 233,956 bytes. All three showed S3
last-modified time 2026-11-25 22:05:38 UTC. The full prefix inventory and
October-wide timestamp comparison are summarized below.

PyArrow inspection of the first GPS object confirmed 2,650 rows and these
columns: `ping_id`, `courier_id`, `order_id`, `ping_timestamp`, `received_at`,
`latitude`, `longitude`, `speed_kmh`, `heading_deg`, `accuracy_m`,
`courier_status`, and `battery_pct`. All fields are nullable; timestamps are
UTC-adjusted microseconds; coordinates and telemetry measures are floating
point, and `battery_pct` is an integer. The partition values come from the S3
path rather than the file schema.

The inspection command for the first GPS object is:

```bash
source .venv/bin/activate
aws s3 cp \
  s3://cde-capstone-project/cdebite/driver_gps_pings/year=2026/month=10/day=01/part-000.snappy.parquet \
  /tmp/cdebite-driver-gps-sample.parquet \
  --region eu-central-1 \
  --profile cdebite-project
python -c "import pyarrow.parquet as pq; f=pq.ParquetFile('/tmp/cdebite-driver-gps-sample.parquet'); print(f.schema); print('rows:', f.metadata.num_rows)"
rm /tmp/cdebite-driver-gps-sample.parquet
```

All three listed GPS files' footers/schemas are readable, but full PyArrow
reads (`ParquetFile.read()`) fail with
`OSError: Repetition level histogram size mismatch` using PyArrow 19.0.0.
DuckDB 2.0.1 successfully decoded all three samples and returned 2,650 rows
(October 1), 2,575 rows (October 2), and 2,498 rows (October 3). This confirms
the files are readable by DuckDB and makes a PyArrow 19 compatibility issue
more likely than outright corruption. DuckDB 2.0.1 is selected and pinned in
`requirements.txt` for local profiling and validation. The eventual Redshift
`COPY` still needs its own validation.

After copying all source Parquet objects to private local storage, run the
aggregate-only profiling and cross-source checks:

```bash
export PYTHONPATH=src
python -m cdebite.ingestion.s3.profile
```

The profile verifies the local file size and SHA-256 against the copy manifest,
checks the expected source schema, and reports aggregate-only results. It does
not print source rows. Treat anomaly counts as indicators, not automatic
deletion rules; do not silently drop duplicate GPS events from the raw layer.

#### Full October 2026 profile

The complete 31-file app-events set contains 77,490 rows. There are no duplicate
or null `event_id` values, no invalid `event_properties` JSON, and no negative
ingestion lags. All event dates match their S3 day partitions. Event timestamps
range from 2026-10-01 00:00:12 UTC to 2026-10-31 23:59:55 UTC; `ingested_at`
extends to 2026-11-01 00:00:06 UTC. Median ingestion lag is 16 seconds and p95
is 29 seconds. All 31 source objects were modified on 2026-11-25. The event
counts remain `order_placed` 15,500, `checkout_started` 15,499, `item_added`
15,498, `restaurant_viewed` 15,498, and `app_opened` 15,495.

The full 31-file GPS set contains 80,073 rows across October 1-31. All 12
columns have zero nulls; there are no invalid coordinate pairs, negative
arrival lags, negative speeds, negative accuracy values, out-of-range headings,
out-of-range battery values, or partition-date mismatches. Median arrival lag
is 5 seconds and p95 is 8 seconds. There are 832 repeated `ping_id` occurrences
beyond the first, none crossing file boundaries. All repeated IDs have
consistent courier/order/timestamp/location/telemetry values, and each of the
832 repeated IDs has multiple `received_at` values. This supports a
duplicate-delivery hypothesis but does not prove its cause; preserve raw rows
and deduplicate only in a documented downstream model.

Aggregate cross-source checks against the local PostgreSQL snapshots found zero
unmatched rows for app-event users (77,490 non-null references), orders
(15,500), restaurants (61,995), GPS couriers (80,073), and GPS orders (80,073).
These are results for the supplied October snapshots, not permanent source
guarantees.

Find the top-level dataset prefixes if needed:

```bash
aws s3api list-objects-v2 \
  --bucket cde-capstone-project \
  --prefix cdebite/ \
  --delimiter / \
  --query 'CommonPrefixes[].Prefix' \
  --output table \
  --region eu-central-1 \
  --profile cdebite-project
```

The observed app-events sample is small enough to download temporarily for a
one-off schema inspection (not row data):

```bash
source .venv/bin/activate
python -m pip show pyarrow
```

If PyArrow is not installed in the active environment, install the pinned
version from the project dependencies:

```bash
python -m pip install pyarrow==19.0.0
```

Then download, inspect, and remove the sample:

```bash
aws s3 cp \
  s3://cde-capstone-project/cdebite/app_events/year=2026/month=10/day=01/part-000.snappy.parquet \
  /tmp/cdebite-app-events-sample.parquet \
  --region eu-central-1 \
  --profile cdebite-project
python -c "import pyarrow.parquet as pq; f=pq.ParquetFile('/tmp/cdebite-app-events-sample.parquet'); print(f.schema); print('rows:', f.metadata.num_rows)"
rm /tmp/cdebite-app-events-sample.parquet
```

Record the printed schema and row count, but do not print or share actual
customer event rows.

#### October 2026 App Events profile

DuckDB profiling of all 31 October daily files found 77,490 rows. There were
zero duplicate `event_id` values, zero nulls in `event_id`, `session_id`,
`user_id`, `event_name`, `event_timestamp`, `ingested_at`, `device_platform`,
`app_version`, `city`, and `event_properties`, and no invalid JSON values in
`event_properties`. `order_id` was null in 61,990 rows, `restaurant_id` in
15,495, and `promo_code` in 68,924; these may be event-dependent and should not
be filled with artificial values.

The event counts were: `order_placed` 15,500; `checkout_started` 15,499;
`item_added` 15,498; `restaurant_viewed` 15,498; and `app_opened` 15,495.
`event_timestamp` ranged from 2026-10-01 00:00:12 UTC to 2026-10-31
23:59:55 UTC. The ingestion lag had a 16-second median, 29-second p95, and
30-second maximum; no negative lags were found. Every event's UTC date matched
its S3 day partition. All 31 October files were last modified in S3 on
2026-11-25 (around 21:25 UTC), weeks after their partition dates. This indicates
late landing or backfill into this S3 bucket, while the row-level
`ingested_at` values remain close to `event_timestamp`; confirm the source
export semantics. Keep these observations separate from future months until
those are profiled as well.

#### Session, property, and promo-link profile

The local DuckDB profile used only aggregate results and JSON property
structure; it did not print event rows or property values. The 77,490 events
contain five names: `app_opened` (15,495), `restaurant_viewed` (15,498),
`item_added` (15,498), `checkout_started` (15,499), and `order_placed`
(15,500). The JSON properties consistently contain `cart_value` (DOUBLE) and
`item_count` (unsigned integer); their values were not inspected or reported.

There are 15,500 source `session_id` values, each associated with one user and
one `order_placed` event. There are no repeated event names within a session.
Of those sessions, 15,495 have all five event types in the order
`app_opened` -> `restaurant_viewed` -> `item_added` -> `checkout_started` ->
`order_placed`; the remaining five have incomplete event sequences. As every
observed session contains an order, this extract does not represent
non-converting sessions and cannot support an overall app-to-order conversion
rate or unbiased funnel drop-off rate.

There are 4,283 promo-tagged `checkout_started` events and 4,283 promo-tagged
`order_placed` events. All match one of the five campaign codes, the checkout
and order event codes agree per session, and all 15,500 `order_placed` events
match an order row on order ID, user ID, restaurant ID, promo code, and exact
event/order timestamp. These checks confirm source linkage only; they do not
establish campaign eligibility, attribution, incremental lift, or discount
funding. Confirm the funnel population and marketing definitions before
calculating conversion or campaign-performance metrics.

#### Copy the source Parquet files to private local storage

The read-only copier in `src/cdebite/ingestion/s3/source_copy.py` is limited to
the two approved source prefixes:
`cdebite/app_events/` and `cdebite/driver_gps_pings/`. The latest inventory
contained 31 Parquet objects per prefix (62 total, about 14.2 MB). The copier
preserves each object's bytes, records ETag, size, source modification time,
and a local SHA-256 manifest, and reuses an existing local copy when it still
matches the listed source metadata and local hash. It does not decode or
rewrite Parquet; this is important because the profiled GPS Parquet data had a
PyArrow 19 full-read compatibility issue. All local files are private (mode
`600`) under `~/.local/share/cdebite/raw/s3`; no writes are made to AWS.

With the project environment active:

```bash
export AWS_PROFILE=cdebite-project
export AWS_DEFAULT_REGION=eu-central-1
export PYTHONPATH=src
python -m cdebite.ingestion.s3.source_copy
```

Use `--dataset app_events` or `--dataset driver_gps_pings` to copy one dataset.
Unit tests use a fake S3 client and do not require AWS:

```bash
PYTHONPATH=src pytest -q tests/unit/test_s3_source_copy.py
```

### 4.4 Profile the four Google Sheets

The pipeline needs a Google identity to read the private Sheets. If the project
does not already have an approved service account for this purpose, create one.
A service account is a non-human Google identity; creating it does not by itself
grant access to your Drive. The folder or spreadsheets must also be shared with
its email address.

#### Set up a read-only service account

1. **Prepare the Sheets.** In your private Google account, upload the four
   supplied `.xlsx` workbooks. Open each with Google Sheets and use **File →
   Save as Google Sheets** to convert it to a native Google spreadsheet. Keep
   the originals if you need them as a reference. Confirm each converted file
   has the expected worksheet (`Sheet1` in the supplied workbooks).
2. **Select or create a Google Cloud project.** In Google Cloud Console, select
   a project that will own the Sheets API configuration. This can be separate
   from the AWS project. Record its project ID; it is not a credential.
3. **Enable APIs.** In **APIs & Services → Library**, enable **Google Sheets
   API**. Enable **Google Drive API** as well if the pipeline will discover or
   list spreadsheet files in the folder. If spreadsheet IDs are configured
   directly, the Sheets API is sufficient to read cell values.
4. **Create the service account if one does not already exist.** In
   **IAM & Admin → Service Accounts → Create service account**, use a clear name
   such as `cdebite-sheets-reader`. Do not grant it broad project roles such as
   Editor or Owner; Drive sharing in the next step grants file access, so no
   project-level data role is needed just to read the Sheets API.
5. **Copy its email address.** It will look like
   `cdebite-sheets-reader@PROJECT_ID.iam.gserviceaccount.com`. This is the
   address you share the folder with; it is not a human Gmail inbox.
6. **Share the private Drive folder.** In Google Drive, right-click the folder
   containing the four converted spreadsheets, choose **Share**, enter the
   service account email, set the role to **Viewer**, and send the invitation.
   Keep **General access** set to **Restricted**; do not use “Anyone with the
   link.” Folder access normally flows to files inside it. If sharing the folder
   is unavailable, share each spreadsheet with the same email as **Viewer**.
   If a folder entry is a shortcut, share the target spreadsheet itself too.
   A Google Workspace policy may block sharing with the service account; ask
   the Workspace administrator to allow the specific account rather than
   making the files public.
7. **Record non-secret source identifiers.** Copy each spreadsheet ID from the
   URL between `/spreadsheets/d/` and `/edit`. Record the spreadsheet ID and
   worksheet name in the data pipeline's non-secret configuration (for example,
   a config file or Airflow variable)—not in Google Cloud Console. The ID
   identifies a spreadsheet but does not grant access; the service account's
   Drive Viewer permission does that. Never put credentials or private-key
   contents in this configuration.
8. **Choose how the code authenticates.** For a local smoke test, a JSON key
   may be created from **IAM & Admin → Service Accounts → [account] → Keys →
   Add key → Create new key → JSON**, if key creation is allowed by your
   organization. Store it outside the repository, restrict access to your user,
   and set `GOOGLE_APPLICATION_CREDENTIALS` to its local path. For deployment
   on AWS, prefer Google Workload Identity Federation with the AWS runtime role
   so no long-lived key is needed. If federation is not available, store the
   key in AWS Secrets Manager or SSM SecureString and retrieve it at runtime
   using a narrowly scoped IAM role. Never commit the key, put it in a Docker
   image or Terraform state, send it in chat, or print it in logs.
9. **Verify read access.** For a local smoke test, keep the JSON key outside
   the repository and restrict it to your user. In a Linux/macOS terminal:

   ```bash
   chmod 600 /absolute/path/to/service-account-key.json
   export GOOGLE_APPLICATION_CREDENTIALS="/absolute/path/to/service-account-key.json"
   ```

   These paths must be valid in the terminal where the pipeline runs. If you
   are using WSL and downloaded the key to Windows `Downloads`, the Windows
   drive is usually mounted under `/mnt/c`; copy the key into your Linux home
   directory before setting permissions:

   ```bash
   umask 077
   mkdir -p "$HOME/.config/cdebite"
   cp "/mnt/c/Users/DELL/Downloads/cdebite-517316-99ea9c02cc58.json" \
     "$HOME/.config/cdebite/sheets-reader.json"
   chmod 600 "$HOME/.config/cdebite/sheets-reader.json"
   export GOOGLE_APPLICATION_CREDENTIALS="$HOME/.config/cdebite/sheets-reader.json"
   ```

   Replace the Windows username and key filename. Keep the copied key outside
   the repository. If `/mnt/c` does not exist, the terminal is likely on a
   separate Linux host; securely transfer the key to that host's home directory
   or create an approved credential there, then apply `chmod 600` to its Linux
   path. Do not paste the key into chat or commit it.

   Add and install pinned `google-auth` and `google-api-python-client`
   dependencies in the project virtual environment if they are not already
   present. Run this test locally, replacing each placeholder ID with the
   spreadsheet IDs you recorded. This is a Python script, not a sequence of
   shell commands: do not enter its lines one at a time at Python's `>>>`
   prompt. Exit the interpreter and run the code as a script from the shell.
   If copying from this Markdown source rather than its rendered preview,
   remove the surrounding list indentation first. The test checks metadata
   and reads only the header row; it does not print spreadsheet contents.

   ```python
   import os

   from google.oauth2.service_account import Credentials
   from googleapiclient.discovery import build

   scopes = ["https://www.googleapis.com/auth/spreadsheets.readonly"]
   credentials = Credentials.from_service_account_file(
       os.environ["GOOGLE_APPLICATION_CREDENTIALS"],
       scopes=scopes,
   )
   sheets_api = build(
       "sheets",
       "v4",
       credentials=credentials,
       cache_discovery=False,
   )

   sources = [
       ("courier shifts", "17jtlfbpT1TBtJZJKsM9jYcLV3gmM-SIv-2aV0W6Qo_4", "Sheet1"),
       ("marketing campaigns", "1IQckLDhCRK638wKWQzSyZE4IXHuoM1LW1JMV_MByDnI", "Sheet1"),
       ("restaurant contracts", "1RckP1lFoduJCi86hvk6kgYKKvNRMOutTsa_XdkmIh6o", "Sheet1"),
       ("support refunds", "1UkquCnFkTGe5deecjhJvF7ZvFWV-wnwHWVMW5My2-o0", "Sheet1"),
   ]

   for name, spreadsheet_id, worksheet in sources:
       metadata = sheets_api.spreadsheets().get(
           spreadsheetId=spreadsheet_id
       ).execute()
       values = sheets_api.spreadsheets().values().get(
           spreadsheetId=spreadsheet_id,
           range=f"'{worksheet}'!1:1",
       ).execute()
       headers = values.get("values", [[]])[0]
       if not headers:
           raise RuntimeError(f"No header row returned for {name} ({worksheet})")
       tabs = [sheet["properties"]["title"] for sheet in metadata.get("sheets", [])]
       if worksheet not in tabs:
           raise RuntimeError(f"Worksheet {worksheet!r} missing from {name}")
       print(f"OK: {name}; worksheet={worksheet}; header_columns={len(headers)}")
   ```

   A successful run should print one `OK` line per spreadsheet. If the request
   returns `403`, check that the correct service-account email was shared as
   Viewer and that the Sheets API is enabled in the project used by the
   credentials. If it returns `404`, recheck the spreadsheet ID, worksheet
   name, and sharing. Do not solve access errors by making the folder public or
   granting project-wide Editor access.

For API scopes, use
`https://www.googleapis.com/auth/spreadsheets.readonly` to read spreadsheet
content. Add `https://www.googleapis.com/auth/drive.metadata.readonly` only
when the pipeline needs to list or discover files with the Drive API. Do not
request write scopes for this source.

#### Run the local Sheets snapshot extractor

The local extractor in `src/cdebite/ingestion/google_sheets/snapshot.py` reads
the four configured sheets and writes private Parquet snapshots under
`~/.local/share/cdebite/raw/sheets` by default. It preserves source headers and
values as returned by the API, records extraction metadata in both Parquet
schema metadata and a manifest, and skips creating another version when content
is unchanged. It logs counts and paths only, not row contents. No S3 bucket is
needed for this local run.

With the project virtual environment active and the credential path configured,
set the spreadsheet IDs in the current shell using the environment-variable
names below (do not put IDs or credentials in Python source):

```bash
export PYTHONPATH=src
export CDEBITE_SHEETS_COURIER_SHIFTS_ID='your-courier-shifts-spreadsheet-id'
export CDEBITE_SHEETS_MARKETING_CAMPAIGNS_ID='your-marketing-spreadsheet-id'
export CDEBITE_SHEETS_RESTAURANT_CONTRACTS_ID='your-contracts-spreadsheet-id'
export CDEBITE_SHEETS_SUPPORT_REFUNDS_ID='your-refunds-spreadsheet-id'
python -m cdebite.ingestion.google_sheets.snapshot
```

The default worksheet is `Sheet1`; set the matching `*_WORKSHEET` environment
variable only if a source uses another tab name. Keep the output directory
outside the repository because source rows may contain private business data.
Unit tests can run without Google access or any bucket:

```bash
PYTHONPATH=src pytest -q tests/unit/test_sheets_snapshot.py
```

For each sheet, record its business purpose, columns, key, date formats, update
owner, and whether a full versioned snapshot is required. Do not assume sheet
names or fields before inspecting them.

#### Attached workbook profile

The four supplied workbooks each contain one visible `Sheet1`. The profile was
performed locally from the attached files; it did not print individual records.
All populated fields in these sheets were non-null.

| Workbook | Rows | Columns and profile observations |
|---|---:|---|
| `courier_shifts_incentives.xlsx` | 3,472 | `shift_id` is unique; 150 couriers across four cities and three vehicle types. Shifts are 4-8 hours (median 6), with no overlapping intervals per courier in the naive workbook timestamps. `base_hourly_rate` ranges 12-16 and `peak_bonus_per_order` 1.5-3.0. |
| `marketing_campaigns_promos.xlsx` | 5 | Unique campaign IDs and promo codes; 3 percentage and 2 fixed-amount promotions. Discount values range 5-15; minimum subtotal is 12 for all. Two campaigns target all cities, two Lisbon, and one Coimbra. All campaigns share the same start and end dates (2026-09-26 and 2026-11-16). |
| `restuarant_commission_contracts.xlsx` | 240 | Unique contract IDs and 120 restaurant IDs, with two contracts per restaurant. Commission values range 12.5-28.0; onboarding fees range 0-150. Effective intervals have no detected overlaps or gaps when `effective_to` is treated as inclusive; an end date of 2099-12-31 appears to be an open-ended sentinel. |
| `support_refunds_disputes.xlsx` | 662 | Unique ticket IDs and order IDs; four reason categories and two statuses (`approved`, `pending`). Refund amounts are positive and range 2.79-176.76. Amount totals are 13,592.46 approved and 13,540.63 pending (27,133.09 combined). `created_at` extends through 2026-11-01. |

The support workbook's `order_id` has a formatting inconsistency: 220 of 662
values have a leading `#` and uppercase letters. Removing one optional leading
`#` and normalizing case produces valid UUIDs with no duplicate canonical IDs.
Preserve the raw value, apply this normalization only in staging, and test the
resulting IDs against PostgreSQL. Treat these findings as a profile of the
supplied snapshots, not proof the Google Sheets API source is unchanged.

#### Build the local staging layer

The local staging implementation in `src/cdebite/transform/local_staging.py`
projects the private raw snapshots into 12 standardized Parquet tables under
`~/.local/share/cdebite/staged`. It retains raw identifiers alongside
normalized values, excludes selected direct contact/address fields, records
source lineage, and writes private manifests and a quality report. It does not
modify the raw snapshots or require an S3 bucket.

Run it from the repository root:

```bash
PYTHONPATH=src python -m cdebite.transform.local_staging
```

The successful local run produced:

| Staging table | Rows |
|---|---:|
| `stg_couriers` | 150 |
| `stg_order_items` | 38,754 |
| `stg_orders` | 15,500 |
| `stg_payments` | 17,327 |
| `stg_restaurants` | 120 |
| `stg_users` | 2,000 |
| `stg_app_events` | 77,490 |
| `stg_driver_gps_pings` | 80,073 |
| `stg_courier_shifts` | 3,472 |
| `stg_marketing_campaigns` | 5 |
| `stg_restaurant_contracts` | 240 |
| `stg_support_refunds` | 662 |

All 62 quality checks passed without errors. The report retains two expected
observations: eight shift end times fall in Lisbon's repeated DST hour and
therefore have no guessed UTC value, and 832 repeated GPS ping IDs are
preserved rather than deduplicated. Confirm the timezone and duplicate-ping
handling with the data owner before using these fields for operational metrics.
The output directory and manifests are mode `700` and `600`, respectively.

#### Build a local finance prototype

The local finance prototype reads the standardized Parquet tables and writes
two outputs under `~/.local/share/cdebite/marts/finance`:

- `fct_order_contribution`: one row per order. Commission uses the effective
  contract on the order's Europe/Lisbon placed date; approved refunds are
  modeled separately from pending exposure; the observed discount is treated
  as CDEBite-funded only as a provisional assumption. Delivery fees remain
  separate. The model exposes contribution before courier bonuses and after a
  per-order bonus only where exactly one shift matches the delivery timestamp.
  Allocated shift base pay and payment-processing fees are excluded.
- `fct_payment_attempts`: one row per payment attempt, retaining its source
  amount and currency. Attempt amounts are not summed or treated as revenue.

Run it from the repository root:

```bash
PYTHONPATH=src python -m cdebite.transform.local_finance
```

The local run passed all 13 quality checks without errors. Each of the 15,500
orders matched one effective restaurant contract and had at least one payment
attempt; all 17,327 payment attempts remain at attempt grain. Of 12,402
delivered orders, 2,343 matched exactly one courier shift, while 10,059 did
not. For those unmatched deliveries, post-bonus contribution is left null
rather than assuming a zero bonus. Review shift coverage and matching rules
before interpreting that field. These are local prototype results, not
confirmed accounting policy or a fully-loaded profit measure.

#### Investigation of unmatched delivered orders

The local aggregate investigation found no missing delivery timestamps or
courier IDs. All 150 couriers with delivered orders also have shift rows. The
3,472 recorded shifts span October 1-31 by shift start date, with 112 shifts
starting each October day. Of these shifts, 3,464 have both UTC boundaries
and a median duration of 6 hours; eight have an ambiguous DST end time.
Deliveries span October 1 through November 1, and 19 occurred on November 1
when no shift started that day.

Of the 10,059 delivered orders without a shift match for their assigned
courier, 9,472 fall between that courier's first and last scheduled shift but
between individual shift intervals; 326 precede the courier's first recorded
shift and 261 follow the last. In Lisbon local hours 03:00-07:59, 2,573
delivered orders occurred while no courier shift was active. A timestamp-only
match to any courier's shift covered 9,784 orders, but that is not a valid
substitute for matching the order's assigned courier.

Timezone handling is unlikely to explain the low match rate: interpreting
naive shift values as UTC or shifting the converted intervals by one hour
produced fewer matches than the Europe/Lisbon conversion. Using pickup time
instead of delivery time also did not increase same-courier matches.

GPS provides further evidence that most unmatched rows are real delivery
events rather than a bad order timestamp or courier key: 10,046 of the 10,059
unmatched orders have a same-order, same-courier GPS ping within 15 minutes
of `delivered_at`; 10,041 have a ping at the exact timestamp. This indicates
that the shift sheet may represent planned rather than actual working
intervals, or may not cover all shifts. Do not assign a bonus to another
courier or infer zero bonus. Confirm the shift data's meaning and completeness
with its owner; keep post-bonus contribution unset where a unique shift does
not match until that rule is clarified.

#### Build a local operations mart

The local operations implementation reads staged orders, restaurant attributes,
and GPS telemetry. It writes a one-row-per-order `fct_delivery_lifecycle` and
an `agg_delivery_performance_daily` grouped by Lisbon order date, restaurant
city, and restaurant cuisine:

```bash
PYTHONPATH=src python -m cdebite.transform.local_operations
```

The local run produced 15,500 lifecycle rows and 868 daily groups. All 14
quality checks passed without errors; the sole warning is that 8 delivered
orders have no same-order, same-courier GPS ping. Across timestamps available
in the source, median/p90 durations were 5/8 minutes from order placement to
preparing, 18/28 minutes from preparing to pickup, 25/37 minutes from pickup
to delivery, and 48/64 minutes end to end. Cancelled orders numbered 1,098;
their median/p90 placement-to-cancellation interval was 13/19 minutes.

These are descriptive intervals, not an SLA or service-level claim.
Preparing-to-pickup can include courier waiting and must not be presented as
pure kitchen preparation time. The daily city dimension is the restaurant's
city, not a customer's delivery location. GPS duplicates remain untouched in
the raw layer; the fact reports both raw ping-row and distinct ping-ID counts
for diagnostics and does not infer restaurant arrival without geofences.

#### Build a local marketing prototype

The local marketing prototype follows the agreed definitions: use the
source `session_id`, restrict stage coverage to sessions with an
`order_placed` event, and use the five observed event names in their observed
order. It creates aggregate-only outputs under
`~/.local/share/cdebite/marts/marketing`:

- `agg_marketing_session_stage_coverage_daily`: counts stage presence and
  complete ordered sequences by Lisbon order date. It reports completeness
  within order-producing sessions, not conversion rates or unbiased
  drop-off.
- `agg_marketing_promo_code_usage_daily`: descriptive daily code usage and
  links to campaign codes and source orders. It does not test campaign
  eligibility or estimate attribution, incremental lift, or discount funding.

Run it from the repository root:

```bash
PYTHONPATH=src python -m cdebite.transform.local_marketing
```

The local run produced 31 daily stage groups and 186 daily promo-code groups.
All 17 quality checks passed without errors; the warning records five
order-producing sessions with incomplete event sequences. Of 15,500 ordered
sessions, 15,495 contain all five events in order. There are no
non-order-producing sessions in this extract, so it cannot estimate
app-to-order conversion. Of the orders, 4,283 have a promo code, spanning all
five campaign codes; event codes agree with checkout/order records and resolve
to the campaign-code list. This validates linkage only, not campaign
performance.

### 4.5 Write source and metric definitions

Create or maintain a data dictionary and source inventory in `docs/`. Until
the business confirms the questions below, use the following explicitly
provisional assumptions for initial models. Keep raw values unchanged, label
assumption-dependent metrics, and make the rules easy to revise.

#### Working assumptions (not confirmed business facts)

- Treat monetary amounts and rates in the workbooks and order data as EUR;
  treat commission and percentage-discount values such as `12.5` and `15` as
  percentage points, not fractions. Preserve source units in staging.
- Interpret naive shift timestamps as Europe/Lisbon local time, convert them
  to UTC with daylight-saving rules, and retain the original local values.
  Flag ambiguous or nonexistent local times rather than silently guessing.
- Treat campaign and commission `effective_to` dates as inclusive. Select a
  commission contract using the order's `placed_at` date in Europe/Lisbon.
  Treat `2099-12-31` as an open-ended sentinel.
- Match promo codes after trimming whitespace and case-folding. Treat campaign
  start/end dates as inclusive, `ALL` as any city, and the minimum subtotal as
  a pre-discount threshold. Use `orders.discount_amount` as the observed
  discount; do not recompute or double-count it from campaign terms.
- Assume CDEBite funds the full order discount until a funding split is
  supplied. Show the observed discount separately so this assumption can be
  changed without rewriting source facts.
- Treat `approved` support amounts as modeled refund cost and `pending` amounts
  as exposure only. The sheet does not prove that an approved amount was paid,
  so label it as approved support refund, not settled cash. Treat these records
  as refunds, not chargebacks, unless a dispute source confirms otherwise.
- Treat commission as a percentage of `subtotal_amount` before discount, and
  include only `delivered` orders in the initial realized contribution view.
  Expose other order statuses separately; exclude cancelled orders from that
  view.
- Treat `payments` as payment attempts, not revenue. Do not sum retries or
  infer settlement from a successful status alone. Use successful attempts for
  reconciliation, and keep order value, payment amounts, and revenue as
  separate measures.
- Treat `delivery_fee` as a separately reported customer charge, not platform
  revenue, until the retained share is confirmed. Keep restaurant onboarding
  fees separate from order contribution until their accounting treatment is
  known. Payment-processing fees are unavailable, so do not imply a
  fully-loaded profit figure.
- Calculate courier base pay as hourly rate times shift duration and the
  per-order bonus for completed deliveries matched by courier and delivery
  time within a shift. Keep base shift pay at shift grain initially rather
  than inventing an order allocation. Report order contribution before
  allocated base shift pay and payment fees, subtracting matched per-order
  bonuses and exposing them as a separate cost component.
- With no promised delivery timestamp/SLA, report delivery-duration
  distributions rather than an on-time rate. Profile event names and
  properties before setting funnel stages, attribution, or sessionization.

Before calling the models final, confirm currencies/units, commission base and
eligibility, discount funding, refund settlement, delivery-fee retention,
onboarding-fee treatment, courier cost allocation, payment fees, any delivery
SLA, and the event taxonomy. Also test support order IDs, restaurant contract
coverage, courier IDs, and promo-code usage across sources using aggregate
reconciliation outputs; do not expose PII or provider transaction references.

`picked_up_at - preparing_at` is not necessarily kitchen preparation time; it
can include courier waiting. Without a promised delivery timestamp, report
delivery-duration distributions rather than asserting an on-time rate.

## 5. Phase 2 - Create the project structure

Create the initial directories from the repository root:

```bash
mkdir -p dags \
  src/cdebite/ingestion/postgres \
  src/cdebite/ingestion/s3 \
  src/cdebite/ingestion/google_sheets \
  src/cdebite/common \
  dbt/models/staging \
  dbt/models/intermediate \
  dbt/models/marts/finance \
  dbt/models/marts/operations \
  dbt/models/marts/marketing \
  dbt/tests \
  terraform/bootstrap \
  terraform/platform \
  tests/unit \
  tests/integration \
  docs \
  .github/workflows
```

Current repository layout:

```text
.
├── dags/
├── src/cdebite/
│   ├── common/
│   └── ingestion/
├── dbt/
│   ├── models/{staging,intermediate,marts}/
│   └── tests/
├── terraform/
│   ├── bootstrap/state/
│   └── platform/{storage,warehouse}/
├── tests/{unit,integration}/
├── docs/{CDEBite_Management_Briefing.pptx,PROJECT_WALKTHROUGH.md}
├── .github/workflows/ci.yml
├── Dockerfile
├── Dockerfile.redshift-runner
├── docker-compose.yaml
├── requirements.txt
├── .env.example
├── .gitignore
├── project_brief.md
├── IMPLEMENTATION_GUIDE.md
└── README.md
```

Initialize Python development tooling:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
```

Add pinned, compatible dependencies to `requirements.txt` before installing
them. Include only required PostgreSQL, AWS, Google Sheets, Parquet, Airflow,
dbt-Redshift, linting, and testing packages. Then run:

```bash
python -m pip install -r requirements.txt
```

Add `.venv/`, `.env`, service-account files, Terraform state, caches, and local
Airflow logs to `.gitignore`. Commit only `.env.example` with variable names and
non-secret example values.

## 6. Phase 3 - Provision AWS infrastructure with Terraform

The three Terraform modules are implemented and use the remote, encrypted,
versioned S3 state bucket with native S3 lockfiles:

| Module | Responsibility |
| --- | --- |
| `terraform/bootstrap/state` | Terraform state bucket and its security controls. |
| `terraform/platform/storage` | Project-owned raw S3 bucket and restricted snapshot-writer role. |
| `terraform/platform/warehouse` | Private Redshift Serverless, ECR, Fargate runner, logging, IAM, OIDC publishing role, and compute limit. |

Infrastructure belongs to the project AWS account accessed through `cdebite`;
`cdebite-project` is used for source reads. Verify the account before running
Terraform. The state backend is already configured, so do not repeat the
initial bootstrap/migration procedure when working on this deployed stack.

For review-only validation and planning:

```bash
AWS_PROFILE=cdebite aws sts get-caller-identity
terraform fmt -check -recursive terraform
AWS_PROFILE=cdebite terraform -chdir=terraform/platform/warehouse init -input=false
AWS_PROFILE=cdebite terraform -chdir=terraform/platform/warehouse validate
AWS_PROFILE=cdebite terraform -chdir=terraform/platform/warehouse plan
```

Always review the plan before applying. The active stack uses a private Redshift
workgroup, a 100 RPU-hour monthly deactivation limit, repository-scoped ECR
permissions, and separate runtime roles. Do not copy secret values into
Terraform variables, logs, or documentation. Avoid `terraform destroy`; follow
the cost/cleanup section and preserve remote state and data.

The `platform/storage` and `platform/warehouse` state backends are remote. The
project raw bucket is separate from the source bucket. Its writer role allows
publishing only to approved prefixes and does not allow object deletion. The
warehouse module's GitHub OIDC provider and ECR-publishing role are described
in `terraform/README.md` and the root README.

## 7. Phase 4 - Build the raw ingestion layer

The current extractors write private local snapshots, not a complete bronze
archive in project S3. Their default paths are:

```text
~/.local/share/cdebite/raw/postgres/<table>/
~/.local/share/cdebite/raw/s3/<dataset>/
~/.local/share/cdebite/raw/sheets/<tracker>/
~/.local/share/cdebite/staged/<staging-table>/
```

The PostgreSQL connector takes full snapshots of six allowlisted tables and
skips writing a new version when content is unchanged. The S3 copier is
read-only, limited to `cdebite/app_events/` and
`cdebite/driver_gps_pings/`, preserves original Parquet bytes, and writes a
local metadata manifest with object attributes and local SHA-256. The Sheets
connector takes snapshots of the four configured spreadsheets and likewise
tracks unchanged content. Snapshot counts and timestamps describe a particular
run; they are not a freshness SLA.

Project S3 is written only through explicit publication branches. Local source
snapshot publication writes under the restricted `snapshots/` prefix. The
Redshift path publishes standardized tables and manifests under
`warehouse/staging/current/<table>/`; the Fargate runner loads those files into
Redshift's `raw_stage` schema. Source S3 objects are never rewritten by these
operations.

Future production ingestion work includes incremental PostgreSQL cursors after
confirming `updated_at` and delete semantics, rolling lookback for late S3
partitions, and a quarantine/recovery policy. ETags are not assumed to be
content hashes for every S3 object. Continue to retain payment-attempt grain,
record run/source/count metadata, and keep sensitive row values out of logs.

Run the implemented connector and transform tests during development:

```bash
pytest tests/unit
ruff check .
```

## 8. Phase 5 - Load and model data in Redshift

The optional Redshift implementation uses two schemas:

- `raw_stage`: the twelve standardized Parquet tables copied from the exact
  `warehouse/staging/current/` prefix.
- `analytics`: the dbt staging/intermediate/mart relations.

`src/cdebite/warehouse/redshift_staging.py` reads and validates each manifest,
checks that all expected data objects exist, maps supported DuckDB types to
Redshift types, checks table schemas, deletes the prior staged contents, and
uses the scoped Redshift COPY role to reload the tables transactionally. A
restricted IAM database user/role is bootstrapped through the Data API; the
Fargate task uses temporary IAM database authentication, not a stored
password. Keep the staging prefix precise and the publisher idempotent so the
same local snapshot can safely be retried.

The dbt project has 18 models, 15 data tests, and 12 source definitions in the
verified build. Important fact grains are one row per order for contribution
and delivery lifecycle, and one row per payment attempt for payments. Daily
rollups cover delivery performance, promo-code usage, and observed session
stage coverage. Child-grain facts are aggregated before joining to order grain
to avoid fanout. Detailed GPS/event records are not all copied into the
warehouse as separate analytical facts.

Use the local target by default:

```bash
PYTHONPATH=src .venv/bin/dbt build --project-dir dbt --profiles-dir dbt
```

The optional Fargate runner invokes dbt with the Redshift target after loading
the staged tables. The Redshift percentile aggregate uses separate grouped
CTEs because the engine requires ordered-set aggregates in one SELECT to share
the same sort expression. Avoid passwords in dbt profiles or task definitions;
connection details are injected through runtime environment and IAM.

```bash
dbt debug
dbt deps
dbt parse
dbt build
dbt docs generate
```

During development, select a small model or source subset with `--select` and a
development target. Run the full `dbt build` only after connection and targeted
models work.

## 9. Phase 6 - Define business logic and quality checks

### Finance

Keep gross order value, amounts charged, commission revenue, delivery revenue,
discounts, courier costs, payment fees, and refunds as distinct measures. Use
the working assumptions in section 4.5 only for a clearly labeled provisional
contribution view; do not describe it as fully-loaded profit. Confirm who
funds each discount and how successful, reversed, partial, and duplicate
payments are reconciled. Do not count failed attempts as revenue or hard-code
provisional assumptions as permanent source-quality rules.

### Operations

Calculate lifecycle intervals only where timestamps support the definition.
Investigate GPS accuracy, duplicate pings, impossible speeds, and
`ping_timestamp` versus `received_at`. Label any restaurant-arrival estimate
derived from GPS proximity as an estimate.

### Marketing

Profile `event_name` and nested event properties before defining funnel stages.
Specify sessionization, attribution, and repeat-order windows. Treat example
conversion rates as hypothetical until computed from CDEBite data.

### Implemented tests and remaining quality work

The unit suite covers PostgreSQL/S3/Sheets snapshots, S3 publication, local
staging and finance/operations/marketing transformations, dbt SQL compatibility,
Redshift staging/access helpers, and DAG configuration. The dbt project also
tests model grain and key expectations. Run the current unit suite with:

```bash
.venv/bin/pytest -q tests/unit
```

Future tests should be added when business rules are approved, especially for
financial reconciliation, incremental watermarks/deletes, late-arriving data,
and production alert delivery. Do not make an unapproved business assumption a
hard pipeline failure. The current DAG exposes failures in Airflow task/run
state; a production notification route is not yet implemented.

## 10. Phase 7 - Orchestrate with Airflow

The implemented DAG is `dags/cdebite_local_dbt.py`. Its branch sequence is:

```text
choose_source_path
  -> extract_postgres + copy_s3 + extract_google_sheets
     OR reuse_existing_snapshots
  -> source_snapshots_ready
  -> publish_project_raw_snapshots OR skip_project_raw_publish
  -> build_local_staging -> dbt_build_and_test
  -> publish_warehouse_staging -> bootstrap_redshift_access
     -> run_redshift_fargate_task
     OR skip_redshift_warehouse
```

The three run parameters default to false: `refresh_sources`,
`publish_raw_snapshots`, and `run_redshift`. Source extraction tasks can retry;
the Redshift bootstrap and Fargate task deliberately do not retry automatically
because they may create or reload warehouse objects. `max_active_runs=1`
prevents concurrent runs. A staging quality error prevents dbt from running.
The DAG is manually triggered; it does not have a production schedule or
notification integration.

Start the local Airflow service with:

```bash
AIRFLOW_UID="$(id -u)" docker compose up --build -d
docker compose ps
docker compose logs --tail=100 airflow
```

The local UI is at `http://localhost:8080`; retrieve its generated password
using the command in the root README. Stop services without deleting persisted
state with `docker compose down` (do not add `-v` unless intentionally deleting
volumes).

## 11. Phase 8 - Containerize and publish

There are two images because Airflow's dependency set and the Redshift/dbt
runner have different runtime requirements:

- `Dockerfile` builds the local Airflow environment and a separate dbt virtual
  environment.
- `Dockerfile.redshift-runner` builds the one-shot Fargate runner with the dbt
  project and Redshift loader.

GitHub Actions runs formatting, Terraform validation, lint, unit tests, dbt
parse, and both Docker builds on pull requests. After validation succeeds on a
push to `main`, `publish-runner` assumes the AWS publisher role using GitHub
OIDC and pushes the Redshift runner with the commit SHA and `latest` tags.
The role trust uses the repository's immutable GitHub subject and is limited to
`main`; ECR upload/read permissions are restricted to the runner repository.
This workflow publishes an image only. It does not apply Terraform or deploy a
hosted Airflow service.

GitHub repository variables `AWS_ECR_PUBLISH_ROLE_ARN` and `ECR_REPOSITORY`
are populated from Terraform outputs. Do not configure long-lived AWS access
keys as GitHub secrets.

## 12. Phase 9 - End-to-end verification

The local prototype can be rebuilt and quality-checked end to end using the
private raw snapshots:

```bash
PYTHONPATH=src python -m cdebite.transform.local_pipeline
```

The runner rebuilds staging first and stops before the marts if staging has
quality errors. It then builds finance, operations, and marketing independently;
warnings do not stop the run, but any mart error makes the overall command fail.
The aggregate run record is written to
`~/.local/share/cdebite/marts/pipeline/local_pipeline_report.json`. Paths can be
overridden with `--raw-root`, `--staging-dir`, and `--marts-dir`. Re-running
replaces the generated Parquet and reports at the same paths; it does not modify
the raw snapshots or create AWS resources.

The dbt models in `dbt/` read the standardized Parquet snapshots through
DuckDB, so the model logic and tests can be exercised locally without
Redshift. From the repository root, run:

```bash
PYTHONPATH=src .venv/bin/dbt build \
  --project-dir dbt \
  --profiles-dir dbt
```

The local Airflow DAG is `dags/cdebite_local_dbt.py`. Its
`refresh_sources` run parameter defaults to `false`, reusing the existing local
snapshots. Set it to `true` in the manual DAG run configuration to invoke the
PostgreSQL, S3, and four Sheets snapshot extractors before staging. Configure
the AWS profile, SSM parameter, Google service-account key, and spreadsheet IDs
outside the repository before enabling that path. AWS and Google credential
mounts are read-only; source extractors read from source systems and write
versioned/private snapshots locally. Staging quality errors prevent dbt from
running, and task failures remain visible in Airflow. The DAG itself does not
provision infrastructure.

Install the requirements before using dbt or Airflow. `CDEBITE_STAGING_DIR`
can override the default standardized snapshot path, and
`CDEBITE_DUCKDB_PATH` can be set to a persistent local DuckDB database path;
the default is an in-memory database.

Verified on 2026-12-21:

1. A source-refresh run completed for PostgreSQL, S3, and all four Sheets; all
  existing local snapshots were unchanged. Local staging quality checks and
  dbt build/tests succeeded. Raw publication and Redshift were disabled in
  that run.
2. A separate Redshift/Fargate run loaded the 12 staged tables and completed
  dbt with 33 passed, 0 warnings, 0 errors, and 0 skips.
3. Aggregate DuckDB/Redshift checks matched for order/payment/delivery row
  counts and distinct keys, finance totals, payment status counts, and daily
  duplicate-grain counts. This was an aggregate reconciliation, not a row-level
  checksum.
4. GitHub Actions validation and the OIDC ECR publish job succeeded on `main`;
  both the merge SHA and `latest` tags were verified in ECR.

These are dated snapshot results, not freshness SLAs. No incremental-watermark,
late-arrival backfill, production alert, or ongoing-cost study is claimed.

## 13. Phase 10 - Documentation and presentation

The root `README.md` now documents:

- Business context and architecture diagram.
- Tool choices and trade-offs.
- Project structure and source inventory.
- Setup, configuration, local run, optional warehouse run, and testing steps.
- Data products, metric assumptions, limitations, and security/cost controls.

`project_brief.md` preserves the organizer-provided brief. The management deck
is `docs/CDEBite_Management_Briefing.pptx`; the defense walkthrough is
`docs/PROJECT_WALKTHROUGH.md`.

Prepare management slides around the business problems, resulting metrics,
architecture, controls, cost trade-offs, insights, and next steps. Use measured
results only; label uncomputed values and estimates clearly.

## 14. Cost and cleanup checklist

- Set Redshift Serverless usage limits and monitor RPU consumption.
- The current Redshift usage limit is 100 RPU-hours per month at 4 RPUs, which
  deactivates the workgroup at the cap. This limits compute but does not cap
  S3, ECR, CloudWatch, Secrets Manager, network, or Fargate costs.
- Record actual costs before describing the deployment as cost-optimized; the
  workgroup limit is a guardrail, not an observed monthly bill.
- Partition large event data sensibly and avoid excessive small files.
- Use incremental extracts/models and retain only necessary warehouse detail.
- Add S3 lifecycle rules only after retention and recovery requirements are
  agreed.
- Stop local Docker services when not in use. Shut down development cloud
  resources when not needed, while preserving required evidence and data.
- Before removing any cloud resources, inspect a Terraform destroy plan and
  confirm that data, Terraform state, and deliverables are backed up. Never
  delete the state bucket as part of routine cleanup.

## 15. Demonstrated completion and remaining production work

The capstone demonstration has verified source refresh, local quality/dbt,
the optional Redshift/Fargate build, aggregate local/cloud parity, Terraform
managed infrastructure, and main-branch OIDC ECR image publishing. Credentials
are kept outside source control, and the documentation labels observed counts
and provisional measures.

Do not present the prototype as a fully managed production platform. Scheduled
Airflow, production alert routing, incremental source cursors, late-arrival
reprocessing, and business-approved financial/marketing metric definitions
remain productionization work.

## 16. Guide maintenance

This guide is the working implementation reference. As implementation
progresses, update it when:

- A source schema, spreadsheet mapping, or business definition is confirmed.
- Tool, AWS resource, repository, or directory names change.
- A command, environment variable, deployment step, or test procedure changes.
- A known limitation or cost/security trade-off is resolved.

Keep the guide aligned with the actual code and deployment. Remove placeholders
only after the corresponding values and procedures are confirmed; never replace
them with credentials.

For project orientation and technical defense, continue with
`docs/PROJECT_WALKTHROUGH.md`.
