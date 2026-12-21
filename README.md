# BUSINESS SCENARIO

`Client`: CDEBite

`Headquarters`: Lisbon, Portugal

`Engineering Role`: Consulting Data Engineer

`Objective`: Unified Multi-Source Ingestion & Dimensional Analytics Modeling in the On-Demand Food Delivery Domain


Headquartered in Valencia, Spain, `CDEBite` is an on-demand `food delivery platform` that connects customers browsing menus on its mobile and web apps with local restaurants and couriers across Lisbon, Porto, Braga, and Coimbra in Portugal.

As order volume has scaled rapidly, operational data has become fragmented across disconnected tools: transactional records in `Supabase PostgreSQL`, high-frequency clickstream and courier telemetry in `AWS S3 Parquet` partitions, and commercial/operational trackers maintained manually across `four Google Sheets`.

Because these systems evolved independently without unified data modeling or governance, leadership faces `critical blind spots`:

- `Unclear Order Profitability`: Finance and operations cannot accurately calculate net contribution margin per order when payment retries, promotional discounts, changing restaurant commission rates, courier shift and bonus rates, and support refunds live across separate systems and manual sheets.
  
- `Unexplained Delivery Delays`: When deliveries run late, or orders are cancelled, teams cannot determine whether delays stem from restaurant preparation times, courier transit times, shift coverage gaps, or peak-hour congestion across cities and cuisines.
  
- `Unverified Marketing & Funnel Performance`: Marketing lacks visibility into which promotional codes drive repeat orders versus one-time discount usage, as well as where users drop off across the app-to-checkout funnel.
  
- `Data Reliability & Reconciliation Friction`: Manual spreadsheet formatting inconsistencies, duplicate GPS/payment retries, late-arriving event partitions, and changing partner contract terms create reporting discrepancies and slow down cross-functional decisions.


You have been brought in as a `Data Engineer` to design and implement a `Unified Data Platform ` that solves these problems. To solve this problem, you need to build their data platform that combines various technologies.

### Data Sources
The following twelve datasets span CDEBite’s `transactional database`, partitioned event/telemetry Parquet files in `S3`, and four operational `Google Sheets`. Engineers should expect real-world grime: varying timestamps and date formats, nullable fields, duplicate retries, casing/whitespace noise, and late-arriving partitions.

They are as follows:

### 1. Supabase (PostgreSQL Transactional Tables)

- `Description:` Food Delivery Platform transactional database, including tables such as  Users, Order_items etc.
- `Format:` Database Table
- `Data Location:` In a Transactional Postgres Database
  - Database `credentials` located here: [SSM Parameter Store](
  https://eu-central-1.console.aws.amazon.com/systems-manager/parameters/%252Fproduction%252Fsupabase%252Fdatabase%252Fcredentials/description?region=eu-central-1&tab=Table) in AWS

- **Tables**
   - `Users` - user_id (PK), full_name, email, phone_number, city, signup_at, account_status, updated_at
   - `Restaurants` - restaurant_id (PK), restaurant_name, cuisine_type, city, street_address, latitude, longitude, avg_prep_time_mins, is_active, created_at, updated_at
   - `Orders` - order_id (PK), user_id, restaurant_id, courier_id, promo_code, order_status, subtotal_amount, delivery_fee, discount_amount, total_amount, placed_at, preparing_at, picked_up_at, delivered_at, cancelled_at, updated_at
   - `Order_Items` - order_item_id (PK), order_id, item_name, item_category, quantity, unit_price, line_total, created_at
   - `Payments` - payment_id (PK), order_id, payment_method, payment_status, amount, currency, provider_txn_ref, attempt_number, created_at, updated_at
   - `Couriers` - courier_id (PK), full_name, phone_number, city, vehicle_type, created_at

  
### 2. AWS S3 (Partitioned Parquet Event & Telemetry Streams)

- `Description:` Food Delivery Platform Telemetry data tracking delivery driver information, and platform events.
- `Format:` Parquet
- `Data Location:` In an S3 Data Lake on [AWS HERE](https://eu-central-1.console.aws.amazon.com/s3/buckets/cde-capstone-project?region=eu-central-1)
- **Entities**
   - `App_Events` - event_id (PK), session_id, user_id, order_id, restaurant_id, event_name, event_timestamp, ingested_at, promo_code, device_platform, app_version, city, event_properties (nested JSON/struct), year, month, day
   - `Driver_gps_pings` - ping_id (PK), courier_id, order_id, ping_timestamp, received_at, latitude, longitude, speed_kmh, heading_deg, accuracy_m, courier_status, battery_pct, year, month, day


### 3. Google Sheets (4 Operational & Commercial Trackers)

- `Description:` Marketing and Operations google sheets for tracking customer interaction and business performance.
- `Format:` Google Spreadsheet
- `Data Location:` In Spreadsheets [HERE](https://drive.google.com/drive/folders/1-VuHw3Rl40UIm98bS988SdUOSpELzisW?usp=sharing)
- `Frequency:` These are Static Datasets


### Note: 
- To retrieve all Data stored on AWS, use your existing credentials to login and ensure you are in the Frankfurt Region.
  - However, the expectation is that your pipeline must be designed to extract the objects from s3.
  - Full Permissions on s3 and SSM have been given to your user along with permissions to create Access and Secret Key.

#### DO NOT EXPOSE/PUSH THE KEYS ON GITHUB !!!!!!!!!!!.

The Google Sheets Operational & Commercial Tracker Datasets provided above `MUST` be moved to your own `PRIVATE` google sheet account, this will allow you to set up all necessary `CREDENTIALS` like `SERVICE ACCOUNT` to be able to communicate with Google API to be able to programatically extract the data from the spread sheet.


### PROJECT OBJECTIVES
Implement a `Production-Grade` solution that covers the following:
- Data Ingestion (Raw Layer)
  - Develop an extraction layer that reads data from each source.
  - Store raw, unprocessed data in Cloud Object Storage (e.g., S3, GCS, Azure Blob) in Parquet format.
  - Include metadata tracking like the load time.
  - `Pay Attention` to the messy state of the data like
    - Column naming
    - User Emails
    - Many more
   
### Data Storage and Modeling:
Design a suitable `Data Warehouse` of choice like Snowflake, Redshift, BigQuery e.t.c to house these data in a unified and central storage to serve downstream use cases.
Since the output of your work will be consumed by downstream users for Analytics, ML, etc. You `MUST` ensure the data is properly transformed and modeled using dbt for easier consumption and querying.

### Data Cleaning and Enrichment
- Perform data cleaning and standardization on the raw data where necessary.
- Enrich the datasets by performing joins, aggregation, categorization etc. based on your understanding of the datasets and as you deemed necessary.
- Make sure the data is of high quality and can be trusted.

### Orchestration:
- `Apache Airflow` must be used for orchestrating the entire workflow, which includes:
  - Extracting the data from the different data sources and writing to a data lake.
  - Transforming the data to ensure high quality and trust.
  - Modelling the data for easier consumption and high performant querying.
  - Testing and validating the accuracy of the data.
- You must also follow best practices like:
  - Idempotency
  - Incremental processing
  - Implementing retries.
  - Failure notification/alert.
  - Etc.

### Containerization:
For reproducibility across environments,
- You need to package all your code as a Docker image and push the image to a cloud-based container registry (e.g Docker Hub).
- This includes all of your Python code and DAG.

### CI/CD Pipeline:
`Continuous Integration` and `Continuous Deployment` (CI/CD) should be integrated to your Github Repository. It should include:
- `CI` that carries out checks on code linting to ensure code written follows best practices.
- `CD` to carry out the Build and Push of your python code to a Cloud based Container Registry.

### Infrastructure as Code (Terraform):
- All `Cloud Infrastructures` like IAM, Object storage, DB/DW Networking resource provisioning `MUST` be `Terraformed`.
- `Terraform State` File backend managed in the cloud using Object Storage.

### BONUS (NOT MANDATORY)
Derive any insights from the Data Set, and any recommendations on what `CDEBite` can do as a result of the data available.


### SUBMISSION REQUIREMENTS
- A `GitHub Repository` containing a well documented `README` of the entire project. It should contain important information like the:
  - Project overview/background.
  - Project structure.
  - Architecture diagram.
  - Choice of tools and technology.
  - How to set up the project.
  - e.t.c.

A `Power Point` or something similar for presentation of the entire project to the management.
Project submission will close on the `23rd of December, 2026`.

Github link should be submitted via the link [HERE]().

###  PLEASE REACH OUT ON SLACK IF CLARIFICATION NEEDED.

## Local development status

The current cost-conscious prototype uses private local Parquet snapshots and
DuckDB. Its dbt project translates the validated finance, operations, and
marketing marts and includes grain and key tests. The manual Airflow DAG can
either reuse local snapshots or refresh the PostgreSQL, S3, and four Sheets
snapshots first. It can also optionally publish completed snapshots to the
project-owned S3 raw bucket. Both source refresh and S3 publishing are disabled
by default. Staging and dbt run only after the selected source path succeeds,
and a staging quality error prevents dbt from running.

### Latest source-refresh verification

On 2026-12-21, a manual Airflow run refreshed PostgreSQL, source S3, and all four
Google Sheets snapshots with `refresh_sources=true`,
`publish_raw_snapshots=false`, and `run_redshift=false`. All extractors, local
staging quality checks, and the local dbt build/tests succeeded. The supplied
snapshots were unchanged: PostgreSQL contained 2,000 users, 120 restaurants,
150 couriers, 15,500 orders, 38,754 order items, and 17,327 payment attempts;
S3 contained 31 app-events and 31 GPS-pings objects; Sheets contained 3,472
courier shifts, 5 campaigns, 240 restaurant contracts, and 662 support refunds.
No source objects needed downloading. These are observed counts for that run,
not guarantees about future source contents.

From the repository root, run the dbt models and tests with:

```bash
PYTHONPATH=src .venv/bin/dbt build --project-dir dbt --profiles-dir dbt
```

Run the Python unit tests with `.venv/bin/pytest -q tests/unit`.

GitHub Actions runs Terraform formatting and validation, linting, unit tests,
a dbt parse, and a Docker image build for pushes and pull requests. Terraform
validation skips backend initialization, so the workflow does not need AWS
credentials. On pushes to `main`, after validation succeeds, GitHub Actions
uses OIDC to publish the Redshift runner to ECR with both the commit SHA and
`latest` tags. Pull requests only build and validate; the workflow does not
deploy infrastructure. Configure the repository variables
`AWS_ECR_PUBLISH_ROLE_ARN` and `ECR_REPOSITORY` from the Terraform outputs.
dbt parsing does not need private snapshots.

The corresponding DAG is `dags/cdebite_local_dbt.py`. You can run Airflow
locally with Docker Compose (no cloud resources are created):

```bash
AIRFLOW_UID="$(id -u)" docker compose up --build -d
docker compose ps
docker compose logs --tail=100 airflow
```

Retrieve the one-time administrator password with
`docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt`,
then open http://localhost:8080 and sign in as `admin`. Trigger
`cdebite_local_dbt` manually. To refresh sources, set `refresh_sources` to
`true` in the DAG run configuration; otherwise it uses the existing snapshots.
To publish local snapshots, separately set `publish_raw_snapshots` to `true`.
Publishing is idempotent: unchanged files are skipped using their SHA-256
metadata. The default keeps the workflow local-only.

For source refresh, copy `.env.example` to `.env` and set the spreadsheet IDs.
Keep the Google service-account key at
`~/.config/cdebite/sheets-reader.json` with mode `600`; the compose service
mounts that directory read-only. The AWS profile/config in `~/.aws` is mounted
read-only, while only `~/.aws/sso/cache` is writable so AWS SSO tokens can be
refreshed. The profile should have only the required SSM, source S3, and
database access.
Never put credentials in `.env`, the repository, or the container image. The
extractors are read-only against source systems and write versioned/private
snapshots locally.
For publishing, `CDEBITE_RAW_AWS_PROFILE` uses the separate
`cdebite-raw-writer` assume-role profile and `CDEBITE_RAW_S3_BUCKET` selects the
project bucket. The writer role can list, inspect, and write objects only under
the `snapshots/` prefix; it has no delete permission. For hosted Airflow,
replace the local SSO profile chain with a workload identity rather than
mounting developer credentials.
The raw snapshot directory is writable so extractors can create versioned local
snapshots; private staging and DuckDB outputs are persisted under
`~/.local/share/cdebite`. Source credentials and the AWS/Google config mounts
remain read-only. Airflow and dbt run in separate Python environments in the
image to avoid dependency conflicts.
Airflow metadata is persisted under `~/.local/share/cdebite/airflow`. Stop the
local service when done with `docker compose down`; it preserves the local
metadata and data. The default path does not create AWS resources or connect
to Redshift.

## Optional Redshift warehouse run

The local DuckDB target remains the default. The `cdebite_local_dbt` DAG also
supports an explicit Redshift run after the local build: it publishes only the
12 staged Parquet tables and manifests to
`warehouse/staging/current/`, bootstraps the restricted Redshift dbt role using
the Data API, and starts one Fargate task to load the Parquet and run
`dbt build`. The Fargate task uses temporary IAM database credentials; no
database password is stored in the repository or task definition.

The cloud path is opt-in and requires the `platform/warehouse` Terraform
changes to be reviewed and applied, followed by publishing the runner image to
ECR. Do not apply a Terraform plan without reviewing the resources and costs.
Build and push the runner image after the ECR repository exists:

```bash
ECR_REPOSITORY="$(AWS_PROFILE=cdebite terraform -chdir=terraform/platform/warehouse output -raw ecr_repository_url)"
aws ecr get-login-password --region eu-central-1 --profile cdebite \
  | docker login --username AWS --password-stdin "$ECR_REPOSITORY"
docker build -f Dockerfile.redshift-runner -t "$ECR_REPOSITORY:latest" .
docker push "$ECR_REPOSITORY:latest"
```

Copy the warehouse outputs into `.env`: namespace and workgroup name,
database name, `redshift_copy_role_arn`, `ecs_cluster_name`,
`ecs_task_definition_arn`, `dbt_runner_security_group_id`, and subnet IDs
(comma-separated). Set `CDEBITE_WAREHOUSE_AWS_PROFILE` to a profile authorized
for the Redshift Data API/admin secret and ECS `RunTask`; leave
`CDEBITE_RAW_AWS_PROFILE` on the restricted S3 publishing role. Recreate the
Airflow container after changing `.env`:

```bash
docker compose up -d --force-recreate airflow
```

Trigger `cdebite_local_dbt` with `run_redshift` set to `true`. If the parameter
is false or omitted, the normal local-only workflow runs. The Redshift
Serverless monthly compute limit remains in force, and no Fargate task runs
unless explicitly requested. ECR storage, CloudWatch logs, S3 storage, and
other non-compute charges still apply while their resources exist.
The bootstrap grants the restricted `cdebite_dbt` role to the runner's IAM
database user; do not configure dbt's `role` field, because the adapter attempts
an unsupported Redshift `SET ROLE` statement when that field is set.
