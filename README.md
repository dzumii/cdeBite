# CDEBite Data Platform

This project is a cost-conscious, multi-source analytics platform for CDEBite, an on-demand food delivery business. It joins transactional, event, telemetry, and operational data to support finance, delivery operations, and marketing analysis.

**Deliverables:** This current submission includes source ingestion, local snapshots, DuckDB/dbt marts, a manual Airflow DAG, Terraform-managed AWS resources, and GitHub Actions validation plus ECR image publishing.

**Project Brief:** [project_brief.md](project_brief.md)

**Management Presentation:** [docs/CDEBite_Management_Briefing.pptx](docs/CDEBite_Management_Briefing.pptx)

## Business Problem

CDEBite's business data is spread across a transactional PostgreSQL database, partitioned S3 Parquet streams, and four operational Google Sheets. This makes it difficult to reconcile order contribution, explain late deliveries, assess promotion performance, and trust numbers when payment retries, late-arriving files, and changing contract terms are involved.

The platform creates standardized, testable analytics without making cloud compute the default. Local DuckDB is the default development target; Redshift Serverless is available as an explicit end-to-end path.

## Source Inventory

The project brief lists twelve datasets:

| Source | Datasets |
| --- | --- |
| Supabase PostgreSQL | Users, Restaurants, Orders, Order Items, Payments, Couriers |
| Source S3 Parquet | App Events, Driver GPS Pings |
| Google Sheets | Courier Shifts, Marketing Campaigns, Restaurant Contracts, Support Refunds |

## Architecture

```mermaid
flowchart LR
    PG[Supabase PostgreSQL]
    S3SRC[Source S3 Parquet]
    GS[Four Google Sheets]
    PY[Python source extractors]
    RAW[Private local Parquet snapshots]
    AF[Manual Airflow DAG]
    STG[Validated staging Parquet]
    DUCK[DuckDB + dbt local target]
    MARTS[Finance, Operations, Marketing marts]
    S3RAW[Project-owned S3 raw/staging prefixes]
    RS[Private Redshift Serverless]
    ECS[On-demand Fargate dbt runner]
    CI[GitHub Actions CI]
    ECR[ECR runner image]

    PG --> PY
    S3SRC --> PY
    GS --> PY
    PY --> RAW
    RAW --> AF
    AF --> STG
    STG --> DUCK
    DUCK --> MARTS
    AF -. optional publish .-> S3RAW
    S3RAW -. run_redshift=true .-> RS
    RS --> ECS
    ECS --> MARTS
    CI --> ECR
```

Airflow runs the pipeline as a manually triggered DAG in Docker Compose. It reads
PostgreSQL tables, source S3 Parquet, and Google Sheets into private local Parquet
snapshots. By default, it reuses those snapshots rather than contacting every
source again; set `refresh_sources` to `true` when you need current inputs. This
keeps routine development repeatable, limits unnecessary API and database calls,
and avoids making cloud access a prerequisite for local work.

Python staging code then standardizes the snapshots into validated Parquet
tables. If a staging quality check reports an error, the DAG stops before dbt
runs, so broken inputs cannot silently flow into the marts. DuckDB provides an
embedded local SQL engine with no separately managed warehouse, while dbt builds
and tests the same project's staging models and Finance, Operations, and
Marketing marts. This makes the default path inexpensive to run and
straightforward to reproduce on a developer machine.

Two cloud actions are available independently. `publish_raw_snapshots` copies
the local source snapshots to the project's S3 bucket; it does not start a
warehouse job. `run_redshift` instead publishes the validated staged Parquet and
manifests, prepares Redshift access, and starts a one-shot Fargate task. That
task loads the staged tables into Redshift Serverless and runs dbt against the
Redshift target. It runs only after the local build succeeds, so the local
result remains useful on its own and cloud compute is used only when explicitly
requested. Sending standardized staging tables rather than every raw file keeps
the warehouse focused on analytical inputs; detailed GPS and event telemetry
stays in S3 unless a specific analytical need warrants loading it.

## Data Products

| Area | Model(s) | Grain and use |
| --- | --- | --- |
| Finance | `fct_order_contribution` | One row per order; contribution components and reconciliation flags. |
| Finance | `fct_payment_attempts` | One row per payment attempt; preserves retries rather than collapsing them into orders. |
| Operations | `fct_delivery_lifecycle` | One row per order with lifecycle durations and matched courier GPS coverage. |
| Operations | `agg_delivery_performance_daily` | Order date, restaurant city, and cuisine; counts plus median/p90 duration metrics. |
| Marketing | `agg_marketing_promo_code_usage_daily` | Order date and promo/campaign identifiers; source linkage and event coverage. |
| Marketing | `agg_marketing_session_stage_coverage_daily` | Order-placed date; coverage and ordering of observed app stages. |

Financial amounts named `*_assumed` are provisional modeling assumptions, not approved accounting definitions. Contribution before courier bonus is calculated from modeled commission revenue less observed discount and approved refunds. It excludes allocated courier base pay and payment-processing fees.

## Findings

The following are observations from the supplied snapshot and runs on **2026-12-21**, not guarantees about future source contents:

- Source refresh completed for all sources. PostgreSQL snapshots: 2,000 users, 120 restaurants, 150 couriers, 15,500 orders, 38,754 order items, and 17,327 payment attempts. All were unchanged from the prior local snapshots.
- S3 refresh found 31 app-events and 31 GPS-pings objects; no downloads were needed because the local copies matched.
- Sheets contained 3,472 courier shifts, 5 campaigns, 240 restaurant contracts, and 662 support refunds; all snapshots were unchanged.
- Local staging quality checks and local dbt build/tests passed after source refresh.
- The Redshift/Fargate dbt build completed with **33 passed, 0 warnings, 0 errors, 0 skips**.
- Aggregate checks matched between DuckDB and Redshift: 15,500 order facts, 17,327 payment attempts, and 15,500 delivery rows with distinct keys matching row counts.
- Matched finance aggregates: 12,402 delivered orders, EUR 184,760.03 assumed commission, and EUR 150,304.40 contribution before courier bonus over 12,402 calculable orders. Payment attempts: 14,402 successful and 2,925 failed.
- Daily mart grain checks found 0 duplicate groups across 868 delivery, 186 promotion, and 31 session-stage rows.
- GitHub Actions passed on `main`; the Redshift runner was published to ECR with commit and `latest` tags using OIDC.

The parity check compares aggregate counts, distinct keys, totals, and duplicate-grain results; it is not a full row-by-row checksum.

## How to Reproduce Locally

### Prerequisites

- Linux, macOS, or WSL with Python 3.12 and Docker Compose.
- For tests and dbt, an activated `.venv` with the project dependencies installed.
- For source refresh only: access to the source AWS account and SSM parameter, Google Sheets reader credential and spreadsheet IDs, and PostgreSQL connectivity.
- For cloud publishing or Redshift: the appropriate AWS account profiles and already-provisioned resources. Never put access keys or private key content in the repository or `.env`.

### Install and test

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
PYTHONPATH=src .venv/bin/pytest -q tests/unit
PYTHONPATH=src .venv/bin/dbt build --project-dir dbt --profiles-dir dbt
```

Run the standalone local transformation pipeline against the private local snapshots:

```bash
PYTHONPATH=src .venv/bin/python -m cdebite.transform.local_pipeline
```

It rebuilds staging first and stops before marts when staging quality errors occur. Generated reports and marts are written under `~/.local/share/cdebite` by default; raw input snapshots are not modified by the local pipeline.

### Run Airflow locally

Copy the non-secret template, then configure spreadsheet IDs and worksheet names. Keep the Google service-account file at `~/.config/cdebite/sheets-reader.json` with restrictive permissions. Ensure your AWS CLI profiles are configured in `~/.aws`.

```bash
cp .env.example .env
chmod 600 .env
AIRFLOW_UID="$(id -u)" docker compose up --build -d
```

Open [http://localhost:8080](http://localhost:8080). Retrieve the one-time local password with:

```bash
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

Sign in as `admin` and trigger `cdebite_local_dbt` manually. The default configuration reuses existing local snapshots, does not publish to project S3, and does not run Redshift.

To trigger a source refresh from the CLI:

```bash
docker compose exec -T airflow airflow dags trigger cdebite_local_dbt \
  --conf '{"refresh_sources":true,"publish_raw_snapshots":false,"run_redshift":false}'
```

To run the optional Redshift path after the local build, set `run_redshift` to `true` in the DAG run configuration. It uploads staged tables/manifests to the project staging prefix, bootstraps the restricted Redshift dbt role through the Data API, and starts one Fargate task. This can incur AWS charges; the warehouse is configured with a 100 RPU-hour monthly compute limit that deactivates it when reached.

Stop local Airflow without deleting its persisted data:

```bash
docker compose down
```

Do not add `-v` unless you intend to delete local Airflow volumes.

## AWS Accounts and Credentials

The project uses two AWS identities; do not interchange them:

| Profile | Purpose |
| --- | --- |
| `cdebite-project` | Read-only access to the supplied source S3 bucket and approved source resources. |
| `cdebite` | Project account: Terraform, project-owned storage, Redshift, ECR, and ECS/Fargate. |
| `cdebite-raw-writer` | Restricted assume-role for publishing approved local snapshots to project S3. |

The warehouse profile in `.env` should be `cdebite`; source reads use `cdebite-project`. GitHub Actions assumes the ECR publishing role through OIDC; no long-lived AWS keys are stored in GitHub. Hosted Airflow should use workload identity, not a developer SSO cache.

## Repository Map

```text
.
├── dags/cdebite_local_dbt.py          # Manual local/source/cloud DAG
├── src/cdebite/ingestion/              # PostgreSQL, S3, and Sheets extractors
├── src/cdebite/transform/              # Local staging and finance/ops/marketing builds
├── src/cdebite/warehouse/              # Redshift staging and access bootstrap
├── dbt/models/                         # Staging, intermediate, and mart SQL
├── dbt/tests/                          # dbt grain/key tests
├── tests/unit/                         # Connector, transform, DAG, and warehouse tests
├── terraform/bootstrap/                # Remote state bucket
├── terraform/platform/storage/         # Project-owned raw S3 and writer role
├── terraform/platform/warehouse/       # Redshift Serverless, ECR, ECS, and IAM
├── .github/workflows/ci.yml            # CI and main-branch ECR publishing
├── project_brief.md                    # Organizer-provided project brief
├── IMPLEMENTATION_GUIDE.md             # Operational implementation reference
└── docs/                               # Management deck and learning walkthrough
```

## CI/CD and Infrastructure

GitHub Actions runs Terraform formatting and validation, lint, unit tests, Docker builds, and dbt parsing on pull requests. After a successful validation job on a push to `main`, it assumes the GitHub OIDC publisher role and pushes the Redshift runner to ECR with the commit SHA and `latest` tags. This workflow publishes an image; it does not automatically apply Terraform or deploy Airflow.

The warehouse uses a private Redshift Serverless workgroup in `eu-central-1`, 4 base/max RPUs, and a monthly 100 RPU-hour usage limit with deactivation at the cap. The ECR publisher role is restricted to the repository's immutable GitHub subject on `main` and the runner repository. Review AWS costs before running cloud workflows; S3, ECR, CloudWatch, Secrets Manager, Redshift storage, and Fargate may incur charges.

## Known Limitations and Next Steps

- Finance contribution is provisional; confirm contract timing, discount ownership, refunds, courier base pay, and payment-processing fee definitions with business owners.
- The app-event sample contains ordered sessions but no non-converting sessions, so it cannot support overall conversion or unbiased funnel drop-off rates.
- Promo-code linkage demonstrates source consistency, not campaign attribution or incremental lift.
- The current Airflow DAG is manually triggered and local-first. Production scheduling, alerting, incremental source cursors, late-arrival backfills, and recovery procedures remain future work.
- The observed dataset counts describe a supplied snapshot, not an always-current source.

