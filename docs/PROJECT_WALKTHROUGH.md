# CDEBite Project Walkthrough

This document is a learning and presentation companion to the codebase. It explains the project in the order the engineering decisions were made, why those decisions were chosen, what was verified, and where the evidence lives. Read it alongside the [project brief](../project_brief.md), [README](../README.md), and [implementation guide](../IMPLEMENTATION_GUIDE.md).

## 1. Start with the problem

CDEBite has data in three operational environments:

- Supabase PostgreSQL contains customers, restaurants, orders, items, payments, and couriers.
- S3 contains partitioned app-event and courier-GPS Parquet files.
- Four Google Sheets contain courier shifts, campaigns, restaurant contracts, and support refunds.

The business questions cross these boundaries. A delivery's contribution depends on the order, restaurant contract, discount, refund, payment outcomes, and possibly a courier bonus. A delay analysis needs order lifecycle timestamps and courier telemetry. Promotion analysis needs consistent promo codes across campaign sheets, events, and orders.

The source brief says "eleven entities" but actually lists six PostgreSQL tables, two S3 datasets, and four Sheets: twelve datasets. This project uses the listed twelve. The source brief also contains conflicting headquarters wording; its opening metadata says Lisbon while the narrative says Valencia and describes Lisbon, Porto, Braga, and Coimbra as operating cities. The model work focuses on the supplied data and operating markets rather than assuming this ambiguity changes the analytics.

## 2. Profile before modeling

Profiling established the data grains and real source behavior before metric SQL was written.

- PostgreSQL snapshots had 15,500 orders, 38,754 order items, and 17,327 payment attempts. Primary keys were unique in the checked snapshot. Payment attempts are a separate grain because a single order can have retries.
- October 2026 app events contained 77,490 rows across 31 daily objects. The observed event names were `app_opened`, `restaurant_viewed`, `item_added`, `checkout_started`, and `order_placed`.
- The observed event sessions all contained an `order_placed` event. Therefore, this extract does not contain non-converting sessions and cannot establish overall conversion or unbiased funnel drop-off.
- October GPS data contained 80,073 rows in the profiled snapshot. The profile found 832 repeated `ping_id` occurrences with otherwise consistent event details and differing receipt times. This supports a duplicate-delivery hypothesis, but does not prove its cause; preserve raw rows and document downstream deduplication.
- Source S3 partition dates and object modification dates differed by weeks. Row-level timestamps were close to ingestion timestamps. This suggests a backfill or late landing pattern and is why object metadata and source timestamps should not be conflated.

Detailed source observations and the aggregate SQL used for profiling are recorded in [IMPLEMENTATION_GUIDE.md](../IMPLEMENTATION_GUIDE.md). These are observations of the supplied snapshot, not permanent source guarantees.

## 3. Choose an architecture that can be exercised cheaply

The project uses a local-first architecture:

```text
PostgreSQL / source S3 / Google Sheets
                 |
          Python extractors
                 |
  private local Parquet snapshots
                 |
   Airflow -> staging + quality checks
                 |
       DuckDB + dbt local marts
                 |
     Finance / Operations / Marketing
```

There is an optional cloud extension:

```text
staged Parquet + manifests
            |
     project-owned S3
            |
 Redshift COPY into raw_stage
            |
  Fargate runner -> dbt build
            |
      Redshift analytics marts
```

DuckDB makes transformations and tests inexpensive to iterate on without keeping a warehouse active. Redshift was selected for the cloud demonstration because the project is already AWS-based and the supplied data lands in S3. Only staged Parquet is loaded for the demo; detailed telemetry stays in S3 unless an analytical use case warrants loading it.

Airflow is manually triggered in this capstone prototype. `refresh_sources`, `publish_raw_snapshots`, and `run_redshift` default to false. The DAG makes the high-cost or externally mutating paths explicit rather than running them on every local development cycle.

## 4. Ingest without changing the source data

The Python source adapters are in `src/cdebite/ingestion/`:

1. `postgres/snapshot.py` retrieves the approved PostgreSQL credentials from SSM in memory, reads an allowlisted set of tables, and writes private Parquet snapshots.
2. `s3/source_copy.py` copies only `cdebite/app_events/` and `cdebite/driver_gps_pings/`. It preserves the original Parquet bytes and records object metadata and a local SHA-256 manifest. Matching objects are reused instead of downloaded again.
3. `google_sheets/snapshot.py` reads the four configured spreadsheets using the read-only Google service account and writes private local snapshots.

Snapshots are versioned locally; unchanged content is detected and not redundantly rewritten. The source extractors are read-only against the source systems. The project raw publisher is a separate opt-in role and operation.

Two AWS accounts are intentionally separated:

- `cdebite-project` reads approved source data and source-side parameters.
- `cdebite` owns Terraform-managed project infrastructure, Redshift, ECR, and ECS/Fargate.
- `cdebite-raw-writer` is an assume-role profile for narrowly scoped project-bucket publishing.

This split limits accidental writes to source systems and keeps project resource creation in the project account. Never place credentials or private keys in the repository or this walkthrough.

## 5. Standardize and stop on quality failures

`src/cdebite/transform/local_staging.py` reads the raw snapshots with DuckDB and writes the twelve standardized staging tables. Examples of standardization include trimming and lowercasing identifiers, normalizing statuses and promo codes, parsing local courier-shift times into UTC, and preserving flags for ambiguous/nonexistent daylight-saving times.

Quality checks are evaluated before mart builds. When staging has errors, the pipeline stops rather than publishing a mart built from invalid inputs. The local pipeline runner writes a private JSON report under `~/.local/share/cdebite/marts/pipeline/`.

Use these commands from the repository root:

```bash
PYTHONPATH=src .venv/bin/python -m cdebite.transform.local_pipeline
PYTHONPATH=src .venv/bin/dbt build --project-dir dbt --profiles-dir dbt
.venv/bin/pytest -q tests/unit
```

The local pipeline builds staging plus the Python finance, operations, and marketing outputs. The dbt command exercises the dbt models against DuckDB. These are related but separate checks.

## 6. Keep fact grains explicit

The marts live under `dbt/models/marts/` and mirror the questions:

- `finance/fct_order_contribution.sql`: one row per order. Child records such as refunds, payments, contract matches, and shifts are aggregated before joining to avoid fanout.
- `finance/fct_payment_attempts.sql`: one row per payment attempt, retaining retries and attempt statuses.
- `operations/fct_delivery_lifecycle.sql`: one row per order, with lifecycle durations and matched GPS coverage.
- `operations/agg_delivery_performance_daily.sql`: daily city/cuisine counts and median/p90 durations.
- Marketing daily models report promo linkage and observed stage coverage.

The date and code normalization macros are shared where possible between DuckDB and Redshift. One Redshift compatibility issue required calculating percentile pairs in separate grouped CTEs: Redshift requires ordered-set aggregates in one SELECT to share the same sort expression. This preserves metric definitions while making the SQL executable in both targets.

## 7. Make financial assumptions defendable

The order-contribution mart intentionally distinguishes observed source amounts from assumed or derived measures. A simplified form of the current provisional calculation is:

```text
assumed commission revenue
- observed discount amount
- approved refund amount
= contribution before courier bonus (assumed)

contribution before courier bonus
- matched per-order courier bonus (assumed)
= contribution after matched bonus (assumed)
```

The calculation is only populated when required joins and inputs are unambiguous. It does not allocate courier shift base pay or payment-processing fees. Contract history and effective-date matching determine the commission rate; multiple or missing contract matches are surfaced rather than silently selecting a value.

In the verified snapshot, Redshift and DuckDB both reported EUR 184,760.03 assumed commission and EUR 150,304.40 contribution before courier bonus across 12,402 calculable delivered orders. These figures are engineering reconciliation evidence, not audited financial statements. A business owner must approve currency, funding, allocation, and refund rules before using the measure for accounting or compensation decisions.

## 8. Orchestrate with explicit switches

The DAG is `dags/cdebite_local_dbt.py`. Its normal path:

1. Reuses local snapshots unless `refresh_sources=true`.
2. Optionally publishes raw snapshots only when `publish_raw_snapshots=true`.
3. Builds staging and stops on quality errors.
4. Runs the local dbt build/tests.
5. Enters the cloud branch only when `run_redshift=true`.

A verified source-refresh run used:

```json
{"refresh_sources": true, "publish_raw_snapshots": false, "run_redshift": false}
```

All PostgreSQL, S3, and Sheets extractor tasks succeeded; staging and local dbt passed. The snapshots were unchanged. This demonstrated connectivity and idempotent reuse without publishing data or starting Redshift.

A separate verified cloud run used `run_redshift=true`. It published staged Parquet/manifests, bootstrapped a restricted Redshift role through the Data API, loaded tables with `COPY`, and ran dbt in an on-demand Fargate task. dbt reported 33 passed, 0 warnings, 0 errors, and 0 skips.

## 9. Secure and control cloud execution

Terraform is under `terraform/`:

- `bootstrap/state`: versioned, encrypted S3 Terraform state bucket with S3 native lockfiles.
- `platform/storage`: project raw S3 and restricted snapshot writer role.
- `platform/warehouse`: private Redshift Serverless, ECR, ECS/Fargate runner, IAM roles, logs, usage limit, and GitHub OIDC publishing role.

All three state backends use the project-owned state bucket in account `cdebite`, region `eu-central-1`. The infrastructure profile is `cdebite`; source access uses `cdebite-project`. Before applying Terraform, inspect the account identity and plan:

```bash
AWS_PROFILE=cdebite aws sts get-caller-identity
AWS_PROFILE=cdebite terraform -chdir=terraform/platform/warehouse plan
```

The actual provisioned Redshift workgroup is private, configured at 4 RPUs, and limited to 100 RPU-hours per month with deactivation at the cap. This controls compute exposure, but storage, logging, ECR, Secrets Manager, network transfer, and Fargate may still incur charges.

GitHub Actions runs formatting, Terraform validation, lint, unit tests, Docker builds, and dbt parse on pull requests. After validation on a push to `main`, it assumes an OIDC role and publishes the runner to ECR using both the commit SHA and `latest`. The role trust uses the repository's immutable GitHub subject and is restricted to `main`; its ECR permissions are limited to the runner repository. This publishes an image; it does not apply Terraform or deploy an Airflow service.

## 10. What was verified

As of 2026-12-21:

- Source refresh completed for all twelve datasets; local snapshots were unchanged.
- Local staging quality checks and dbt build/tests succeeded.
- Redshift/Fargate dbt build passed all 33 model/test nodes.
- Aggregate checks matched DuckDB and Redshift for fact row counts, distinct keys, finance totals, payment status counts, and daily-grain uniqueness.
- GitHub Actions validation and the main-branch ECR publish job succeeded; the ECR image was confirmed under both `latest` and merge-commit tags.

The aggregate reconciliation is not a full row-by-row checksum. Snapshot counts are dated observations, not live service-level guarantees.

## 11. Remaining work and honest boundaries

This is a demonstrated capstone prototype, not a fully managed production platform. Keep these distinctions clear in a presentation or review:

- Airflow is manually triggered and local; no hosted scheduler, production alerting route, or service deployment pipeline is implemented.
- Ingestion uses full snapshots and hash-based unchanged detection; production-grade incremental cursors, late-arrival backfills, and delete handling need business/source contracts.
- Project S3 publishing is opt-in. The Redshift demo publishes staged tables/manifests under a separate staging prefix.
- Contribution measures are provisional assumptions and omit shift base pay and processing fees.
- The event data has no non-converting sessions, so it cannot establish conversion rate or unbiased funnel drop-off.
- Promo linkage does not prove incremental campaign lift or attribution.
- The brief's original source count was misstated as eleven; the listed inventory is twelve datasets.

## 12. Defense checkpoints

When presenting the project, be ready to answer:

1. **Why local DuckDB and Redshift?** DuckDB made iteration cheap and repeatable; Redshift demonstrated the AWS warehouse path without loading every raw telemetry object.
2. **Why separate payment attempts from orders?** Retries are multiple real payment events; collapsing them would hide reconciliation behavior.
3. **How did you avoid financial fanout?** Aggregate child-grain refunds/payments/shifts before joining to order-grain facts and assert model grains.
4. **What does the contribution number mean?** It is provisional contribution before/after selected assumptions, not complete profit or audited accounting.
5. **Can you calculate conversion?** Not from this event extract: all observed sessions ended in an order, so non-converting sessions are absent.
6. **How are cloud costs limited?** Local mode is default; Redshift/Fargate are explicit opt-ins; Serverless has a 100 RPU-hour monthly deactivation limit.
7. **What would you productionize next?** Business-approved metric definitions, non-converting event capture, scheduled orchestration/alerts, incremental extraction, and recovery/backfill tests.

Use the README for commands and the implementation guide for detailed procedure. This walkthrough explains the reasoning and the evidence; do not claim capabilities beyond the verified project state.
