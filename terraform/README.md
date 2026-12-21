# Terraform infrastructure

Terraform resources are managed in separate modules under this directory.
Keep local state, plans, credentials, and variable files out of Git.

## Remote state bootstrap

`bootstrap/state` defines a dedicated S3 bucket for Terraform state, separate
from the raw-data bucket. It enables versioning, server-side encryption, S3
Block Public Access, bucket-owner-enforced ownership, and a policy requiring
TLS. State versions are retained so prior state can be recovered. The S3
backend's native lockfile avoids the need for a DynamoDB table.

The bootstrap bucket and both Terraform state files are now in account
`880425593325`, in `eu-central-1`. The state objects use separate keys:
`bootstrap/state/terraform.tfstate` and
`platform/storage/terraform.tfstate`. Both backends use S3 native locking
(`use_lockfile = true`).

Use the project account profile for future Terraform commands:

```bash
AWS_PROFILE=cdebite terraform -chdir=terraform/bootstrap/state init
AWS_PROFILE=cdebite terraform -chdir=terraform/bootstrap/state plan
AWS_PROFILE=cdebite terraform -chdir=terraform/platform/storage init
AWS_PROFILE=cdebite terraform -chdir=terraform/platform/storage plan
```

Both local states were backed up privately before migration. Keep those backups
until the remote backend has been used successfully in future runs. Terraform
state can contain sensitive values; never commit state files or plan files to
the repository. The state bucket is separate from application data, versioned,
encrypted, and blocks public access.

## Raw snapshot publishing role

The `platform/storage` module defines the `cdebite-raw-snapshot-writer` role.
Its trust policy allows only the configured project-account Terraform SSO role
to assume it. Its inline policy allows listing and reading object metadata,
plus writing under `snapshots/` and `warehouse/staging/` in the raw bucket; it
does not allow deletion or bucket administration.

For local development, the AWS config profile `cdebite-raw-writer` assumes this
role through the `cdebite` SSO profile:

```ini
[profile cdebite-raw-writer]
role_arn = arn:aws:iam::880425593325:role/cdebite-raw-snapshot-writer
source_profile = cdebite
region = eu-central-1
```

The Airflow DAG uses `AWS_PROFILE` only for source reads. It uses
`CDEBITE_RAW_AWS_PROFILE` and `CDEBITE_RAW_S3_BUCKET` for optional publication.
Keep `publish_raw_snapshots` false unless the local snapshots should be copied
to the project bucket. For hosted Airflow, use a workload identity instead of
mounting a developer SSO profile.

## Redshift Serverless warehouse foundation

`platform/warehouse` defines a private Redshift Serverless workgroup in the
project account's existing default VPC. The workgroup uses 4 RPUs for both its
base and maximum capacity, has a monthly 100 RPU-hour compute limit that
deactivates the workgroup when reached, and is not publicly accessible. AWS
manages the administrator password in Secrets Manager; the password itself is
not stored in Terraform configuration.

The warehouse role can read only the `snapshots/` and
`warehouse/staging/` prefixes in the project raw bucket. Its security group
accepts database traffic only from the dedicated
dbt-runner security group. When deployed, the on-demand Fargate task uses the
existing internet-routed subnets with a public IP but has no inbound
security-group rules; outbound HTTPS is allowed for AWS APIs and image pulls.
This avoids always-on NAT or interface-endpoint charges, while keeping the
warehouse endpoint private.

The Redshift workgroup auto-pauses when idle using the service's default
behavior. Terraform's pinned AWS provider does not expose a configurable
auto-pause timeout. In Frankfurt, 4 RPUs cost about $1.804 per active hour.
The 100 RPU-hour monthly limit caps warehouse compute at about $45.10/month;
typical use at 10 active minutes/day is about $9/month. Redshift managed
storage is about $0.0256/GB-month. Connection and user logs have 30-day
retention; CloudWatch and ECR storage charges depend on generated log/image
volume. These estimates exclude data transfer, Fargate task runtime, and the
Secrets Manager secret.

The local DuckDB path remains the default. The optional cloud path uploads the
12 staged Parquet tables and manifests to S3, loads them into the
`raw_stage` schema with Redshift `COPY`, then runs adapter-compatible dbt
models in an on-demand Fargate task. The workflow bootstraps a restricted
database role through the Redshift Data API; the Fargate task uses temporary
IAM database credentials. No password is embedded in the task definition.

The warehouse module now includes ECR, the runner image reference, an ECS
Fargate cluster/task definition, task and execution roles, and a 30-day log
group. The runner task has S3 read access only to the staged prefix and
Redshift credential access only for this workgroup/database. Its security
group allows outbound HTTPS and Redshift connections; Redshift remains private.
The Fargate task is started only when the DAG's `run_redshift` parameter is
true. The local warehouse integration and runner image were successfully run
against AWS on 2026-12-21.
Initialize and inspect this module without applying it:

```bash
AWS_PROFILE=cdebite terraform -chdir=terraform/platform/warehouse init
AWS_PROFILE=cdebite terraform -chdir=terraform/platform/warehouse plan
```

The module uses state key `platform/warehouse/terraform.tfstate`. Review its
plan and cost impact before applying; do not apply until explicitly approved.
After the module is applied, use its outputs to populate the Redshift and ECS
settings in `.env`, build `Dockerfile.redshift-runner`, and push the image to
the module's ECR repository. Keep `run_redshift` false until those steps and
the local AWS profile permissions are ready.

### GitHub Actions ECR publishing

The warehouse module also creates a GitHub OIDC provider and a publisher role
whose trust is restricted to this repository's immutable GitHub subject and
pushes to `main`. Its permissions are limited to uploading images to the runner
ECR repository. After applying the module, set these GitHub repository variables:

- `AWS_ECR_PUBLISH_ROLE_ARN`: `github_actions_ecr_publish_role_arn` output.
- `ECR_REPOSITORY`: `ecr_repository_url` output.

No AWS access keys or GitHub secrets are needed for image publishing. Pull
requests remain build-only; a push to `main` publishes both the commit SHA and
`latest` image tags after the validation job succeeds.
