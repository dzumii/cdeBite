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
plus writing under `snapshots/` in the raw bucket; it does not allow deletion
or bucket administration.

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
