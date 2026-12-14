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
