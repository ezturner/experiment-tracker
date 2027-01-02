# Backblaze B2 + External PostgreSQL 17 + Kubernetes Example

Deploys `experiment-tracker` in **cluster mode** backed by **Backblaze B2** S3-compatible object storage and an external PostgreSQL 17 primary:

- **`modules/s3-compatible` (`provider_preset = "b2"`)**:
  - Automatically extracts the B2 cluster signing region from `https://s3.<region>.backblazeb2.com` (e.g. `us-west-004`).
  - Defaults `virtual_hosted_style = true`, `allow_http = false`, and `create_bucket = false` (matching bucket-scoped B2 Application Keys, which cannot create new buckets).
  - Provisions the `trk-credentials` Kubernetes `Secret`.
- **`modules/helm-release`**:
  - Deploys `charts/experiment-tracker` v0.2.0 in `cluster` mode using typed `s3`, `metrics`, `service_monitor`, `network_policy`, and `backup` CronJob inputs.

## Prerequisites

1. Pre-create a **Private** Backblaze B2 bucket (recommended lifecycle rule: keep prior versions for your PITR horizon and auto-hide/abort unfinished large files after 7 days).
2. Create a bucket-restricted **Application Key** (`readFiles`, `writeFiles`, `deleteFiles`, `listFiles`, `listBuckets`) and export `TF_VAR_b2_key_id` and `TF_VAR_b2_application_key`.
3. Export `TF_VAR_database_url` pointing to your TLS-enabled PostgreSQL 17 primary (`?sslmode=verify-full`).

## Usage

```bash
cp terraform.tfvars.example terraform.tfvars
tofu init
tofu validate
tofu test
tofu plan -out=tfplan
tofu apply tfplan
```
