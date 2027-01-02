# Cloudflare R2 + External PostgreSQL 17 + Kubernetes Example

Deploys `experiment-tracker` in **cluster mode** backed by **Cloudflare R2** (zero egress fees) and an external PostgreSQL 17 primary:

- **`modules/cloudflare-r2`**:
  - Creates the `cloudflare_r2_bucket` with placement location hint, optional data-residency `jurisdiction` (`default`, `eu`, `fedramp`), and automatic 7-day incomplete multipart upload abort lifecycle (`cloudflare_r2_bucket_lifecycle`).
  - Computes the jurisdiction-aware HTTPS endpoint (`https://<account_id>.r2.cloudflarestorage.com` or `https://<account_id>.<jurisdiction>.r2.cloudflarestorage.com`), `region = "auto"`, `virtual_hosted_style = false`, and `create_bucket = false`.
- **`modules/s3-compatible`**:
  - Provisions the Kubernetes namespace and `trk-credentials` `Secret`.
- **`modules/helm-release`**:
  - Deploys `charts/experiment-tracker` v0.2.0 in `cluster` mode using typed `s3`, `metrics`, `service_monitor`, `network_policy`, and `backup` CronJob inputs.

## Prerequisites

1. Export `CLOUDFLARE_API_TOKEN` with **Workers R2 Storage Write** permissions so Terraform/OpenTofu can manage the R2 bucket and lifecycle rules.
2. Create a bucket-scoped **R2 API Token** (**Object Read & Write** scoped solely to `r2_bucket_name`) in the Cloudflare dashboard and export its S3 credentials as `TF_VAR_r2_access_key_id` and `TF_VAR_r2_secret_access_key`.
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
