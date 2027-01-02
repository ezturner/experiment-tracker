# DigitalOcean Kubernetes (DOKS) + DigitalOcean Spaces + Managed PostgreSQL 17 Example

Deploys `experiment-tracker` in **cluster mode** on DigitalOcean Kubernetes (DOKS) backed by **DigitalOcean Spaces** S3-compatible object storage and **DigitalOcean Managed PostgreSQL 17**:

- **`modules/s3-compatible` (`provider_preset = "custom"`)**:
  - Wires the regional DigitalOcean Spaces endpoint (`https://<do_region>.digitaloceanspaces.com`) with `virtual_hosted_style = false`, `allow_http = false`, and `create_bucket = false` (matching per-bucket Spaces access keys).
  - Provisions the `trk-credentials` Kubernetes `Secret` and an optional `trk-ca-bundle` `ConfigMap` when `ca_bundle_pem` is supplied for DigitalOcean Managed PostgreSQL (`?sslmode=verify-full`).
- **`modules/helm-release`**:
  - Deploys `charts/experiment-tracker` v0.2.0 using typed `s3`, `tls_ca_bundle`, `network_policy` (defaulting `egress_postgres_port = 25060` for DigitalOcean Managed PostgreSQL; override to `5432` for standard PostgreSQL), `metrics`, `service_monitor`, and `backup` CronJob inputs.

## Prerequisites

1. Pre-create a private **DigitalOcean Space** in `do_region` (recommended: configure an incomplete multipart upload abort lifecycle rule via `aws s3api put-bucket-lifecycle-configuration --endpoint-url https://<region>.digitaloceanspaces.com`).
2. Create a **Limited Access Spaces Key** (Read/Write/Delete scoped solely to `spaces_bucket`) and export `TF_VAR_spaces_access_key` and `TF_VAR_spaces_secret_key`.
3. Provision a **DigitalOcean Managed PostgreSQL 17** cluster on the same VPC network as DOKS and export `TF_VAR_database_url`.

## Usage

```bash
cp terraform.tfvars.example terraform.tfvars
tofu init
tofu validate
tofu test
tofu plan -out=tfplan
tofu apply tfplan
```
