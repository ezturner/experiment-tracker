# Self-Hosted MinIO + PostgreSQL 17 + Custom CA Bundle Example

Deploys `experiment-tracker` in **cluster mode** on Kubernetes (on-prem, k3s, or cloud) backed by a self-hosted **MinIO** cluster and PostgreSQL 17:

- **`modules/s3-compatible` (`provider_preset = "minio"`)**:
  - Enforces path-style addressing (`virtual_hosted_style = false`), HTTPS validation (`allow_http = false` by default), and `create_bucket = false`.
  - Provisions the `trk-credentials` Kubernetes `Secret` and an optional `trk-ca-bundle` `ConfigMap` when `ca_bundle_pem` is supplied for internal PKI / `cert-manager` certificates.
- **`modules/helm-release`**:
  - Deploys `charts/experiment-tracker` v0.2.0 using typed `s3`, `tls_ca_bundle`, `network_policy` (`egress_s3_ports = [443, 9000]`), `metrics`, `service_monitor`, and `backup` CronJob inputs.

## Usage

```bash
cp terraform.tfvars.example terraform.tfvars
export TF_VAR_minio_access_key="..."
export TF_VAR_minio_secret_key="..."
export TF_VAR_database_url="postgresql://trk:PASSWORD@pg.internal:5432/trk?sslmode=verify-full"

tofu init
tofu validate
tofu test
tofu plan -out=tfplan
tofu apply tfplan
```
