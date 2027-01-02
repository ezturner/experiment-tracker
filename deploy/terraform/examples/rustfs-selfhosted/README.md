# Self-Hosted RustFS + PostgreSQL 17 Example

Deploys `experiment-tracker` in **cluster mode** on Kubernetes backed by self-hosted **RustFS** (the same S3-compatible object store tested continuously in `experiment-tracker` CI) and PostgreSQL 17:

- **`modules/s3-compatible` (`provider_preset = "rustfs"`)**:
  - Configures path-style S3 requests (`virtual_hosted_style = false`), HTTPS enforcement (`allow_http = false` by default), optional custom PEM CA bundle `ConfigMap`, and the `trk-credentials` Kubernetes `Secret`.
- **`modules/helm-release`**:
  - Deploys `charts/experiment-tracker` across multiple StatefulSet server replicas and HAProxy consistent-hash routers.

## Usage

```bash
cp terraform.tfvars.example terraform.tfvars
export TF_VAR_rustfs_access_key="..."
export TF_VAR_rustfs_secret_key="..."
export TF_VAR_database_url="postgresql://trk:PASSWORD@pg.internal:5432/trk?sslmode=verify-full"

tofu init
tofu validate
tofu plan -out=tfplan
tofu apply tfplan
```
