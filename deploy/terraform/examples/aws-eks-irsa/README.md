# AWS EKS + RDS PostgreSQL 17 + S3 (IRSA) Example

Deploys `experiment-tracker` in high-availability **cluster mode** on Amazon EKS using:

- **`modules/aws`**:
  - Multi-AZ **RDS PostgreSQL 17** with KMS storage encryption, `rds.force_ssl = 1`, 14-day automated backups (PITR), deletion protection, and security-group-scoped ingress on TCP `5432`.
  - Versioned **S3 bucket** with Public Access Block, `BucketOwnerEnforced`, SSE-S3 / SSE-KMS (`bucket_key_enabled = true`), TLS-only bucket policy (`aws:SecureTransport == false` denied), 7-day incomplete multipart upload abort lifecycle, and optional Cross-Region Replication (CRR).
  - Least-privilege **EKS IRSA IAM Role** bound to `system:serviceaccount:<namespace>:<service_account_name>` (explicitly omitting `s3:CreateBucket`).
  - **AWS Secrets Manager** backup entry for `TRK_DATABASE_URL` (`?sslmode=require` by default, enforced by `rds.force_ssl = 1`) and `TRK_TOKEN`.
- **`modules/helm-release`**:
  - Deploys `charts/experiment-tracker` with `serviceAccount.annotations["eks.amazonaws.com/role-arn"]`, `s3.authMode`, and optional `tls.caBundle` via `extra_values`.

> **Chart v0.1.0 vs Keyless IRSA (`enable_keyless_irsa`) & RDS `verify-full`:**
> - **S3 Credentials:** Current `charts/experiment-tracker` v0.1.0 requires `TRK_S3_ACCESS_KEY` and `TRK_S3_SECRET_KEY` in `existingSecret`. By default `enable_keyless_irsa = false` (supply `TF_VAR_s3_access_key` and `TF_VAR_s3_secret_key`) while still provisioning and annotating the least-privilege IRSA role. Once the Wave 2 Helm chart (`serviceaccount.yaml`) and `P3a-2` ambient AWS credential chain are deployed, set `enable_keyless_irsa = true` to omit static S3 keys from Kubernetes completely.
> - **RDS TLS Verification:** `rds.force_ssl = 1` enforces encrypted connections on the server side (`postgres_ssl_mode = "require"` default). Because `debian:trixie-slim` does not bundle AWS RDS's private root CA (`global-bundle.pem`), pass `rds_ca_bundle_pem = file("global-bundle.pem")` alongside Wave 2's `tls.caBundle` mount before switching `postgres_ssl_mode = "verify-full"`.

## Usage

```bash
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars with your VPC, private subnets, and EKS OIDC provider details.
tofu init
tofu validate
tofu plan -out=tfplan
tofu apply tfplan
```
