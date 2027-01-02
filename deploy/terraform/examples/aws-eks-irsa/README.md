# AWS EKS + RDS PostgreSQL 17 + S3 (IRSA) Example

Deploys `experiment-tracker` in high-availability **cluster mode** on Amazon EKS using:

- **`modules/aws`**:
  - Multi-AZ **RDS PostgreSQL 17** with KMS storage encryption, `rds.force_ssl = 1`, 14-day automated backups (PITR), deletion protection, and security-group-scoped ingress on TCP `5432`.
  - Versioned **S3 bucket** with Public Access Block, `BucketOwnerEnforced`, SSE-S3 / SSE-KMS (`bucket_key_enabled = true`), TLS-only bucket policy (`aws:SecureTransport == false` denied), 7-day incomplete multipart upload abort lifecycle, and optional Cross-Region Replication (CRR).
  - Least-privilege **EKS IRSA IAM Role** bound to `system:serviceaccount:<namespace>:<service_account_name>` (explicitly omitting `s3:CreateBucket`).
  - **AWS Secrets Manager** backup entry for `TRK_DATABASE_URL` (`?sslmode=require` by default, enforced by `rds.force_ssl = 1`) and `TRK_TOKEN`.
- **`modules/helm-release`**:
  - Deploys `charts/experiment-tracker` v0.2.0 using typed `service_account` (`eks.amazonaws.com/role-arn`), `s3` (`authMode`, SSE, virtual-hosted style), optional `tls_ca_bundle`, `metrics`, `service_monitor`, `network_policy`, and `backup` CronJob inputs.

> **Keyless IRSA (`enable_keyless_irsa`) & RDS `verify-full`:**
> - **S3 Credentials:** `charts/experiment-tracker` v0.2.0 natively supports `s3.authMode = "irsa"`, mounting the projected OIDC token onto tracker server pods (while keeping HAProxy router pods at `automountServiceAccountToken = false`) and omitting `TRK_S3_ACCESS_KEY` / `TRK_S3_SECRET_KEY`. Keyless WebIdentity runtime auth activates once `P3a-2` (`AmazonS3Builder::from_env()`) is present in the `trk-store` server image; set `enable_keyless_irsa = true` for `P3a-2`+ images, or keep `enable_keyless_irsa = false` (`TF_VAR_s3_access_key` + `TF_VAR_s3_secret_key`) on pre-`P3a-2` images while pre-provisioning the IRSA role.
> - **RDS TLS Verification:** `rds.force_ssl = 1` enforces encrypted connections on the server side (`postgres_ssl_mode = "require"` default). Because `debian:trixie-slim` does not bundle AWS RDS's private root CA (`global-bundle.pem`), pass `rds_ca_bundle_pem = file("global-bundle.pem")` alongside `tls_ca_bundle` before switching `postgres_ssl_mode = "verify-full"`.

## Usage

```bash
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars with your VPC, private subnets, and EKS OIDC provider details.
tofu init
tofu validate
tofu test
tofu plan -out=tfplan
tofu apply tfplan
```
