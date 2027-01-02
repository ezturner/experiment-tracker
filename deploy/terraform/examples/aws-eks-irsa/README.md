# AWS EKS + RDS PostgreSQL 17 + S3 (IRSA) Example

Deploys `experiment-tracker` in high-availability **cluster mode** on Amazon EKS using:

- **`modules/aws`**:
  - Multi-AZ **RDS PostgreSQL 17** with KMS storage encryption, `rds.force_ssl = 1`, 14-day automated backups (PITR), deletion protection, and security-group-scoped ingress on TCP `5432`.
  - Versioned **S3 bucket** with Public Access Block, `BucketOwnerEnforced`, SSE-S3 / SSE-KMS (`bucket_key_enabled = true`), TLS-only bucket policy (`aws:SecureTransport == false` denied), 7-day incomplete multipart upload abort lifecycle, and optional Cross-Region Replication (CRR).
  - Least-privilege **EKS IRSA IAM Role** bound to `system:serviceaccount:<namespace>:<service_account_name>` (explicitly omitting `s3:CreateBucket`).
  - **AWS Secrets Manager** backup entry for `TRK_DATABASE_URL` (`?sslmode=verify-full`) and `TRK_TOKEN`.
- **`modules/helm-release`**:
  - Deploys `charts/experiment-tracker` with `serviceAccount.annotations["eks.amazonaws.com/role-arn"]` and `s3.authMode = "irsa"` via `extra_values`.

> **Chart & Runtime Note:** Keyless IRSA pod authentication (`s3.authMode: irsa` + `automountServiceAccountToken: true`) pairs with the Wave 2 Helm chart (`serviceaccount.yaml`) and `P3a-2` ambient AWS credential chain in `trk-store`. When deploying against the v0.1.0 chart prior to Wave 2, supply static scoped IAM credentials in `TRK_S3_ACCESS_KEY` / `TRK_S3_SECRET_KEY`.

## Usage

```bash
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars with your VPC, private subnets, and EKS OIDC provider details.
tofu init
tofu validate
tofu plan -out=tfplan
tofu apply tfplan
```
