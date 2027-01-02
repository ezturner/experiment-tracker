# GCP GKE + Cloud SQL PostgreSQL 17 + GCS (S3-Interop HMAC & Workload Identity)

Deploys `experiment-tracker` in **cluster mode** on Google Kubernetes Engine (GKE) using:

- **`modules/gcp`**:
  - Regional HA **Cloud SQL PostgreSQL 17** (`POSTGRES_17`) over Private IP (`ipv4_enabled = false`, `ssl_mode = "ENCRYPTED_ONLY"`), daily automated backups + Point-in-Time Recovery (PITR), and deletion protection.
  - Versioned **GCS bucket** with Uniform Bucket-Level Access (`uniform_bucket_level_access = true`), `public_access_prevention = "enforced"`, 7-day `AbortIncompleteMultipartUpload` lifecycle, noncurrent version expiration, and optional Cloud KMS CMEK.
  - Dedicated **GCP Service Account** granted `roles/storage.objectUser` on the bucket only (no bucket creation privileges), pre-wired with **GKE Workload Identity** (`roles/iam.workloadIdentityUser`) and a scoped **GCS HMAC key** for `https://storage.googleapis.com` S3 interoperability.
  - **Google Secret Manager** secrets for `TRK_DATABASE_URL`, `TRK_TOKEN`, and HMAC credentials.
- **`modules/helm-release`**:
  - Deploys `charts/experiment-tracker` v0.2.0 using typed `service_account` (`iam.gke.io/gcp-service-account`), `s3`, `metrics`, `service_monitor`, `network_policy`, and `backup` CronJob inputs.

## Usage

```bash
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars with your GCP project_id and GKE VPC self_link.
tofu init
tofu validate
tofu test
tofu plan -out=tfplan
tofu apply tfplan
```
