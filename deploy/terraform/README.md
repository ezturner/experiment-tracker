# OpenTofu & Terraform Infrastructure Modules (`experiment-tracker`)

Production-grade, composable Infrastructure-as-Code (IaC) modules for provisioning `experiment-tracker` in **cluster mode** (PostgreSQL 17 catalog + S3/GCS/Azure object storage + Kubernetes Helm chart v0.2.0 release).

All modules and examples are compatible with **OpenTofu ≥ 1.6** and **Terraform ≥ 1.6** (with mock-provider plan & precondition test suites for **OpenTofu ≥ 1.7 / Terraform ≥ 1.7**).

---

## Module Architecture & Dependency Graph

```
deploy/terraform/
├── modules/
│   ├── aws/             # RDS PostgreSQL 17 + S3 (SSE/KMS, versioning, CRR) + EKS IRSA + Secrets Manager
│   ├── gcp/             # Cloud SQL PostgreSQL 17 + GCS (UBLA, versioning, CMEK) + Workload Identity / HMAC + Secret Manager
│   ├── azure/           # Azure PostgreSQL Flexible Server 17 + Storage Account / Blob Container + AKS Workload Identity
│   ├── cloudflare-r2/   # Cloudflare R2 bucket, jurisdiction/location, multipart abort lifecycle, optional CORS
│   ├── s3-compatible/   # Generic S3 wiring (MinIO, RustFS, Backblaze B2, Ceph RGW, DO Spaces) + K8s Secret & CA ConfigMap
│   └── helm-release/    # Full typed Helm chart v0.2.0 release + schema-validated helm_values_yaml output
├── examples/
│   ├── aws-eks-irsa/        # modules/aws + Kubernetes Secret + typed modules/helm-release
│   ├── gcp-gke/             # modules/gcp + Kubernetes Secret (GCS HMAC) + typed modules/helm-release
│   ├── azure-aks/           # modules/azure + Kubernetes Secret + typed modules/helm-release (backends.blobs = "azure")
│   ├── cloudflare-r2/       # modules/cloudflare-r2 + modules/s3-compatible + typed modules/helm-release
│   ├── digitalocean-spaces/ # modules/s3-compatible (DO Spaces) + typed modules/helm-release
│   ├── minio-selfhosted/    # modules/s3-compatible (preset: minio, optional custom CA) + typed modules/helm-release
│   ├── rustfs-selfhosted/   # modules/s3-compatible (preset: rustfs) + typed modules/helm-release
│   └── backblaze-b2/        # modules/s3-compatible (preset: b2) + typed modules/helm-release
└── scripts/
    └── verify_helm_contract.py # Validates module/example helm_values_yaml against charts/experiment-tracker/values.schema.json + helm template
```

### Composition Patterns

1. **Cloud-Native Managed Stack (AWS / GCP / Azure):**
   - `modules/aws`, `modules/gcp`, or `modules/azure` provisions managed PostgreSQL 17 (TLS-enforced, PITR-enabled, deletion-protected), locked-down object storage, least-privilege workload identity (EKS IRSA, GKE Workload Identity / GCS HMAC, or AKS OIDC Federated Identity), and cloud secret manager entries.
   - `modules/helm-release` deploys `charts/experiment-tracker` v0.2.0 using first-class typed inputs (`service_account`, `s3`, `backends`, `tls_ca_bundle`, `metrics`, `service_monitor`, `prometheus_rule`, `ingress`, `gateway`, `network_policy`, `disruption`, `router_autoscaling`, `backup`) and exports non-sensitive `helm_values_yaml` verified in CI against `values.schema.json` and `helm template`.
2. **External Postgres + Cloudflare R2 / DigitalOcean Spaces / S3-Compatible Object Storage:**
   - `modules/cloudflare-r2` provisions the R2 bucket and lifecycle rules, then feeds `s3_endpoint`, `s3_bucket_name`, and `s3_region = "auto"` into `modules/s3-compatible`.
   - `modules/s3-compatible` validates provider conventions (`minio`, `rustfs`, `b2`, `ceph-rgw`, `custom`), creates the Kubernetes `Secret` (`trk-credentials`) plus an optional PEM CA bundle `ConfigMap`, and wires typed outputs into `modules/helm-release`.

---

## Provider Comparison Matrix

| Target Environment | Recommended Modules | Catalog Database | Object Endpoint / Backend | Region | Bucket Auto-Create | Auth / Credential Strategy |
| --- | --- | --- | --- | --- | --- | --- |
| **AWS (EKS + RDS + S3)** | `aws` + `helm-release` | RDS PostgreSQL 17 (`rds.force_ssl=1`, `?sslmode=require` default; `verify-full` with RDS CA bundle) | `https://s3.<region>.amazonaws.com` (virtual-hosted) | AWS region (e.g. `us-west-2`) | `false` (pre-created by IaC; IAM omits `s3:CreateBucket`) | EKS IRSA IAM Role (`eks.amazonaws.com/role-arn`) + AWS Secrets Manager |
| **GCP (GKE + Cloud SQL + GCS)** | `gcp` + `helm-release` | Cloud SQL PostgreSQL 17 (`ENCRYPTED_ONLY` SSL, Private IP) | `https://storage.googleapis.com` (S3-interop) | GCS location (e.g. `us-central1`) | `false` (`roles/storage.objectUser` on bucket only) | Scoped SA HMAC key (`create_hmac_key = true`) + GKE Workload Identity binding |
| **Azure (AKS + PG Flexible + Blob)** | `azure` + `helm-release` | Azure PostgreSQL Flexible Server 17 (`require_secure_transport=ON`, Private VNet + DNS) | Native Azure Blob (`backends.blobs = "azure"`, `--features cloud-storage`) | Azure region (e.g. `eastus2`) | `false` (`Storage Blob Data Contributor` on container) | User-Assigned Managed Identity + AKS OIDC Federated Identity (`azure.workload.identity/use`) |
| **Cloudflare R2** | `cloudflare-r2` + `s3-compatible` + `helm-release` | External PostgreSQL 17 (`?sslmode=verify-full`) | `https://<account_id>.r2.cloudflarestorage.com` (path-style) | `auto` | `false` | Bucket-scoped R2 API Token (Object Read & Write) in Kubernetes `Secret` |
| **DigitalOcean Spaces** | `s3-compatible` (`custom`) + `helm-release` | DO Managed PostgreSQL 17 (port `25060`, TLS) | `https://<region>.digitaloceanspaces.com` (path-style) | DO region (e.g. `nyc3`) | `false` | Bucket-scoped Spaces Limited Access Key + optional DO Managed DB CA `ConfigMap` |
| **MinIO (Self-Hosted)** | `s3-compatible` (`minio`) + `helm-release` | External / in-cluster PostgreSQL 17 | `https://minio.example.internal:9000` (path-style, egress `443, 9000`) | `us-east-1` (default) | `false` | Dedicated MinIO service account + optional internal PEM CA bundle `ConfigMap` |
| **RustFS (Self-Hosted)** | `s3-compatible` (`rustfs`) + `helm-release` | External / in-cluster PostgreSQL 17 | `https://rustfs.example.internal:9000` (path-style, egress `443, 9000`) | `us-east-1` (default) | `false` | Dedicated RustFS access key + optional internal PEM CA bundle `ConfigMap` |
| **Backblaze B2** | `s3-compatible` (`b2`) + `helm-release` | External PostgreSQL 17 (`?sslmode=verify-full`) | `https://s3.<region>.backblazeb2.com` (virtual-hosted) | Extracted B2 cluster region (e.g. `us-west-004`) | `false` | Bucket-scoped B2 Application Key (`listBuckets`, `readFiles`, `writeFiles`, `deleteFiles`) |
| **Ceph RGW** | `s3-compatible` (`ceph-rgw`) + `helm-release` | External / on-prem PostgreSQL 17 | `https://rgw.ceph.example.internal` (path-style) | `default` (or zonegroup) | `false` | RGW S3 subuser/key + optional internal PEM CA bundle `ConfigMap` |

---

## Compatibility & Tooling Requirements

| Tool / Provider | Minimum Version | Tested Constraint |
| --- | --- | --- |
| **OpenTofu** / **Terraform** | `>= 1.6.0` (`>= 1.7.0` for `tofu test` `mock_provider`) | OpenTofu `1.13.x` / Terraform `1.7+` |
| `hashicorp/aws` | `>= 5.80` | `~> 5.80` |
| `hashicorp/google` | `>= 6.20` | `~> 6.20` |
| `hashicorp/azurerm` | `>= 4.65` | `~> 4.65` |
| `cloudflare/cloudflare` | `>= 5.30` | `~> 5.30` |
| `hashicorp/kubernetes` | `>= 2.35` | `~> 2.35` |
| `hashicorp/helm` | `>= 2.16` | `~> 2.16` |
| `hashicorp/random` | `>= 3.6` | `~> 3.6` |

---

## Remote State & Secret Hygiene

> **Security Warning — Sensitive Values in State:**
> Even though every secret variable and output (`database_url`, `trk_token`, `hmac_access_id`, `hmac_secret`, `access_key`, `secret_key`, `storage_primary_access_key`) is marked `sensitive = true` to redact CLI/CI logs, **OpenTofu and Terraform persist resource attributes (including generated `random_password` values, Cloud SQL / RDS / Azure PostgreSQL passwords, GCS `google_storage_hmac_key` secrets, and `kubernetes_secret_v1` payloads) in the state file**.
>
> **Never commit `terraform.tfstate`, `.tfvars`, or crash logs to Git.** Always configure an encrypted remote backend with state locking and strict IAM access controls, and enable OpenTofu client-side state encryption where available.

### Recommended AWS S3 Remote Backend

```hcl
terraform {
  backend "s3" {
    bucket         = "org-prod-tfstate"
    key            = "experiment-tracker/prod/terraform.tfstate"
    region         = "us-west-2"
    encrypt        = true
    kms_key_id     = "arn:aws:kms:us-west-2:123456789012:key/00000000-0000-0000-0000-000000000000"
    dynamodb_table = "org-prod-tfstate-locks" # Or `use_lockfile = true` on OpenTofu >= 1.10 / Terraform >= 1.10
  }
}
```

### Recommended GCP GCS Remote Backend

```hcl
terraform {
  backend "gcs" {
    bucket             = "org-prod-tfstate"
    prefix             = "experiment-tracker/prod"
    kms_encryption_key = "projects/my-project/locations/us-central1/keyRings/tfstate/cryptoKeys/state"
  }
}
```

### Recommended Azure Blob Remote Backend

```hcl
terraform {
  backend "azurerm" {
    resource_group_name  = "rg-prod-tfstate"
    storage_account_name = "orgprodtfstate"
    container_name       = "tfstate"
    key                  = "experiment-tracker/prod/terraform.tfstate"
    use_azuread_auth     = true
  }
}
```

For high-compliance environments where Kubernetes `Secret` payloads must never enter Terraform state, set `create_k8s_secret = false` in `modules/s3-compatible` (or omit `kubernetes_secret_v1` in your root composition) and sync secrets directly from AWS Secrets Manager / GCP Secret Manager / Azure Key Vault / HashiCorp Vault into `existingSecret` (`trk-credentials`) via the **External Secrets Operator** or **Secrets Store CSI Driver**.

---

## Quick Start

1. Pick a root example under [`examples/`](./examples/) that matches your cloud or S3-compatible storage backend:
   ```bash
   cd deploy/terraform/examples/aws-eks-irsa
   cp terraform.tfvars.example terraform.tfvars
   ```
2. Edit `terraform.tfvars` (supply sensitive tokens/passwords via `TF_VAR_*` environment variables rather than writing secrets to disk) and configure a remote `backend` block in `versions.tf`.
3. Initialize, validate, run mock-provider tests, and apply with either `tofu` or `terraform`:
   ```bash
   tofu init
   tofu validate
   tofu test
   tofu plan -out=tfplan
   tofu apply tfplan
   ```
4. Verify your deployment following [`docs/deployment.md`](../../docs/deployment.md#verify-a-release):
   ```bash
   kubectl -n experiments get pods
   kubectl -n experiments port-forward svc/tracker 8080:8080
   curl -fsS http://127.0.0.1:8080/readyz
   ```

### Local Formatting, Validation, Mock-Provider Tests & Helm Schema Contract

```bash
tofu fmt -check -recursive deploy/terraform

export TF_PLUGIN_CACHE_DIR="/tmp/trk-tf-plugin-cache"
mkdir -p "$TF_PLUGIN_CACHE_DIR"
for dir in deploy/terraform/modules/* deploy/terraform/examples/*; do
  echo "==> Validating & testing $dir"
  tofu -chdir="$dir" init -backend=false -input=false
  tofu -chdir="$dir" validate
  tofu -chdir="$dir" test
done

python3 deploy/terraform/scripts/verify_helm_contract.py
```
