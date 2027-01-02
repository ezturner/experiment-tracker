# Azure AKS + Azure Database for PostgreSQL Flexible Server 17 + Azure Blob Storage (Workload Identity)

Deploys `experiment-tracker` in high-availability **cluster mode** on Azure Kubernetes Service (AKS) using:

- **`modules/azure`**:
  - Zone-redundant **Azure Database for PostgreSQL Flexible Server 17** (`version = "17"`), private VNet subnet delegation + Private DNS Zone integration (`public_network_access_enabled = false`), server-enforced TLS (`require_secure_transport = "ON"`, `?sslmode=verify-full`), 14-day PITR backups, optional geo-redundant backup replication, and RFC 3986 `%20` URL credential encoding.
  - Hardened **Azure Storage Account + Private Blob Container** (`min_tls_version = "TLS1_2"`, `https_traffic_only_enabled = true`, `allow_nested_items_to_be_public = false`, `shared_access_key_enabled = false`, blob versioning + soft-delete retention, a lifecycle policy expiring noncurrent blob versions and snapshots, and `CanNotDelete` ARM management locks on both PostgreSQL Flexible Server and the Storage Account when `deletion_protection = true`).
  - Least-privilege **User-Assigned Managed Identity** granted `Storage Blob Data Contributor` scoped strictly to the blob container, bound via an **AKS OIDC Federated Identity Credential** (`api://AzureADTokenExchange`) to `system:serviceaccount:<namespace>:<service_account_name>`.
- **`modules/helm-release`**:
  - Deploys `charts/experiment-tracker` v0.2.0 with `backends.blobs = "azure"`, `service_account` (`azure.workload.identity/client-id`), `pod_labels` (`azure.workload.identity/use = "true"`), and `TRK_AZURE_ACCOUNT` / `TRK_AZURE_CONTAINER` environment variables wired onto both tracker server pods and the scheduled backup `CronJob`—storing zero storage account keys in Kubernetes Secrets.

> **Important Build Requirement (`--features cloud-storage`):**
> Native Azure Blob Storage (`backends.blobs = "azure"`, `TRK_BLOB_BACKEND=azure`) uses `trk-store`'s `AzureConfig` (`MicrosoftAzureBuilder::from_env()`). Ensure your `experiment-tracker` container image is compiled with Cargo feature **`--features cloud-storage`** enabled (included in the multi-cloud production build) and that your AKS cluster has both `--enable-oidc-issuer` and `--enable-workload-identity` enabled.

## Usage

```bash
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars with your subscription_id, delegated_subnet_id, private_dns_zone_id, and aks_oidc_issuer_url.
tofu init
tofu validate
tofu test
tofu plan -out=tfplan
tofu apply tfplan
```
