variable "provider_preset" {
  description = "S3-compatible storage preset controlling safe defaults ('minio', 'rustfs', 'b2', 'ceph-rgw', 'custom')."
  type        = string
  default     = "custom"

  validation {
    condition     = contains(["minio", "rustfs", "b2", "ceph-rgw", "custom"], var.provider_preset)
    error_message = "provider_preset must be one of: minio, rustfs, b2, ceph-rgw, custom."
  }
}

variable "endpoint" {
  description = "S3 API endpoint URL (e.g. 'https://minio.example.internal:9000' or 'https://s3.us-west-004.backblazeb2.com')."
  type        = string

  validation {
    condition     = can(regex("^https?://[^/]+", var.endpoint))
    error_message = "endpoint must be a valid http:// or https:// URL."
  }
}

variable "bucket" {
  description = "Pre-existing (or target) S3-compatible bucket name."
  type        = string

  validation {
    condition     = length(trimspace(var.bucket)) >= 3
    error_message = "bucket must be at least 3 characters."
  }
}

variable "region" {
  description = "S3 signing region. When null, inferred from provider_preset (e.g. extracted from Backblaze B2 endpoint, 'default' for Ceph RGW, 'us-east-1' for MinIO/RustFS)."
  type        = string
  default     = null
}

variable "access_key" {
  description = "S3 Access Key ID (TRK_S3_ACCESS_KEY)."
  type        = string
  sensitive   = true
}

variable "secret_key" {
  description = "S3 Secret Access Key (TRK_S3_SECRET_KEY)."
  type        = string
  sensitive   = true
}

variable "virtual_hosted_style" {
  description = "Use virtual-hosted-style S3 requests (<bucket>.<host>). When null, defaults to true for 'b2' and false (path-style) for MinIO/RustFS/Ceph RGW."
  type        = bool
  default     = null
}

variable "allow_http" {
  description = "Explicitly permit plaintext http:// S3 endpoints (for isolated in-cluster/lab networks only; keep false in production)."
  type        = bool
  default     = false
}

variable "create_bucket" {
  description = "Permit experiment-tracker to issue CreateBucket on startup. Defaults to false for least-privilege production credentials."
  type        = bool
  default     = null
}

variable "ca_bundle_pem" {
  description = "Optional PEM-encoded custom CA certificate bundle for internal/self-hosted TLS endpoints (MinIO, RustFS, Ceph RGW). Provisions a Kubernetes ConfigMap when non-empty."
  type        = string
  default     = ""
}

variable "ca_configmap_name" {
  description = "Name of the Kubernetes ConfigMap created when ca_bundle_pem is non-empty."
  type        = string
  default     = "trk-ca-bundle"
}

variable "ca_configmap_key" {
  description = "Data key inside the custom CA Kubernetes ConfigMap."
  type        = string
  default     = "ca.crt"
}

variable "database_url" {
  description = "PostgreSQL 17 connection URL (TRK_DATABASE_URL)."
  type        = string
  sensitive   = true
}

variable "database_schema" {
  description = "Optional PostgreSQL schema name for experiment-tracker tables."
  type        = string
  default     = ""
}

variable "generate_trk_token" {
  description = "Automatically generate a 48-character random TRK_TOKEN when trk_token is null. Set false when passing a computed token output from another module (e.g. modules/cloudflare-r2)."
  type        = bool
  default     = true
}

variable "trk_token" {
  description = "Bearer token (TRK_TOKEN) for experiment-tracker API clients. Generated automatically (48 chars) when null and generate_trk_token = true."
  type        = string
  default     = null
  sensitive   = true

  validation {
    condition     = var.trk_token == null ? true : length(var.trk_token) >= 16
    error_message = "trk_token must be at least 16 characters when explicitly supplied."
  }
}

variable "create_namespace" {
  description = "Create the target Kubernetes namespace before provisioning Secret/ConfigMap resources."
  type        = bool
  default     = false
}

variable "namespace" {
  description = "Kubernetes namespace where Secret and optional CA ConfigMap resources are created."
  type        = string
  default     = "experiments"
}

variable "create_k8s_secret" {
  description = "Provision a Kubernetes Secret containing all 7 TRK_* keys required by charts/experiment-tracker in cluster mode."
  type        = bool
  default     = true
}

variable "secret_name" {
  description = "Name of the Kubernetes Secret (existingSecret in charts/experiment-tracker)."
  type        = string
  default     = "trk-credentials"

  validation {
    condition     = length(trimspace(var.secret_name)) > 0
    error_message = "secret_name must not be empty."
  }
}

variable "labels" {
  description = "Additional Kubernetes metadata labels applied to created resources."
  type        = map(string)
  default     = {}
}
