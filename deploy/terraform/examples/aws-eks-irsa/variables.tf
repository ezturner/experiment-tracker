variable "aws_region" {
  description = "AWS region hosting the EKS cluster, RDS PostgreSQL 17, and S3 bucket."
  type        = string
  default     = "us-west-2"
}

variable "name_prefix" {
  description = "Resource name prefix for AWS resources."
  type        = string
  default     = "trk-prod"
}

variable "vpc_id" {
  description = "VPC ID shared with the EKS cluster."
  type        = string
}

variable "private_subnet_ids" {
  description = "Private subnet IDs (at least 2 AZs) for the RDS PostgreSQL 17 DB subnet group."
  type        = list(string)
}

variable "eks_node_security_group_ids" {
  description = "EKS node/pod security group IDs permitted to reach RDS PostgreSQL port 5432."
  type        = list(string)
  default     = []
}

variable "allowed_cidr_blocks" {
  description = "Optional private CIDRs permitted to reach RDS PostgreSQL port 5432."
  type        = list(string)
  default     = []
}

variable "eks_oidc_provider_arn" {
  description = "IAM OIDC provider ARN of the target EKS cluster."
  type        = string
}

variable "eks_oidc_issuer_url" {
  description = "OIDC issuer URL of the target EKS cluster."
  type        = string
}

variable "s3_kms_key_arn" {
  description = "Optional KMS key ARN for S3 SSE-KMS object encryption."
  type        = string
  default     = null
}

variable "rds_kms_key_arn" {
  description = "Optional KMS key ARN for RDS PostgreSQL encryption at rest."
  type        = string
  default     = null
}

variable "crr_destination_bucket_arn" {
  description = "Optional DR region S3 bucket ARN for automatic Cross-Region Replication."
  type        = string
  default     = null
}

variable "crr_destination_kms_key_arn" {
  description = "Destination region KMS key ARN for replicated objects (required when both s3_kms_key_arn and crr_destination_bucket_arn are set)."
  type        = string
  default     = null
}

variable "postgres_ssl_mode" {
  description = "PostgreSQL sslmode appended to TRK_DATABASE_URL. Defaults to 'require' (TLS enforced by rds.force_ssl = 1); set to 'verify-full' when rds_ca_bundle_pem is mounted via tls_ca_bundle."
  type        = string
  default     = "require"

  validation {
    condition     = contains(["require", "verify-ca", "verify-full"], var.postgres_ssl_mode)
    error_message = "postgres_ssl_mode must be one of: require, verify-ca, verify-full."
  }
}

variable "rds_ca_bundle_pem" {
  description = "Optional AWS RDS CA certificate bundle PEM. When non-empty, creates a trk-rds-ca-bundle ConfigMap and wires tls.caBundle so postgres_ssl_mode = 'verify-full' validates RDS server certificates."
  type        = string
  default     = ""
}

variable "enable_keyless_irsa" {
  description = "Configure Helm chart v0.2.0 s3.authMode = 'irsa' (omitting TRK_S3_ACCESS_KEY/TRK_S3_SECRET_KEY from trk-credentials and mounting the projected OIDC token on server pods). Enable once your server image includes P3a-2 ambient IAM credential loading in trk-store."
  type        = bool
  default     = false
}

variable "s3_access_key" {
  description = "Scoped S3 Access Key ID included in trk-credentials when enable_keyless_irsa = false (supply via TF_VAR_s3_access_key)."
  type        = string
  default     = null
  sensitive   = true
}

variable "s3_secret_key" {
  description = "Scoped S3 Secret Access Key included in trk-credentials when enable_keyless_irsa = false (supply via TF_VAR_s3_secret_key)."
  type        = string
  default     = null
  sensitive   = true
}

variable "db_instance_class" {
  description = "RDS PostgreSQL instance class."
  type        = string
  default     = "db.t4g.medium"
}

variable "multi_az" {
  description = "Enable RDS Multi-AZ high availability."
  type        = bool
  default     = true
}

variable "kubeconfig_path" {
  description = "Path to kubeconfig file targeting the EKS cluster."
  type        = string
  default     = "~/.kube/config"
}

variable "kube_context" {
  description = "Optional kubeconfig context name."
  type        = string
  default     = null
}

variable "namespace" {
  description = "Kubernetes namespace for experiment-tracker."
  type        = string
  default     = "experiments"
}

variable "service_account_name" {
  description = "Kubernetes ServiceAccount annotated with the EKS IRSA role ARN."
  type        = string
  default     = "experiment-tracker"
}

variable "image_repository" {
  description = "Container image repository for experiment-tracker."
  type        = string
  default     = "experiment-tracker"
}

variable "image_tag" {
  description = "Container image tag (empty uses chart appVersion)."
  type        = string
  default     = ""
}

variable "replica_count" {
  description = "Number of StatefulSet server replicas in cluster mode."
  type        = number
  default     = 3

  validation {
    condition     = var.replica_count >= 1 && floor(var.replica_count) == var.replica_count
    error_message = "replica_count must be an integer >= 1."
  }
}

variable "router_replicas" {
  description = "Number of stateless HAProxy router replicas."
  type        = number
  default     = 2
}

variable "enable_metrics" {
  description = "Enable internal Prometheus metrics listeners on server and HAProxy router pods."
  type        = bool
  default     = false
}

variable "enable_service_monitor" {
  description = "Create Prometheus Operator ServiceMonitor CRDs (requires enable_metrics = true)."
  type        = bool
  default     = false
}

variable "enable_network_policy" {
  description = "Enable Kubernetes NetworkPolicies scoping ingress and egress traffic."
  type        = bool
  default     = false
}

variable "backup" {
  description = "Optional scheduled point-in-time backup CronJob configuration."
  type = object({
    enabled          = optional(bool, false)
    schedule         = optional(string, "0 3 * * *")
    command          = optional(list(string), [])
    args             = optional(list(string), [])
    image_repository = optional(string, "")
    image_tag        = optional(string, "")
    existing_claim   = optional(string, "")
  })
  default = {}

  validation {
    condition     = var.backup.enabled ? (trimspace(var.backup.schedule) != "" && length(var.backup.command) > 0) : true
    error_message = "backup.enabled = true requires a non-empty schedule and non-empty command list."
  }
}

variable "trk_token" {
  description = "Optional explicit TRK_TOKEN bearer secret (generated automatically when null)."
  type        = string
  default     = null
  sensitive   = true
}

variable "tags" {
  description = "Common AWS resource tags."
  type        = map(string)
  default = {
    Environment = "production"
    Service     = "experiment-tracker"
  }
}
