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
}

variable "router_replicas" {
  description = "Number of stateless HAProxy router replicas."
  type        = number
  default     = 2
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
