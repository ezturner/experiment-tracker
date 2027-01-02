data "aws_region" "current" {}
data "aws_caller_identity" "current" {}

resource "random_password" "db" {
  count   = var.db_password == null ? 1 : 0
  length  = 32
  special = false
}

resource "random_password" "trk_token" {
  count   = var.generate_trk_token ? (var.trk_token == null ? 1 : 0) : 0
  length  = 48
  special = false
}

locals {
  db_password        = var.db_password != null ? var.db_password : random_password.db[0].result
  trk_token          = var.generate_trk_token ? (var.trk_token != null ? var.trk_token : random_password.trk_token[0].result) : (var.trk_token != null ? var.trk_token : "")
  s3_bucket_name     = coalesce(var.s3_bucket_name, "${var.name_prefix}-objects")
  trimmed_prefix     = trim(var.s3_object_prefix, "/")
  normalized_prefix  = local.trimmed_prefix == "" ? "" : "${local.trimmed_prefix}/"
  s3_region          = data.aws_region.current.name
  s3_endpoint        = "https://s3.${local.s3_region}.amazonaws.com"
  oidc_issuer_domain = trim(replace(coalesce(var.eks_oidc_issuer_url, "https://oidc.eks.amazonaws.com"), "https://", ""), "/")

  database_url = format(
    "postgresql://%s:%s@%s:%d/%s?sslmode=%s",
    replace(urlencode(var.db_username), "+", "%20"),
    replace(urlencode(local.db_password), "+", "%20"),
    aws_db_instance.postgres.address,
    aws_db_instance.postgres.port,
    replace(urlencode(var.db_name), "+", "%20"),
    var.postgres_ssl_mode,
  )

  common_tags = merge(
    {
      "app.kubernetes.io/name"       = "experiment-tracker"
      "app.kubernetes.io/managed-by" = "opentofu"
    },
    var.tags,
  )
}

# ------------------------------------------------------------------------------
# RDS PostgreSQL 17 (Encrypted at Rest, TLS Forced, PITR Enabled)
# ------------------------------------------------------------------------------

resource "aws_db_subnet_group" "postgres" {
  name        = "${var.name_prefix}-pg"
  description = "Private subnets for ${var.name_prefix} experiment-tracker PostgreSQL 17"
  subnet_ids  = var.subnet_ids
  tags        = local.common_tags
}

resource "aws_security_group" "rds" {
  name        = "${var.name_prefix}-rds-pg"
  description = "Least-privilege PostgreSQL 5432 access for ${var.name_prefix} experiment-tracker"
  vpc_id      = var.vpc_id

  dynamic "ingress" {
    for_each = length(var.allowed_cidr_blocks) > 0 ? [1] : []
    content {
      description = "PostgreSQL TLS from allowed private CIDRs"
      from_port   = 5432
      to_port     = 5432
      protocol    = "tcp"
      cidr_blocks = var.allowed_cidr_blocks
    }
  }

  dynamic "ingress" {
    for_each = length(var.allowed_security_group_ids) > 0 ? [1] : []
    content {
      description     = "PostgreSQL TLS from allowed security groups"
      from_port       = 5432
      to_port         = 5432
      protocol        = "tcp"
      security_groups = var.allowed_security_group_ids
    }
  }

  tags = merge(local.common_tags, {
    Name = "${var.name_prefix}-rds-pg"
  })
}

resource "aws_db_parameter_group" "postgres17" {
  name_prefix = "${var.name_prefix}-pg17-"
  family      = "postgres17"
  description = "Enforces TLS connections (rds.force_ssl = 1) for experiment-tracker PostgreSQL 17"

  parameter {
    name  = "rds.force_ssl"
    value = "1"
  }

  tags = local.common_tags

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_db_instance" "postgres" {
  identifier     = "${var.name_prefix}-pg"
  engine         = "postgres"
  engine_version = var.postgres_engine_version
  instance_class = var.db_instance_class

  allocated_storage     = var.db_allocated_storage
  max_allocated_storage = var.db_max_allocated_storage > 0 ? var.db_max_allocated_storage : null
  storage_type          = var.db_storage_type
  storage_encrypted     = true
  kms_key_id            = var.rds_kms_key_arn

  db_name  = var.db_name
  username = var.db_username
  password = local.db_password
  port     = 5432

  db_subnet_group_name   = aws_db_subnet_group.postgres.name
  vpc_security_group_ids = [aws_security_group.rds.id]
  parameter_group_name   = aws_db_parameter_group.postgres17.name
  publicly_accessible    = false
  multi_az               = var.multi_az

  backup_retention_period    = var.backup_retention_period
  backup_window              = var.backup_window
  maintenance_window         = var.maintenance_window
  copy_tags_to_snapshot      = true
  auto_minor_version_upgrade = true
  deletion_protection        = var.deletion_protection
  skip_final_snapshot        = var.skip_final_snapshot
  final_snapshot_identifier  = var.skip_final_snapshot ? null : "${var.name_prefix}-pg-final"
  apply_immediately          = var.apply_immediately

  performance_insights_enabled    = var.performance_insights_enabled
  performance_insights_kms_key_id = var.performance_insights_enabled ? var.rds_kms_key_arn : null

  tags = local.common_tags

  lifecycle {
    precondition {
      condition     = var.generate_trk_token ? true : var.trk_token != null
      error_message = "trk_token must be provided when generate_trk_token = false."
    }
  }
}

# ------------------------------------------------------------------------------
# S3 Bucket (Versioning, Public Access Block, BucketOwnerEnforced, SSE/KMS, TLS-only, Lifecycle)
# ------------------------------------------------------------------------------

resource "aws_s3_bucket" "objects" {
  bucket        = local.s3_bucket_name
  force_destroy = var.s3_force_destroy
  tags          = local.common_tags
}

resource "aws_s3_bucket_ownership_controls" "objects" {
  bucket = aws_s3_bucket.objects.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_public_access_block" "objects" {
  bucket = aws_s3_bucket.objects.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "objects" {
  bucket = aws_s3_bucket.objects.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "objects" {
  bucket = aws_s3_bucket.objects.id

  rule {
    bucket_key_enabled = true

    apply_server_side_encryption_by_default {
      sse_algorithm     = var.s3_kms_key_arn != null ? "aws:kms" : "AES256"
      kms_master_key_id = var.s3_kms_key_arn
    }
  }
}

data "aws_iam_policy_document" "s3_tls_only" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    resources = [
      aws_s3_bucket.objects.arn,
      "${aws_s3_bucket.objects.arn}/*",
    ]

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "tls_only" {
  bucket = aws_s3_bucket.objects.id
  policy = data.aws_iam_policy_document.s3_tls_only.json

  depends_on = [
    aws_s3_bucket_public_access_block.objects,
    aws_s3_bucket_ownership_controls.objects,
  ]
}

resource "aws_s3_bucket_lifecycle_configuration" "objects" {
  bucket = aws_s3_bucket.objects.id

  rule {
    id     = "abort-multipart-and-expire-noncurrent"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = var.abort_incomplete_multipart_days
    }

    noncurrent_version_expiration {
      noncurrent_days = var.noncurrent_version_expiration_days
    }

    dynamic "transition" {
      for_each = var.transition_to_ia_days != null ? [var.transition_to_ia_days] : []
      content {
        days          = transition.value
        storage_class = "STANDARD_IA"
      }
    }
  }

  depends_on = [aws_s3_bucket_versioning.objects]
}

# ------------------------------------------------------------------------------
# Optional S3 Cross-Region Replication (CRR)
# ------------------------------------------------------------------------------

data "aws_iam_policy_document" "s3_crr_assume_role" {
  count = var.crr_destination_bucket_arn != null ? 1 : 0

  statement {
    sid     = "AllowS3ReplicationAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["s3.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = [aws_s3_bucket.objects.arn]
    }
  }
}

resource "aws_iam_role" "s3_crr" {
  count              = var.crr_destination_bucket_arn != null ? 1 : 0
  name               = "${var.name_prefix}-s3-crr"
  assume_role_policy = data.aws_iam_policy_document.s3_crr_assume_role[0].json
  tags               = local.common_tags
}

data "aws_iam_policy_document" "s3_crr" {
  count = var.crr_destination_bucket_arn != null ? 1 : 0

  statement {
    sid    = "ReadSourceBucketReplicationConfig"
    effect = "Allow"
    actions = [
      "s3:GetReplicationConfiguration",
      "s3:ListBucket",
    ]
    resources = [aws_s3_bucket.objects.arn]
  }

  statement {
    sid    = "ReadSourceObjectVersions"
    effect = "Allow"
    actions = [
      "s3:GetObjectVersionForReplication",
      "s3:GetObjectVersionAcl",
      "s3:GetObjectVersionTagging",
    ]
    resources = ["${aws_s3_bucket.objects.arn}/*"]
  }

  statement {
    sid    = "ReplicateToDestinationBucket"
    effect = "Allow"
    actions = [
      "s3:ReplicateObject",
      "s3:ReplicateDelete",
      "s3:ReplicateTags",
    ]
    resources = ["${var.crr_destination_bucket_arn}/*"]
  }

  dynamic "statement" {
    for_each = var.s3_kms_key_arn != null ? [var.s3_kms_key_arn] : []
    content {
      sid       = "DecryptSourceKmsObjects"
      effect    = "Allow"
      actions   = ["kms:Decrypt", "kms:DescribeKey"]
      resources = [statement.value]
    }
  }

  dynamic "statement" {
    for_each = var.crr_destination_kms_key_arn != null ? [var.crr_destination_kms_key_arn] : []
    content {
      sid       = "EncryptDestinationKmsObjects"
      effect    = "Allow"
      actions   = ["kms:Encrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
      resources = [statement.value]
    }
  }
}

resource "aws_iam_role_policy" "s3_crr" {
  count  = var.crr_destination_bucket_arn != null ? 1 : 0
  name   = "${var.name_prefix}-s3-crr"
  role   = aws_iam_role.s3_crr[0].id
  policy = data.aws_iam_policy_document.s3_crr[0].json
}

resource "aws_s3_bucket_replication_configuration" "crr" {
  count  = var.crr_destination_bucket_arn != null ? 1 : 0
  bucket = aws_s3_bucket.objects.id
  role   = aws_iam_role.s3_crr[0].arn

  rule {
    id     = "cross-region-dr-replication"
    status = "Enabled"

    filter {}

    delete_marker_replication {
      status = "Enabled"
    }

    dynamic "source_selection_criteria" {
      for_each = var.s3_kms_key_arn != null ? [1] : []
      content {
        sse_kms_encrypted_objects {
          status = "Enabled"
        }
      }
    }

    destination {
      bucket        = var.crr_destination_bucket_arn
      storage_class = var.crr_destination_storage_class

      dynamic "encryption_configuration" {
        for_each = var.crr_destination_kms_key_arn != null ? [var.crr_destination_kms_key_arn] : []
        content {
          replica_kms_key_id = encryption_configuration.value
        }
      }
    }
  }

  depends_on = [aws_s3_bucket_versioning.objects]

  lifecycle {
    precondition {
      condition     = var.s3_kms_key_arn == null ? true : (var.crr_destination_kms_key_arn == null ? false : trimspace(var.crr_destination_kms_key_arn) != "")
      error_message = "crr_destination_kms_key_arn must be provided when both crr_destination_bucket_arn and s3_kms_key_arn are configured."
    }
  }
}

# ------------------------------------------------------------------------------
# Least-Privilege EKS IRSA IAM Role (No s3:CreateBucket)
# ------------------------------------------------------------------------------

data "aws_iam_policy_document" "irsa_assume_role" {
  count = var.enable_irsa ? 1 : 0

  statement {
    sid     = "AllowEksOidcServiceAccountAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [coalesce(var.eks_oidc_provider_arn, "arn:aws:iam::000000000000:oidc-provider/oidc.eks.amazonaws.com")]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_issuer_domain}:aud"
      values   = ["sts.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_issuer_domain}:sub"
      values   = ["system:serviceaccount:${var.kubernetes_namespace}:${var.kubernetes_service_account_name}"]
    }
  }
}

resource "aws_iam_role" "irsa" {
  count              = var.enable_irsa ? 1 : 0
  name               = "${var.name_prefix}-eks-irsa"
  description        = "Least-privilege S3 object access for experiment-tracker (${var.kubernetes_namespace}/${var.kubernetes_service_account_name})"
  assume_role_policy = data.aws_iam_policy_document.irsa_assume_role[0].json
  tags               = local.common_tags

  lifecycle {
    precondition {
      condition = (
        (var.eks_oidc_provider_arn == null ? false : trimspace(var.eks_oidc_provider_arn) != "") &&
        (var.eks_oidc_issuer_url == null ? false : trimspace(var.eks_oidc_issuer_url) != "")
      )
      error_message = "eks_oidc_provider_arn and eks_oidc_issuer_url must both be non-empty when enable_irsa = true."
    }
  }
}

data "aws_iam_policy_document" "irsa_s3" {
  count = var.enable_irsa ? 1 : 0

  statement {
    sid       = "ListObjectsInBucket"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.objects.arn]

    dynamic "condition" {
      for_each = local.normalized_prefix != "" ? [local.normalized_prefix] : []
      content {
        test     = "StringLike"
        variable = "s3:prefix"
        values = [
          local.trimmed_prefix,
          "${condition.value}*",
        ]
      }
    }
  }

  # Deliberately omits s3:CreateBucket so runtime errors never trigger uncontrolled bucket creation.
  statement {
    sid    = "ReadWriteSegmentAndBlobObjects"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${aws_s3_bucket.objects.arn}/${local.normalized_prefix}*"]
  }

  dynamic "statement" {
    for_each = var.s3_kms_key_arn != null ? [var.s3_kms_key_arn] : []
    content {
      sid    = "UseBucketKmsKey"
      effect = "Allow"
      actions = [
        "kms:GenerateDataKey",
        "kms:Decrypt",
        "kms:DescribeKey",
      ]
      resources = [statement.value]
    }
  }
}

resource "aws_iam_role_policy" "irsa_s3" {
  count  = var.enable_irsa ? 1 : 0
  name   = "${var.name_prefix}-s3-access"
  role   = aws_iam_role.irsa[0].id
  policy = data.aws_iam_policy_document.irsa_s3[0].json
}

# ------------------------------------------------------------------------------
# Optional AWS Secrets Manager Secret
# ------------------------------------------------------------------------------

resource "aws_secretsmanager_secret" "trk" {
  count                   = var.create_secrets_manager_secret ? 1 : 0
  name                    = "${var.name_prefix}/experiment-tracker"
  description             = "Credentials and storage configuration for ${var.name_prefix} experiment-tracker"
  kms_key_id              = var.secrets_manager_kms_key_id
  recovery_window_in_days = var.secrets_manager_recovery_window_in_days
  tags                    = local.common_tags
}

resource "aws_secretsmanager_secret_version" "trk" {
  count     = var.create_secrets_manager_secret ? 1 : 0
  secret_id = aws_secretsmanager_secret.trk[0].id

  secret_string = jsonencode({
    TRK_TOKEN         = local.trk_token
    TRK_DATABASE_URL  = local.database_url
    TRK_S3_ENDPOINT   = local.s3_endpoint
    TRK_S3_BUCKET     = aws_s3_bucket.objects.bucket
    TRK_S3_REGION     = local.s3_region
    TRK_S3_PREFIX     = local.normalized_prefix
    IRSA_IAM_ROLE_ARN = var.enable_irsa ? aws_iam_role.irsa[0].arn : ""
  })
}
