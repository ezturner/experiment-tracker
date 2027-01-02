mock_provider "aws" {
  mock_data "aws_region" {
    defaults = {
      name = "us-west-2"
    }
  }

  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "123456789012"
    }
  }

  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}"
    }
  }

  mock_resource "aws_iam_role" {
    defaults = {
      arn = "arn:aws:iam::123456789012:role/trk-prod-mock-role"
    }
  }
}

mock_provider "random" {}

variables {
  name_prefix                = "trk-prod"
  vpc_id                     = "vpc-0123456789abcdef0"
  subnet_ids                 = ["subnet-01111111111111111", "subnet-02222222222222222"]
  allowed_security_group_ids = ["sg-0123456789abcdef0"]
  eks_oidc_provider_arn      = "arn:aws:iam::123456789012:oidc-provider/oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE0123456789ABCDEF"
  eks_oidc_issuer_url        = "https://oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE0123456789ABCDEF"
}

run "rds_pg17_s3_hardening_and_least_privilege_irsa" {
  command = plan

  assert {
    condition     = contains([for p in aws_db_parameter_group.postgres17.parameter : "${p.name}=${p.value}"], "rds.force_ssl=1")
    error_message = "RDS PostgreSQL 17 parameter group must enforce rds.force_ssl = 1."
  }

  assert {
    condition     = aws_db_instance.postgres.storage_encrypted == true && aws_db_instance.postgres.deletion_protection == true && aws_db_instance.postgres.publicly_accessible == false
    error_message = "RDS PostgreSQL 17 must enable storage encryption, deletion protection, and private-only access."
  }

  assert {
    condition     = aws_db_instance.postgres.backup_retention_period == 14
    error_message = "RDS PostgreSQL 17 must retain automated PITR backups for 14 days by default."
  }

  assert {
    condition = (
      aws_s3_bucket_public_access_block.objects.block_public_acls == true &&
      aws_s3_bucket_public_access_block.objects.block_public_policy == true &&
      aws_s3_bucket_public_access_block.objects.ignore_public_acls == true &&
      aws_s3_bucket_public_access_block.objects.restrict_public_buckets == true
    )
    error_message = "S3 public access block must enforce all 4 protections."
  }

  assert {
    condition     = [for v in aws_s3_bucket_versioning.objects.versioning_configuration : v.status][0] == "Enabled"
    error_message = "S3 bucket versioning must be Enabled."
  }

  assert {
    condition     = !contains(flatten([for s in data.aws_iam_policy_document.irsa_s3[0].statement : s.actions]), "s3:CreateBucket")
    error_message = "Least-privilege IRSA policy must never grant s3:CreateBucket."
  }

  assert {
    condition     = contains(flatten([for s in data.aws_iam_policy_document.irsa_s3[0].statement : s.actions]), "s3:GetObject") && contains(flatten([for s in data.aws_iam_policy_document.irsa_s3[0].statement : s.actions]), "s3:PutObject")
    error_message = "IRSA policy must grant s3:GetObject and s3:PutObject."
  }

  assert {
    condition     = output.s3_endpoint == "https://s3.us-west-2.amazonaws.com" && output.s3_bucket_name == "trk-prod-objects"
    error_message = "Expected regional S3 endpoint and default bucket name."
  }
}

run "kms_and_crr_with_destination_kms_key" {
  command = plan

  variables {
    s3_kms_key_arn              = "arn:aws:kms:us-west-2:123456789012:key/11111111-1111-1111-1111-111111111111"
    crr_destination_bucket_arn  = "arn:aws:s3:::trk-prod-dr-objects"
    crr_destination_kms_key_arn = "arn:aws:kms:us-east-1:123456789012:key/22222222-2222-2222-2222-222222222222"
  }

  assert {
    condition     = length(aws_s3_bucket_replication_configuration.crr) == 1
    error_message = "Expected CRR replication configuration to be planned."
  }

  assert {
    condition     = contains(flatten([for s in data.aws_iam_policy_document.irsa_s3[0].statement : s.actions]), "kms:GenerateDataKey")
    error_message = "Expected IRSA policy to include KMS permissions when s3_kms_key_arn is set."
  }
}

run "reject_kms_crr_without_destination_kms_key" {
  command = plan

  variables {
    s3_kms_key_arn              = "arn:aws:kms:us-west-2:123456789012:key/11111111-1111-1111-1111-111111111111"
    crr_destination_bucket_arn  = "arn:aws:s3:::trk-prod-dr-objects"
    crr_destination_kms_key_arn = null
  }

  expect_failures = [
    aws_s3_bucket_replication_configuration.crr,
  ]
}

run "reject_irsa_without_oidc_provider" {
  command = plan

  variables {
    enable_irsa           = true
    eks_oidc_provider_arn = null
  }

  expect_failures = [
    aws_iam_role.irsa,
  ]
}

run "reject_single_subnet_rds" {
  command = plan

  variables {
    subnet_ids = ["subnet-01111111111111111"]
  }

  expect_failures = [
    var.subnet_ids,
  ]
}

run "reject_non_pg17_version" {
  command = plan

  variables {
    postgres_engine_version = "16.4"
  }

  expect_failures = [
    var.postgres_engine_version,
  ]
}
