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
      arn = "arn:aws:iam::123456789012:role/trk-prod-eks-irsa"
    }
  }
}

mock_provider "kubernetes" {}
mock_provider "helm" {}
mock_provider "random" {}

variables {
  aws_region                  = "us-west-2"
  name_prefix                 = "trk-prod"
  vpc_id                      = "vpc-0123456789abcdef0"
  private_subnet_ids          = ["subnet-01111111111111111", "subnet-02222222222222222"]
  eks_node_security_group_ids = ["sg-0123456789abcdef0"]
  eks_oidc_provider_arn       = "arn:aws:iam::123456789012:oidc-provider/oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE0123456789ABCDEF"
  eks_oidc_issuer_url         = "https://oidc.eks.us-west-2.amazonaws.com/id/EXAMPLE0123456789ABCDEF"
}

run "keyless_irsa_typed_helm_values" {
  command = apply

  variables {
    enable_keyless_irsa    = true
    enable_metrics         = true
    enable_service_monitor = true
    enable_network_policy  = true
    rds_ca_bundle_pem      = "-----BEGIN CERTIFICATE-----\nMIIB...\n-----END CERTIFICATE-----\n"
    postgres_ssl_mode      = "verify-full"
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).s3.authMode == "irsa"
    error_message = "Expected s3.authMode = 'irsa' when enable_keyless_irsa = true."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).serviceAccount.automountServiceAccountToken == true
    error_message = "Expected serviceAccount.automountServiceAccountToken = true for keyless IRSA."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).serviceAccount.annotations["eks.amazonaws.com/role-arn"] == "arn:aws:iam::123456789012:role/trk-prod-eks-irsa"
    error_message = "Expected IRSA role ARN annotated on ServiceAccount."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).tls.caBundle.configMapName == "trk-rds-ca-bundle"
    error_message = "Expected RDS CA bundle ConfigMap wired into tls.caBundle."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).serviceMonitor.enabled == true && yamldecode(output.helm_values_yaml).networkPolicy.enabled == true
    error_message = "Expected ServiceMonitor and NetworkPolicy enabled."
  }
}

run "static_secret_mode_with_explicit_s3_keys" {
  command = plan

  variables {
    enable_keyless_irsa = false
    s3_access_key       = "AKIAEXAMPLE123456789"
    s3_secret_key       = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
  }

  assert {
    condition     = output.s3_bucket_name == "trk-prod-objects"
    error_message = "Expected S3 bucket name trk-prod-objects."
  }
}

run "reject_missing_static_keys_when_keyless_irsa_disabled" {
  command = plan

  variables {
    enable_keyless_irsa = false
    s3_access_key       = null
    s3_secret_key       = null
  }

  expect_failures = [
    kubernetes_secret_v1.credentials,
  ]
}

run "reject_backup_without_command" {
  command = plan

  variables {
    enable_keyless_irsa = true
    backup = {
      enabled  = true
      schedule = "0 3 * * *"
      command  = []
    }
  }

  expect_failures = [
    var.backup,
  ]
}
