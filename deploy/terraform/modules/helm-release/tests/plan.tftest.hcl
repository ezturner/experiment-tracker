mock_provider "helm" {}

run "default_cluster_values_and_contract" {
  command = plan

  assert {
    condition     = yamldecode(output.helm_values_yaml).mode == "cluster"
    error_message = "Expected default mode to be 'cluster'."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).replicaCount == 3
    error_message = "Expected default replicaCount to be 3."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).router.replicaCount == 2
    error_message = "Expected default router.replicaCount to be 2."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).serviceAccount.create == true
    error_message = "Expected serviceAccount.create to default to true."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).s3.authMode == "secret"
    error_message = "Expected s3.authMode to default to 'secret'."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).emptyDir.sizeLimit == "20Gi"
    error_message = "Expected emptyDir.sizeLimit to default to '20Gi'."
  }
}

run "full_wave2_typed_contract_and_secret_isolation" {
  command = plan

  variables {
    release_name     = "tracker"
    namespace        = "experiments"
    mode             = "cluster"
    replica_count    = 3
    existing_secret  = "trk-credentials"
    database_schema  = "trk_prod"
    image_repository = "ghcr.io/example-org/experiment-tracker"
    image_tag        = "0.2.0"

    service_account = {
      create                          = true
      name                            = "experiment-tracker"
      automount_service_account_token = true
      annotations = {
        "eks.amazonaws.com/role-arn" = "arn:aws:iam::123456789012:role/trk-irsa"
      }
      labels = {
        "team" = "ml-infra"
      }
    }

    s3 = {
      auth_mode            = "irsa"
      endpoint             = "https://s3.us-west-2.amazonaws.com"
      bucket               = "trk-prod-objects"
      region               = "us-west-2"
      prefix               = ""
      virtual_hosted_style = true
      allow_http           = false
      create_bucket        = false
      sse                  = "aws:kms"
      sse_kms_key_id       = "arn:aws:kms:us-west-2:123456789012:key/11111111-2222-3333-4444-555555555555"
    }

    tls_ca_bundle = {
      config_map_name = "trk-rds-ca-bundle"
      key             = "ca.crt"
    }

    empty_dir = {
      size_limit     = "40Gi"
      tmp_size_limit = "2Gi"
    }

    graceful_shutdown = {
      pre_stop_seconds                 = 5
      termination_grace_period_seconds = 60
    }

    metrics = {
      enabled = true
      port    = 9090
    }

    router_metrics = {
      enabled = true
      port    = 8404
    }

    router_trusted_proxy_cidrs = ["10.0.0.0/8", "172.16.0.0/12"]

    router_autoscaling = {
      enabled                           = true
      min_replicas                      = 2
      max_replicas                      = 8
      target_cpu_utilization_percentage = 70
    }

    service_monitor = {
      enabled        = true
      interval       = "15s"
      scrape_timeout = "5s"
      namespace      = "monitoring"
      labels         = { release = "kube-prometheus-stack" }
    }

    prometheus_rule = {
      enabled               = true
      namespace             = "monitoring"
      labels                = { release = "kube-prometheus-stack" }
      default_rules_enabled = true
    }

    ingress = {
      enabled    = true
      class_name = "nginx"
      annotations = {
        "nginx.ingress.kubernetes.io/proxy-buffering"    = "off"
        "nginx.ingress.kubernetes.io/proxy-read-timeout" = "3600"
      }
      hosts = [
        {
          host  = "trk.example.com"
          paths = [{ path = "/", path_type = "Prefix" }]
        },
      ]
      tls = [
        {
          secret_name = "trk-tls"
          hosts       = ["trk.example.com"]
        },
      ]
    }

    gateway = {
      enabled = true
      parent_refs = [
        {
          name      = "prod-gateway"
          namespace = "gateway-system"
          port      = 443
        },
      ]
      hostnames = ["trk.example.com"]
      timeouts = {
        request         = "0s"
        backend_request = "0s"
      }
    }

    network_policy = {
      enabled              = true
      egress_s3_ports      = [443, 9000]
      egress_postgres_port = 25060
    }

    disruption = {
      enabled       = true
      min_available = "50%"
    }

    backup = {
      enabled            = true
      schedule           = "0 3 * * *"
      command            = ["/usr/local/bin/trk"]
      args               = ["store", "backup", "--output", "/backup"]
      image_repository   = "ghcr.io/example-org/experiment-tracker-ops"
      image_tag          = "0.2.0"
      concurrency_policy = "Forbid"
      existing_claim     = "trk-backups-pvc"
      pod_labels = {
        "azure.workload.identity/use" = "true"
      }
      extra_env = [
        {
          name  = "TRK_BACKUP_ENV"
          value = "production"
        },
      ]
    }

    extra_env = [
      {
        name  = "RUST_LOG"
        value = "info"
      },
    ]

    sensitive_set = {
      "podAnnotations.checksum/external-secret" = "SUPER_SECRET_NEVER_IN_YAML_789"
    }
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).s3.authMode == "irsa"
    error_message = "Expected s3.authMode to equal 'irsa'."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).serviceAccount.automountServiceAccountToken == true
    error_message = "Expected serviceAccount.automountServiceAccountToken to be true."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).networkPolicy.egress.s3Ports == [443, 9000]
    error_message = "Expected networkPolicy.egress.s3Ports to equal [443, 9000]."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).networkPolicy.egress.postgresPort == 25060
    error_message = "Expected networkPolicy.egress.postgresPort to equal 25060."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).disruption.minAvailable == "50%"
    error_message = "Expected percentage disruption.minAvailable to remain '50%'."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).router.autoscaling.targetCPUUtilizationPercentage == 70
    error_message = "Expected router.autoscaling.targetCPUUtilizationPercentage to equal 70."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).backup.enabled == true && yamldecode(output.helm_values_yaml).backup.podLabels["azure.workload.identity/use"] == "true" && yamldecode(output.helm_values_yaml).backup.extraEnv[0].name == "TRK_BACKUP_ENV"
    error_message = "Expected backup.enabled, backup.podLabels, and backup.extraEnv to render in helm_values_yaml."
  }

  assert {
    condition = contains(
      [for s in nonsensitive(helm_release.experiment_tracker.set_sensitive) : "${s.name}=${s.value}"],
      "podAnnotations.checksum/external-secret=SUPER_SECRET_NEVER_IN_YAML_789",
    )
    error_message = "Expected helm_release.experiment_tracker.set_sensitive to contain the valid chart key path and secret value."
  }

  assert {
    condition     = !strcontains(output.helm_values_yaml, "SUPER_SECRET_NEVER_IN_YAML_789") && !strcontains(output.helm_values_yaml, "checksum/external-secret")
    error_message = "sensitive_set entries must never leak into helm_values_yaml."
  }
}

run "numeric_disruption_coerced_to_integer" {
  command = plan

  variables {
    disruption = {
      enabled         = true
      max_unavailable = "2"
    }
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).disruption.maxUnavailable == 2
    error_message = "Expected integer string disruption.max_unavailable to encode as YAML integer 2."
  }
}

run "reject_single_writer_multi_replica" {
  command = plan

  variables {
    mode          = "sqlite"
    replica_count = 2
  }

  expect_failures = [
    helm_release.experiment_tracker,
  ]
}

run "reject_cluster_with_sqlite_catalog" {
  command = plan

  variables {
    mode = "cluster"
    backends = {
      catalog = "sqlite"
    }
  }

  expect_failures = [
    helm_release.experiment_tracker,
  ]
}

run "reject_cluster_with_local_blobs" {
  command = plan

  variables {
    mode = "cluster"
    backends = {
      blobs = "local"
    }
  }

  expect_failures = [
    helm_release.experiment_tracker,
  ]
}

run "reject_service_monitor_without_metrics" {
  command = plan

  variables {
    metrics        = { enabled = false }
    router_metrics = { enabled = false }
    service_monitor = {
      enabled = true
    }
  }

  expect_failures = [
    helm_release.experiment_tracker,
  ]
}

run "reject_backup_without_command" {
  command = plan

  variables {
    backup = {
      enabled  = true
      schedule = "0 3 * * *"
      command  = []
    }
  }

  expect_failures = [
    helm_release.experiment_tracker,
  ]
}

run "reject_mutually_exclusive_disruption" {
  command = plan

  variables {
    disruption = {
      enabled         = true
      min_available   = "1"
      max_unavailable = "50%"
    }
  }

  expect_failures = [
    helm_release.experiment_tracker,
  ]
}

run "reject_irsa_with_automount_disabled" {
  command = plan

  variables {
    s3 = {
      auth_mode = "irsa"
    }
    service_account = {
      create                          = true
      automount_service_account_token = false
    }
  }

  expect_failures = [
    helm_release.experiment_tracker,
  ]
}

run "reject_ingress_without_hosts" {
  command = plan

  variables {
    ingress = {
      enabled = true
      hosts   = []
    }
  }

  expect_failures = [
    helm_release.experiment_tracker,
  ]
}

run "reject_gateway_without_parent_refs" {
  command = plan

  variables {
    gateway = {
      enabled     = true
      parent_refs = []
    }
  }

  expect_failures = [
    helm_release.experiment_tracker,
  ]
}

run "reject_multiple_ca_bundle_sources" {
  command = plan

  variables {
    tls_ca_bundle = {
      config_map_name = "ca-cm"
      secret_name     = "ca-secret"
    }
  }

  expect_failures = [
    helm_release.experiment_tracker,
  ]
}

run "reject_router_autoscaling_outside_cluster" {
  command = plan

  variables {
    mode          = "file"
    replica_count = 1
    router_autoscaling = {
      enabled = true
    }
  }

  expect_failures = [
    helm_release.experiment_tracker,
  ]
}

run "reject_scalar_network_policy_peers" {
  command = plan

  variables {
    network_policy = {
      enabled     = true
      postgres_to = ["10.0.0.0/8"]
    }
  }

  expect_failures = [
    var.network_policy,
  ]
}
