locals {
  resolved_chart = (
    var.chart_repository != null
    ? var.chart_name
    : (
      (var.chart_path == null ? false : trimspace(var.chart_path) != "")
      ? var.chart_path
      : "${path.module}/../../../../charts/experiment-tracker"
    )
  )

  server_limits = merge(
    { memory = var.resources.limits.memory },
    var.resources.limits.cpu != null ? { cpu = var.resources.limits.cpu } : {},
  )

  router_limits = merge(
    { memory = var.router_resources.limits.memory },
    var.router_resources.limits.cpu != null ? { cpu = var.router_resources.limits.cpu } : {},
  )

  effective_backend_catalog        = var.backends.catalog != null ? var.backends.catalog : ""
  effective_backend_blobs          = var.backends.blobs != null ? var.backends.blobs : ""
  effective_backend_nvme_cache_mib = var.backends.nvme_cache_mib != null ? var.backends.nvme_cache_mib : 0

  disruption_min_is_pct = var.disruption.min_available == null ? false : endswith(var.disruption.min_available, "%")
  disruption_min_is_int = var.disruption.min_available == null ? false : !endswith(var.disruption.min_available, "%")
  disruption_max_is_pct = var.disruption.max_unavailable == null ? false : endswith(var.disruption.max_unavailable, "%")
  disruption_max_is_int = var.disruption.max_unavailable == null ? false : !endswith(var.disruption.max_unavailable, "%")

  disruption_rendered = merge(
    { enabled = var.disruption.enabled },
    var.disruption.min_available == null ? { minAvailable = null } : {},
    local.disruption_min_is_pct ? { minAvailable = var.disruption.min_available } : {},
    local.disruption_min_is_int ? { minAvailable = tonumber(var.disruption.min_available) } : {},
    var.disruption.max_unavailable == null ? { maxUnavailable = null } : {},
    local.disruption_max_is_pct ? { maxUnavailable = var.disruption.max_unavailable } : {},
    local.disruption_max_is_int ? { maxUnavailable = tonumber(var.disruption.max_unavailable) } : {},
  )

  extra_env_rendered = [
    for item in var.extra_env : merge(
      { name = item.name },
      item.value != null ? { value = item.value } : {},
      item.secret_key_ref != null ? {
        valueFrom = {
          secretKeyRef = merge(
            {
              name = item.secret_key_ref.name
              key  = item.secret_key_ref.key
            },
            item.secret_key_ref.optional != null ? { optional = item.secret_key_ref.optional } : {},
          )
        }
      } : {},
      item.config_map_key_ref != null ? {
        valueFrom = {
          configMapKeyRef = merge(
            {
              name = item.config_map_key_ref.name
              key  = item.config_map_key_ref.key
            },
            item.config_map_key_ref.optional != null ? { optional = item.config_map_key_ref.optional } : {},
          )
        }
      } : {},
    )
  ]

  backup_extra_env_rendered = [
    for item in var.backup.extra_env : merge(
      { name = item.name },
      item.value != null ? { value = item.value } : {},
      item.secret_key_ref != null ? {
        valueFrom = {
          secretKeyRef = merge(
            {
              name = item.secret_key_ref.name
              key  = item.secret_key_ref.key
            },
            item.secret_key_ref.optional != null ? { optional = item.secret_key_ref.optional } : {},
          )
        }
      } : {},
      item.config_map_key_ref != null ? {
        valueFrom = {
          configMapKeyRef = merge(
            {
              name = item.config_map_key_ref.name
              key  = item.config_map_key_ref.key
            },
            item.config_map_key_ref.optional != null ? { optional = item.config_map_key_ref.optional } : {},
          )
        }
      } : {},
    )
  ]
  ingress_hosts_rendered = [
    for h in var.ingress.hosts : {
      host = h.host
      paths = [
        for p in h.paths : {
          path     = p.path
          pathType = p.path_type
        }
      ]
    }
  ]

  ingress_tls_rendered = [
    for t in var.ingress.tls : merge(
      (t.secret_name == null ? false : trimspace(t.secret_name) != "") ? { secretName = t.secret_name } : {},
      t.hosts != null ? { hosts = t.hosts } : {},
    )
  ]

  gateway_parent_refs_rendered = [
    for ref in var.gateway.parent_refs : merge(
      { name = ref.name },
      ref.namespace != null ? { namespace = ref.namespace } : {},
      ref.section_name != null ? { sectionName = ref.section_name } : {},
      ref.group != null ? { group = ref.group } : {},
      ref.kind != null ? { kind = ref.kind } : {},
      ref.port != null ? { port = ref.port } : {},
    )
  ]

  is_iam_s3_auth = contains(["irsa", "podIdentity", "workloadIdentity"], var.s3.auth_mode)

  ca_bundle_sources_configured = length(compact([
    trimspace(var.tls_ca_bundle.config_map_name),
    trimspace(var.tls_ca_bundle.secret_name),
    trimspace(var.tls_ca_bundle.pem),
  ]))

  base_values = {
    mode         = var.mode
    replicaCount = var.replica_count
    image = {
      repository = var.image_repository
      tag        = var.image_tag
      pullPolicy = var.image_pull_policy
    }
    imagePullSecrets = [for name in var.image_pull_secrets : { name = name }]
    existingSecret   = var.existing_secret
    databaseSchema   = var.database_schema
    serviceAccount = {
      create                       = var.service_account.create
      name                         = var.service_account.name
      automountServiceAccountToken = var.service_account.automount_service_account_token
      annotations                  = var.service_account.annotations
      labels                       = var.service_account.labels
    }
    s3 = {
      authMode           = var.s3.auth_mode
      existingSecret     = var.s3.existing_secret
      endpoint           = var.s3.endpoint
      bucket             = var.s3.bucket
      region             = var.s3.region
      prefix             = var.s3.prefix
      virtualHostedStyle = var.s3.virtual_hosted_style
      allowHttp          = var.s3.allow_http
      createBucket       = var.s3.create_bucket
      sse                = var.s3.sse
      sseKmsKeyId        = var.s3.sse_kms_key_id
    }
    tls = {
      caBundle = {
        configMapName = var.tls_ca_bundle.config_map_name
        secretName    = var.tls_ca_bundle.secret_name
        key           = var.tls_ca_bundle.key
        pem           = var.tls_ca_bundle.pem
      }
    }
    persistence = {
      storageClass = var.persistence_storage_class
      size         = var.persistence_size
    }
    emptyDir = {
      sizeLimit    = var.empty_dir.size_limit
      tmpSizeLimit = var.empty_dir.tmp_size_limit
    }
    liveRingMiB = var.live_ring_mib
    cacheMiB    = var.cache_mib
    backends = {
      catalog      = local.effective_backend_catalog
      blobs        = local.effective_backend_blobs
      nvmeCacheMiB = local.effective_backend_nvme_cache_mib
    }
    metrics = {
      enabled = var.metrics.enabled
      port    = var.metrics.port
    }
    gracefulShutdown = {
      preStopSeconds                = var.graceful_shutdown.pre_stop_seconds
      terminationGracePeriodSeconds = var.graceful_shutdown.termination_grace_period_seconds
    }
    podAnnotations = var.pod_annotations
    podLabels      = var.pod_labels
    extraEnv       = local.extra_env_rendered
    resources = {
      requests = {
        cpu    = var.resources.requests.cpu
        memory = var.resources.requests.memory
      }
      limits = local.server_limits
    }
    router = {
      enabled           = var.router_enabled
      image             = var.router_image
      replicaCount      = var.router_replicas
      clusterDomain     = var.router_cluster_domain
      trustedProxyCidrs = var.router_trusted_proxy_cidrs
      metrics = {
        enabled = var.router_metrics.enabled
        port    = var.router_metrics.port
      }
      autoscaling = {
        enabled                        = var.router_autoscaling.enabled
        minReplicas                    = var.router_autoscaling.min_replicas
        maxReplicas                    = var.router_autoscaling.max_replicas
        targetCPUUtilizationPercentage = var.router_autoscaling.target_cpu_utilization_percentage
      }
      resources = {
        requests = {
          cpu    = var.router_resources.requests.cpu
          memory = var.router_resources.requests.memory
        }
        limits = local.router_limits
      }
    }
    disruption = local.disruption_rendered
    ingress = {
      enabled     = var.ingress.enabled
      className   = var.ingress.class_name
      annotations = var.ingress.annotations
      labels      = var.ingress.labels
      hosts       = local.ingress_hosts_rendered
      tls         = local.ingress_tls_rendered
    }
    gateway = {
      enabled     = var.gateway.enabled
      annotations = var.gateway.annotations
      labels      = var.gateway.labels
      parentRefs  = local.gateway_parent_refs_rendered
      hostnames   = var.gateway.hostnames
      timeouts = {
        request        = var.gateway.timeouts.request
        backendRequest = var.gateway.timeouts.backend_request
      }
    }
    networkPolicy = {
      enabled     = var.network_policy.enabled
      ingressFrom = var.network_policy.ingress_from
      metricsFrom = var.network_policy.metrics_from
      dnsTo       = var.network_policy.dns_to
      egress = {
        s3Ports      = var.network_policy.egress_s3_ports
        s3To         = var.network_policy.s3_to
        postgresPort = var.network_policy.egress_postgres_port
        postgresTo   = var.network_policy.postgres_to
      }
      extraEgress = var.network_policy.extra_egress
    }
    serviceMonitor = {
      enabled       = var.service_monitor.enabled
      namespace     = var.service_monitor.namespace
      labels        = var.service_monitor.labels
      annotations   = var.service_monitor.annotations
      interval      = var.service_monitor.interval
      scrapeTimeout = var.service_monitor.scrape_timeout
      honorLabels   = var.service_monitor.honor_labels
    }
    prometheusRule = {
      enabled     = var.prometheus_rule.enabled
      namespace   = var.prometheus_rule.namespace
      labels      = var.prometheus_rule.labels
      annotations = var.prometheus_rule.annotations
      defaultRules = {
        enabled = var.prometheus_rule.default_rules_enabled
      }
    }
    backup = {
      enabled            = var.backup.enabled
      schedule           = var.backup.schedule
      concurrencyPolicy  = var.backup.concurrency_policy
      serviceAccountName = var.backup.service_account_name
      sourcePvcName      = var.backup.source_pvc_name
      image = {
        repository = var.backup.image_repository
        tag        = var.backup.image_tag
        pullPolicy = var.backup.image_pull_policy
      }
      command = var.backup.command
      args    = var.backup.args
      persistence = {
        existingClaim = var.backup.existing_claim
        mountPath     = var.backup.mount_path
      }
      podAnnotations = var.backup.pod_annotations
      podLabels      = var.backup.pod_labels
      extraEnv       = local.backup_extra_env_rendered
    }
  }

  helm_values_yaml = yamlencode(local.base_values)
}

resource "helm_release" "experiment_tracker" {
  name             = var.release_name
  namespace        = var.namespace
  create_namespace = var.create_namespace

  repository = var.chart_repository
  chart      = local.resolved_chart
  version    = var.chart_version

  atomic          = var.atomic
  cleanup_on_fail = var.cleanup_on_fail
  wait            = var.wait
  timeout         = var.timeout_seconds

  values = concat([local.helm_values_yaml], var.extra_values)

  # Sensitive values are strictly isolated inside set_sensitive blocks (never plain set or values).
  dynamic "set_sensitive" {
    for_each = nonsensitive(toset(keys(var.sensitive_set)))
    content {
      name  = set_sensitive.value
      value = var.sensitive_set[set_sensitive.value]
    }
  }

  lifecycle {
    precondition {
      condition     = var.mode == "cluster" || var.replica_count == 1
      error_message = "Single-writer storage modes ('file', 'sqlite', 'local') require replica_count = 1."
    }
    precondition {
      condition = (
        (var.mode == "cluster" || var.replica_count > 1)
        ? contains(["", "postgres", "postgres-cluster"], local.effective_backend_catalog)
        : true
      )
      error_message = "Cluster mode or replica_count > 1 requires a shared PostgreSQL catalog (backends.catalog must be '', 'postgres', or 'postgres-cluster', never 'file' or 'sqlite')."
    }
    precondition {
      condition = (
        (var.mode == "cluster" || var.replica_count > 1)
        ? local.effective_backend_blobs != "local"
        : true
      )
      error_message = "Cluster mode or replica_count > 1 uses ephemeral pod storage and cannot use backends.blobs = 'local'."
    }
    precondition {
      condition     = !(var.disruption.min_available != null && var.disruption.max_unavailable != null)
      error_message = "disruption.min_available and disruption.max_unavailable are mutually exclusive; set at most one."
    }
    precondition {
      condition = (
        local.is_iam_s3_auth
        ? (var.service_account.automount_service_account_token == null ? true : var.service_account.automount_service_account_token)
        : true
      )
      error_message = "s3.auth_mode in ['irsa', 'podIdentity', 'workloadIdentity'] requires a projected OIDC token and forbids service_account.automount_service_account_token = false."
    }
    precondition {
      condition = (
        local.is_iam_s3_auth
        ? (var.service_account.create || trimspace(var.service_account.name) != "")
        : true
      )
      error_message = "s3.auth_mode in ['irsa', 'podIdentity', 'workloadIdentity'] requires service_account.create = true or a non-empty service_account.name."
    }
    precondition {
      condition = (
        var.service_monitor.enabled
        ? (var.metrics.enabled || (var.mode == "cluster" && var.router_enabled && var.router_metrics.enabled))
        : true
      )
      error_message = "service_monitor.enabled = true requires metrics.enabled = true or (mode = 'cluster', router_enabled = true, and router_metrics.enabled = true)."
    }
    precondition {
      condition = (
        var.backup.enabled
        ? (trimspace(var.backup.schedule) != "" && length(var.backup.command) > 0)
        : true
      )
      error_message = "backup.enabled = true requires a non-empty backup.schedule and a non-empty backup.command list."
    }
    precondition {
      condition = (
        var.router_autoscaling.enabled
        ? (var.mode == "cluster" && var.router_enabled)
        : true
      )
      error_message = "router_autoscaling.enabled = true is supported only when mode = 'cluster' and router_enabled = true."
    }
    precondition {
      condition     = var.ingress.enabled ? length(var.ingress.hosts) > 0 : true
      error_message = "ingress.enabled = true requires at least one entry in ingress.hosts."
    }
    precondition {
      condition     = var.gateway.enabled ? length(var.gateway.parent_refs) > 0 : true
      error_message = "gateway.enabled = true requires at least one entry in gateway.parent_refs."
    }
    precondition {
      condition     = local.ca_bundle_sources_configured <= 1
      error_message = "Configure at most one of tls_ca_bundle.config_map_name, tls_ca_bundle.secret_name, or tls_ca_bundle.pem."
    }
  }
}
