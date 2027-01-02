locals {
  resolved_chart = (
    var.chart_repository != null
    ? var.chart_name
    : coalesce(var.chart_path, "${path.module}/../../../../charts/experiment-tracker")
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
    persistence = {
      storageClass = var.persistence_storage_class
      size         = var.persistence_size
    }
    liveRingMiB = var.live_ring_mib
    cacheMiB    = var.cache_mib
    backends = {
      catalog      = local.effective_backend_catalog
      blobs        = local.effective_backend_blobs
      nvmeCacheMiB = local.effective_backend_nvme_cache_mib
    }
    resources = {
      requests = {
        cpu    = var.resources.requests.cpu
        memory = var.resources.requests.memory
      }
      limits = local.server_limits
    }
    router = {
      image         = var.router_image
      replicaCount  = var.router_replicas
      clusterDomain = var.router_cluster_domain
      resources = {
        requests = {
          cpu    = var.router_resources.requests.cpu
          memory = var.router_resources.requests.memory
        }
        limits = local.router_limits
      }
    }
  }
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

  values = concat([yamlencode(local.base_values)], var.extra_values)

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
        ? contains(["", "postgres"], local.effective_backend_catalog)
        : true
      )
      error_message = "Cluster mode or replica_count > 1 requires a shared PostgreSQL catalog (backends.catalog must be '' or 'postgres', never 'file' or 'sqlite')."
    }
    precondition {
      condition = (
        var.mode == "cluster"
        ? local.effective_backend_blobs != "local"
        : true
      )
      error_message = "Cluster mode uses ephemeral pod storage and cannot use backends.blobs = 'local'."
    }
  }
}
