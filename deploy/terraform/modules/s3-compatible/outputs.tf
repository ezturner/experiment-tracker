output "namespace" {
  description = "Target Kubernetes namespace (ordered after kubernetes_namespace_v1 when create_namespace = true)."
  value       = local.effective_namespace
}

output "secret_name" {
  description = "Name of the Kubernetes Secret containing TRK_* credentials (existingSecret for Helm)."
  value       = var.create_k8s_secret ? kubernetes_secret_v1.credentials[0].metadata[0].name : var.secret_name
}

output "ca_configmap_name" {
  description = "Name of the custom PEM CA bundle Kubernetes ConfigMap (null when ca_bundle_pem is empty)."
  value       = local.has_ca_bundle ? kubernetes_config_map_v1.ca_bundle[0].metadata[0].name : null
}

output "s3_config" {
  description = "Resolved non-sensitive S3-compatible provider settings."
  value = {
    provider_preset      = var.provider_preset
    endpoint             = var.endpoint
    bucket               = var.bucket
    region               = local.effective_region
    virtual_hosted_style = local.effective_virtual_hosted
    allow_http           = var.allow_http
    create_bucket        = local.effective_create_bucket
    has_custom_ca        = local.has_ca_bundle
  }
}

output "trk_token" {
  description = "Bearer token (TRK_TOKEN) configured for experiment-tracker clients."
  value       = local.trk_token
  sensitive   = true
}

output "helm_values" {
  description = "Non-secret structured Helm chart values map (including Wave 2 s3/tls extensions) for charts/experiment-tracker."
  value = merge(
    {
      mode           = "cluster"
      existingSecret = var.create_k8s_secret ? kubernetes_secret_v1.credentials[0].metadata[0].name : var.secret_name
      databaseSchema = var.database_schema
      s3 = {
        authMode           = "secret"
        existingSecret     = var.create_k8s_secret ? kubernetes_secret_v1.credentials[0].metadata[0].name : var.secret_name
        endpoint           = var.endpoint
        bucket             = var.bucket
        region             = local.effective_region
        virtualHostedStyle = local.effective_virtual_hosted
        allowHttp          = var.allow_http
        createBucket       = local.effective_create_bucket
      }
    },
    local.has_ca_bundle ? {
      tls = {
        caBundle = {
          configMapName = kubernetes_config_map_v1.ca_bundle[0].metadata[0].name
          key           = var.ca_configmap_key
        }
      }
    } : {},
  )
}
