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
  gcs_bucket_name    = coalesce(var.gcs_bucket_name, "${var.project_id}-${var.name_prefix}-objects")
  gcs_location       = coalesce(var.gcs_location, var.region)
  service_account_id = coalesce(var.service_account_id, "${var.name_prefix}-trk")
  s3_endpoint        = "https://storage.googleapis.com"
  s3_region          = lower(local.gcs_location)

  db_host = coalesce(
    google_sql_database_instance.postgres.private_ip_address,
    google_sql_database_instance.postgres.public_ip_address,
    google_sql_database_instance.postgres.first_ip_address,
  )

  database_url = format(
    "postgresql://%s:%s@%s:5432/%s?sslmode=%s",
    replace(urlencode(var.db_username), "+", "%20"),
    replace(urlencode(local.db_password), "+", "%20"),
    local.db_host,
    replace(urlencode(var.db_name), "+", "%20"),
    var.postgres_ssl_mode,
  )

  common_labels = merge(
    {
      app_kubernetes_io_name       = "experiment-tracker"
      app_kubernetes_io_managed_by = "opentofu"
    },
    var.labels,
  )

  secret_names = var.create_secret_manager_secrets ? toset(concat(
    [
      "${var.name_prefix}-trk-database-url",
      "${var.name_prefix}-trk-token",
    ],
    var.create_hmac_key ? [
      "${var.name_prefix}-trk-s3-access-key",
      "${var.name_prefix}-trk-s3-secret-key",
    ] : [],
  )) : toset([])

  secrets_to_store = var.create_secret_manager_secrets ? merge(
    {
      "${var.name_prefix}-trk-database-url" = local.database_url
      "${var.name_prefix}-trk-token"        = local.trk_token
    },
    var.create_hmac_key ? {
      "${var.name_prefix}-trk-s3-access-key" = google_storage_hmac_key.s3_interop[0].access_id
      "${var.name_prefix}-trk-s3-secret-key" = google_storage_hmac_key.s3_interop[0].secret
    } : {},
  ) : {}
}

# ------------------------------------------------------------------------------
# Cloud SQL PostgreSQL 17 (ENCRYPTED_ONLY SSL, PITR Enabled, Deletion Protected)
# ------------------------------------------------------------------------------

resource "google_sql_database_instance" "postgres" {
  project             = var.project_id
  name                = "${var.name_prefix}-pg17"
  region              = var.region
  database_version    = var.postgres_version
  deletion_protection = var.deletion_protection
  encryption_key_name = var.cloudsql_kms_key_name

  settings {
    tier                        = var.db_tier
    edition                     = var.db_edition
    availability_type           = var.availability_type
    deletion_protection_enabled = var.deletion_protection
    disk_type                   = "PD_SSD"
    disk_size                   = var.disk_size_gb
    disk_autoresize             = var.disk_autoresize
    user_labels                 = local.common_labels

    ip_configuration {
      ipv4_enabled       = var.ipv4_enabled
      private_network    = var.private_network
      allocated_ip_range = var.allocated_ip_range
      ssl_mode           = "ENCRYPTED_ONLY"
    }

    backup_configuration {
      enabled                        = true
      start_time                     = var.backup_start_time
      point_in_time_recovery_enabled = true
      transaction_log_retention_days = var.transaction_log_retention_days

      backup_retention_settings {
        retained_backups = var.retained_backups
        retention_unit   = "COUNT"
      }
    }
  }

  lifecycle {
    precondition {
      condition     = var.ipv4_enabled || var.private_network != null
      error_message = "Either private_network must be set (recommended) or ipv4_enabled must be true so Cloud SQL has a reachable IP endpoint."
    }
    precondition {
      condition     = var.generate_trk_token ? true : var.trk_token != null
      error_message = "trk_token must be provided when generate_trk_token = false."
    }
  }
}

resource "google_sql_database" "trk" {
  project  = var.project_id
  instance = google_sql_database_instance.postgres.name
  name     = var.db_name
}

resource "google_sql_user" "trk" {
  project  = var.project_id
  instance = google_sql_database_instance.postgres.name
  name     = var.db_username
  password = local.db_password
}

# ------------------------------------------------------------------------------
# GCS Bucket (Uniform Bucket-Level Access, Public Access Enforced, Versioning, Lifecycle)
# ------------------------------------------------------------------------------

resource "google_storage_bucket" "objects" {
  project                     = var.project_id
  name                        = local.gcs_bucket_name
  location                    = local.gcs_location
  storage_class               = var.gcs_storage_class
  force_destroy               = var.gcs_force_destroy
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  labels                      = local.common_labels

  versioning {
    enabled = true
  }

  dynamic "encryption" {
    for_each = var.gcs_kms_key_name != null ? [var.gcs_kms_key_name] : []
    content {
      default_kms_key_name = encryption.value
    }
  }

  lifecycle_rule {
    action {
      type = "AbortIncompleteMultipartUpload"
    }
    condition {
      age = var.abort_incomplete_multipart_days
    }
  }

  lifecycle_rule {
    action {
      type = "Delete"
    }
    condition {
      days_since_noncurrent_time = var.noncurrent_version_expiration_days
      with_state                 = "ARCHIVED"
    }
  }
}

# ------------------------------------------------------------------------------
# Dedicated Service Account, Scoped Bucket IAM, GKE Workload Identity & HMAC Key
# ------------------------------------------------------------------------------

resource "google_service_account" "trk" {
  project      = var.project_id
  account_id   = local.service_account_id
  display_name = "experiment-tracker storage identity (${var.name_prefix})"
  description  = "Least-privilege object access on gs://${google_storage_bucket.objects.name} (no bucket-create permission)"
}

# Grants object read/write/list/delete ONLY on this bucket (no storage.buckets.create).
resource "google_storage_bucket_iam_member" "object_user" {
  bucket = google_storage_bucket.objects.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.trk.email}"
}

resource "google_service_account_iam_member" "workload_identity" {
  count              = var.enable_workload_identity ? 1 : 0
  service_account_id = google_service_account.trk.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project_id}.svc.id.goog[${var.kubernetes_namespace}/${var.kubernetes_service_account_name}]"
}

resource "google_storage_hmac_key" "s3_interop" {
  count                 = var.create_hmac_key ? 1 : 0
  project               = var.project_id
  service_account_email = google_service_account.trk.email

  depends_on = [google_storage_bucket_iam_member.object_user]
}

# ------------------------------------------------------------------------------
# Optional Google Secret Manager Entries
# ------------------------------------------------------------------------------

resource "google_secret_manager_secret" "trk" {
  for_each  = local.secret_names
  project   = var.project_id
  secret_id = each.key
  labels    = local.common_labels

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_version" "trk" {
  for_each    = google_secret_manager_secret.trk
  secret      = each.value.id
  secret_data = local.secrets_to_store[each.key]
}
