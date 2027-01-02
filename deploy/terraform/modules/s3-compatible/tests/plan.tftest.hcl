mock_provider "kubernetes" {}
mock_provider "random" {}

variables {
  endpoint     = "https://s3.us-west-004.backblazeb2.com"
  bucket       = "org-trk-prod-objects"
  access_key   = "004examplekeyid"
  secret_key   = "K004examplesecretkey"
  database_url = "postgresql://trk:secret@pg.example.internal:5432/trk?sslmode=verify-full"
}

run "b2_region_extraction_and_virtual_hosted_default" {
  command = plan

  variables {
    provider_preset = "b2"
  }

  assert {
    condition     = output.s3_config.region == "us-west-004"
    error_message = "Expected B2 region 'us-west-004' extracted from endpoint."
  }

  assert {
    condition     = output.s3_config.virtual_hosted_style == true && output.s3_config.create_bucket == false
    error_message = "Expected B2 preset to default virtual_hosted_style = true and create_bucket = false."
  }
}

run "minio_with_custom_ca_bundle" {
  command = plan

  variables {
    provider_preset = "minio"
    endpoint        = "https://minio.storage.svc.cluster.local:9000"
    ca_bundle_pem   = "-----BEGIN CERTIFICATE-----\nMIIB...\n-----END CERTIFICATE-----\n"
  }

  assert {
    condition     = output.s3_config.region == "us-east-1" && output.s3_config.virtual_hosted_style == false && output.s3_config.has_custom_ca == true
    error_message = "Expected MinIO path-style defaults and custom CA flag."
  }

  assert {
    condition     = length(kubernetes_config_map_v1.ca_bundle) == 1
    error_message = "Expected CA bundle ConfigMap to be planned when ca_bundle_pem is non-empty."
  }
}

run "ceph_rgw_preset" {
  command = plan

  variables {
    provider_preset = "ceph-rgw"
    endpoint        = "https://rgw.ceph.example.internal"
  }

  assert {
    condition     = output.s3_config.region == "default" && output.s3_config.virtual_hosted_style == false
    error_message = "Expected Ceph RGW preset to default region = 'default' and path-style addressing."
  }
}

run "reject_plaintext_http_when_allow_http_false" {
  command = plan

  variables {
    provider_preset = "rustfs"
    endpoint        = "http://rustfs.lab.svc.cluster.local:9000"
    allow_http      = false
  }

  expect_failures = [
    terraform_data.validate_tls,
  ]
}

run "reject_b2_unparseable_endpoint_without_explicit_region" {
  command = plan

  variables {
    provider_preset = "b2"
    endpoint        = "https://custom-b2-proxy.example.com"
    region          = null
  }

  expect_failures = [
    terraform_data.validate_tls,
  ]
}

run "reject_missing_token_when_generation_disabled" {
  command = plan

  variables {
    generate_trk_token = false
    trk_token          = null
  }

  expect_failures = [
    terraform_data.validate_tls,
  ]
}
