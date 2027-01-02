#!/usr/bin/env python3
"""Verify that deploy/terraform/modules/helm-release emits YAML matching charts/experiment-tracker v0.2.0.

1. Instantiates deploy/terraform/modules/helm-release across 8 representative deployment scenarios in an
   isolated temporary directory (leaving zero .terraform/ or lockfiles in the repository).
2. Extracts the exact `helm_values_yaml` strings emitted by OpenTofu (`tofu plan` + `tofu show -json`).
3. Validates every emitted YAML document against `charts/experiment-tracker/values.schema.json` both
   standalone and deep-merged onto `charts/experiment-tracker/values.yaml`.
4. When `helm` is installed (or `--require-helm` is passed in CI), runs `helm lint --strict` and
   `helm template` across every scenario and verifies expected Kubernetes resource kinds render cleanly.
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import jsonschema
import yaml

REPO_ROOT = Path(__file__).resolve().parents[3]
CHART_DIR = REPO_ROOT / "charts" / "experiment-tracker"
MODULE_DIR = REPO_ROOT / "deploy" / "terraform" / "modules" / "helm-release"


def deep_merge(base: Any, override: Any) -> Any:
    """Emulate Helm's coalesceTables deep-merge of values overlays onto values.yaml."""
    if not isinstance(base, dict) or not isinstance(override, dict):
        return copy.deepcopy(override)
    merged = copy.deepcopy(base)
    for key, val in override.items():
        if val is None:
            merged.pop(key, None)
        elif key in merged and isinstance(merged[key], dict) and isinstance(val, dict):
            merged[key] = deep_merge(merged[key], val)
        else:
            merged[key] = copy.deepcopy(val)
    return merged


def build_harness_hcl(module_source: str, chart_path: str) -> str:
    """Build an OpenTofu root module instantiating modules/helm-release across 8 scenarios."""
    return f"""
terraform {{
  required_version = ">= 1.6.0"

  required_providers {{
    helm = {{
      source  = "hashicorp/helm"
      version = "~> 2.16"
    }}
  }}
}}

provider "helm" {{}}

module "cluster_default" {{
  source     = {json.dumps(module_source)}
  chart_path = {json.dumps(chart_path)}
}}

module "aws_eks_irsa_full" {{
  source     = {json.dumps(module_source)}
  chart_path = {json.dumps(chart_path)}

  mode             = "cluster"
  replica_count    = 3
  router_replicas  = 2
  image_repository = "ghcr.io/example-org/experiment-tracker"
  image_tag        = "0.2.0"
  database_schema  = "trk_prod"

  service_account = {{
    create                          = true
    name                            = "experiment-tracker"
    automount_service_account_token = true
    annotations = {{
      "eks.amazonaws.com/role-arn" = "arn:aws:iam::123456789012:role/trk-prod-eks-irsa"
    }}
  }}

  s3 = {{
    auth_mode            = "irsa"
    endpoint             = "https://s3.us-west-2.amazonaws.com"
    bucket               = "trk-prod-objects"
    region               = "us-west-2"
    virtual_hosted_style = true
    allow_http           = false
    create_bucket        = false
    sse                  = "aws:kms"
    sse_kms_key_id       = "arn:aws:kms:us-west-2:123456789012:key/11111111-2222-3333-4444-555555555555"
  }}

  tls_ca_bundle = {{
    config_map_name = "trk-rds-ca-bundle"
    key             = "ca.crt"
  }}

  empty_dir = {{
    size_limit     = "40Gi"
    tmp_size_limit = "2Gi"
  }}

  graceful_shutdown = {{
    pre_stop_seconds                 = 5
    termination_grace_period_seconds = 60
  }}

  metrics        = {{ enabled = true, port = 9090 }}
  router_metrics = {{ enabled = true, port = 8404 }}

  router_trusted_proxy_cidrs = ["10.0.0.0/8", "172.16.0.0/12"]

  router_autoscaling = {{
    enabled                           = true
    min_replicas                      = 2
    max_replicas                      = 8
    target_cpu_utilization_percentage = 75
  }}

  service_monitor = {{
    enabled        = true
    interval       = "30s"
    scrape_timeout = "10s"
    namespace      = "monitoring"
    labels         = {{ release = "prometheus" }}
  }}

  prometheus_rule = {{
    enabled               = true
    namespace             = "monitoring"
    labels                = {{ release = "prometheus" }}
    default_rules_enabled = true
  }}

  network_policy = {{
    enabled = true
  }}

  disruption = {{
    enabled       = true
    min_available = "50%"
  }}

  backup = {{
    enabled            = true
    schedule           = "0 3 * * *"
    command            = ["/usr/local/bin/trk"]
    args               = ["store", "backup", "--output", "/backup"]
    image_repository   = "ghcr.io/example-org/experiment-tracker-ops"
    image_tag          = "0.2.0"
    concurrency_policy = "Forbid"
  }}
}}

module "gcp_gke_ingress" {{
  source     = {json.dumps(module_source)}
  chart_path = {json.dumps(chart_path)}

  mode          = "cluster"
  replica_count = 3

  service_account = {{
    create                          = true
    name                            = "experiment-tracker"
    automount_service_account_token = true
    annotations = {{
      "iam.gke.io/gcp-service-account" = "trk-prod@my-gcp-project.iam.gserviceaccount.com"
    }}
  }}

  s3 = {{
    auth_mode            = "secret"
    endpoint             = "https://storage.googleapis.com"
    bucket               = "my-gcp-project-trk-objects"
    region               = "us-central1"
    virtual_hosted_style = false
    allow_http           = false
    create_bucket        = false
  }}

  ingress = {{
    enabled    = true
    class_name = "nginx"
    annotations = {{
      "nginx.ingress.kubernetes.io/proxy-buffering"    = "off"
      "nginx.ingress.kubernetes.io/proxy-read-timeout" = "3600"
      "nginx.ingress.kubernetes.io/proxy-send-timeout" = "3600"
    }}
    hosts = [
      {{
        host  = "trk.example.com"
        paths = [{{ path = "/", path_type = "Prefix" }}]
      }},
    ]
    tls = [
      {{
        secret_name = "trk-ingress-tls"
        hosts       = ["trk.example.com"]
      }},
    ]
  }}
}}

module "azure_aks_gateway" {{
  source     = {json.dumps(module_source)}
  chart_path = {json.dumps(chart_path)}

  mode          = "cluster"
  replica_count = 3

  backends = {{
    catalog        = "postgres"
    blobs          = "azure"
    nvme_cache_mib = 0
  }}

  service_account = {{
    create                          = true
    name                            = "experiment-tracker"
    automount_service_account_token = true
    annotations = {{
      "azure.workload.identity/client-id" = "11111111-2222-3333-4444-555555555555"
    }}
  }}

  pod_labels = {{
    "azure.workload.identity/use" = "true"
  }}

  extra_env = [
    {{
      name  = "TRK_AZURE_ACCOUNT"
      value = "trkprodtrkobjects"
    }},
    {{
      name  = "TRK_AZURE_CONTAINER"
      value = "trk-objects"
    }},
  ]

  gateway = {{
    enabled = true
    parent_refs = [
      {{
        name      = "aks-gateway"
        namespace = "gateway-system"
        port      = 443
      }},
    ]
    hostnames = ["trk.azure.example.com"]
    timeouts = {{
      request         = "0s"
      backend_request = "0s"
    }}
  }}
}}

module "minio_custom_ca_netpol" {{
  source     = {json.dumps(module_source)}
  chart_path = {json.dumps(chart_path)}

  mode          = "cluster"
  replica_count = 3

  s3 = {{
    auth_mode            = "secret"
    endpoint             = "https://minio.storage.svc.cluster.local:9000"
    bucket               = "trk-objects"
    region               = "us-east-1"
    virtual_hosted_style = false
    allow_http           = false
    create_bucket        = false
  }}

  tls_ca_bundle = {{
    config_map_name = "trk-ca-bundle"
    key             = "ca.crt"
  }}

  network_policy = {{
    enabled         = true
    egress_s3_ports = [443, 9000]
  }}

  disruption = {{
    enabled         = true
    max_unavailable = "1"
  }}
}}

module "digitalocean_spaces" {{
  source     = {json.dumps(module_source)}
  chart_path = {json.dumps(chart_path)}

  mode          = "cluster"
  replica_count = 3

  s3 = {{
    auth_mode            = "secret"
    endpoint             = "https://nyc3.digitaloceanspaces.com"
    bucket               = "trk-prod-objects"
    region               = "nyc3"
    virtual_hosted_style = false
    allow_http           = false
    create_bucket        = false
  }}

  network_policy = {{
    enabled              = true
    egress_postgres_port = 25060
  }}
}}

module "single_node_sqlite_backup" {{
  source     = {json.dumps(module_source)}
  chart_path = {json.dumps(chart_path)}

  mode             = "sqlite"
  replica_count    = 1
  persistence_size = "50Gi"

  backup = {{
    enabled        = true
    schedule       = "0 */6 * * *"
    command        = ["/usr/local/bin/trk"]
    args           = ["store", "backup", "--output", "/backup"]
    existing_claim = "trk-sqlite-backups"
  }}
}}

module "single_node_local_pg" {{
  source     = {json.dumps(module_source)}
  chart_path = {json.dumps(chart_path)}

  mode            = "local"
  replica_count   = 1
  database_schema = "trk_local"
  metrics         = {{ enabled = true, port = 9090 }}
}}

output "scenarios" {{
  value = {{
    cluster_default           = module.cluster_default.helm_values_yaml
    aws_eks_irsa_full         = module.aws_eks_irsa_full.helm_values_yaml
    gcp_gke_ingress           = module.gcp_gke_ingress.helm_values_yaml
    azure_aks_gateway         = module.azure_aks_gateway.helm_values_yaml
    minio_custom_ca_netpol    = module.minio_custom_ca_netpol.helm_values_yaml
    digitalocean_spaces       = module.digitalocean_spaces.helm_values_yaml
    single_node_sqlite_backup = module.single_node_sqlite_backup.helm_values_yaml
    single_node_local_pg      = module.single_node_local_pg.helm_values_yaml
  }}
}}
"""


EXPECTED_KINDS: dict[str, set[str]] = {
    "cluster_default": {"StatefulSet", "Deployment", "Service", "ServiceAccount", "PodDisruptionBudget"},
    "aws_eks_irsa_full": {
        "StatefulSet",
        "Deployment",
        "Service",
        "ServiceAccount",
        "ConfigMap",
        "NetworkPolicy",
        "ServiceMonitor",
        "PrometheusRule",
        "PodDisruptionBudget",
        "CronJob",
        "HorizontalPodAutoscaler",
    },
    "gcp_gke_ingress": {"StatefulSet", "Deployment", "Service", "ServiceAccount", "ConfigMap", "Ingress"},
    "azure_aks_gateway": {"StatefulSet", "Deployment", "Service", "ServiceAccount", "HTTPRoute"},
    "minio_custom_ca_netpol": {"StatefulSet", "Deployment", "Service", "ConfigMap", "NetworkPolicy"},
    "digitalocean_spaces": {"StatefulSet", "Deployment", "Service", "ConfigMap", "NetworkPolicy"},
    "single_node_sqlite_backup": {"StatefulSet", "Service", "ServiceAccount", "CronJob"},
    "single_node_local_pg": {"StatefulSet", "Service", "ServiceAccount"},
}


def extract_scenarios(tofu_bin: str) -> dict[str, str]:
    with tempfile.TemporaryDirectory(prefix="trk-tf-helm-contract-") as tmp:
        tmpdir = Path(tmp)
        (tmpdir / "main.tf").write_text(
            build_harness_hcl(str(MODULE_DIR), str(CHART_DIR)),
            encoding="utf-8",
        )

        env = os.environ.copy()
        env["TF_IN_AUTOMATION"] = "1"

        subprocess.run(
            [tofu_bin, f"-chdir={tmpdir}", "init", "-backend=false", "-input=false"],
            check=True,
            env=env,
            stdout=subprocess.DEVNULL,
        )
        subprocess.run(
            [tofu_bin, f"-chdir={tmpdir}", "plan", "-input=false", "-out=tfplan"],
            check=True,
            env=env,
            stdout=subprocess.DEVNULL,
        )
        plan_json = subprocess.check_output(
            [tofu_bin, f"-chdir={tmpdir}", "show", "-json", "tfplan"],
            env=env,
            text=True,
        )
        plan_data = json.loads(plan_json)
        return plan_data["planned_values"]["outputs"]["scenarios"]["value"]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--require-helm",
        action="store_true",
        help="Fail if the `helm` CLI is not installed on PATH.",
    )
    args = parser.parse_args()

    tofu_bin = shutil.which("tofu") or shutil.which("terraform")
    if tofu_bin is None:
        print("ERROR: Neither `tofu` nor `terraform` was found on PATH.", file=sys.stderr)
        return 1

    helm_bin = shutil.which("helm")
    if args.require_helm and helm_bin is None:
        print("ERROR: `--require-helm` was specified, but `helm` is not installed on PATH.", file=sys.stderr)
        return 1

    schema = json.loads((CHART_DIR / "values.schema.json").read_text(encoding="utf-8"))
    default_values = yaml.safe_load((CHART_DIR / "values.yaml").read_text(encoding="utf-8"))
    jsonschema.Draft7Validator.check_schema(schema)
    validator = jsonschema.Draft7Validator(schema)

    scenarios = extract_scenarios(tofu_bin)
    if set(scenarios.keys()) != set(EXPECTED_KINDS.keys()):
        print(f"ERROR: Unexpected scenario keys: {sorted(scenarios.keys())}", file=sys.stderr)
        return 1

    for name, raw_yaml in sorted(scenarios.items()):
        parsed = yaml.safe_load(raw_yaml)
        if not isinstance(parsed, dict):
            print(f"ERROR: Scenario {name} did not decode to a YAML mapping.", file=sys.stderr)
            return 1

        # 1. Validate the standalone Terraform-emitted values document against values.schema.json.
        validator.validate(parsed)

        # 2. Validate the Helm-style deep-merged values document against values.schema.json.
        merged = deep_merge(default_values, parsed)
        validator.validate(merged)

        # 3. When Helm is available, run `helm lint --strict` and `helm template`.
        if helm_bin is not None:
            with tempfile.NamedTemporaryFile("w", suffix=f"-{name}.yaml", encoding="utf-8") as vf:
                vf.write(raw_yaml)
                vf.flush()

                subprocess.run(
                    [helm_bin, "lint", str(CHART_DIR), "--strict", "-f", vf.name],
                    check=True,
                    stdout=subprocess.DEVNULL,
                )
                rendered_out = subprocess.check_output(
                    [
                        helm_bin,
                        "template",
                        "tracker",
                        str(CHART_DIR),
                        "--namespace",
                        "experiments",
                        "-f",
                        vf.name,
                    ],
                    text=True,
                )
                docs = [d for d in yaml.safe_load_all(rendered_out) if d]
                rendered_kinds = {d["kind"] for d in docs}
                missing_kinds = EXPECTED_KINDS[name] - rendered_kinds
                if missing_kinds:
                    print(
                        f"ERROR: Scenario {name} missing expected Kubernetes kinds {sorted(missing_kinds)}; "
                        f"got {sorted(rendered_kinds)}",
                        file=sys.stderr,
                    )
                    return 1
            print(f"[PASS] {name}: jsonschema (standalone + merged) + helm lint --strict + helm template")
        else:
            print(f"[PASS] {name}: jsonschema (standalone + merged) [helm skipped: not on PATH]")

    print(f"Verified {len(scenarios)} Terraform -> Helm v0.2.0 contract scenarios successfully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
