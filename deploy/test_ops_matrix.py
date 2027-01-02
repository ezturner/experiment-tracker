"""Offline operational contract tests for Docker Compose profiles, monitoring provisioning,
Helm provider presets, Dockerfile `runtime-ops` stage isolation, and the DR runbook.

Run with:
    python3 -m unittest deploy/test_ops_matrix.py -v
"""

import copy
import json
import re
import shutil
import subprocess
import unittest
from pathlib import Path
from urllib.parse import urlparse

import yaml

try:
    import jsonschema
except ImportError:  # pragma: no cover - optional fallback when python3-jsonschema is absent
    jsonschema = None

DEPLOY = Path(__file__).resolve().parent
REPO_ROOT = DEPLOY.parent
CHART = REPO_ROOT / "charts" / "experiment-tracker"
PRESETS = DEPLOY / "presets"
K3S = DEPLOY / "k3s"
MONITORING = DEPLOY / "monitoring"
COMPOSE_FILE = REPO_ROOT / "docker-compose.yml"
DOCKERFILE = REPO_ROOT / "Dockerfile"
DR_RUNBOOK = REPO_ROOT / "docs" / "backup-and-restore.md"
METRICS_RS = REPO_ROOT / "crates" / "trk-server" / "src" / "metrics.rs"
STORE_METRICS_DOCS = REPO_ROOT / "docs" / "observability.md"

EXPECTED_PRESETS = (
    "values-aws-s3.yaml",
    "values-aws-irsa.yaml",
    "values-r2.yaml",
    "values-gcs-hmac.yaml",
    "values-minio.yaml",
    "values-rustfs.yaml",
    "values-b2.yaml",
    "values-ceph-rgw.yaml",
)

ENV_DEFAULT_RE = re.compile(r"\$\{[A-Za-z_][A-Za-z0-9_]*:-([^{}]*)\}")
PROM_METRIC_RE = re.compile(r"\b(trk_[a-z0-9_]+)\b")


def expand_compose_defaults(raw: str) -> str:
    """Resolve nested `${VAR:-default}` expressions using their default fallback values."""
    value = raw
    while True:
        updated = ENV_DEFAULT_RE.sub(r"\1", value)
        if updated == value:
            return value
        value = updated


def deep_merge(base, override):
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


def parse_dockerfile_stages(text: str):
    """Return ordered list of `(stage_name_or_none, base_image, stage_lines)` from a Dockerfile."""
    stages = []
    current_name = None
    current_base = None
    current_lines = []
    from_re = re.compile(r"^FROM\s+(\S+)(?:\s+AS\s+(\S+))?\s*$", re.IGNORECASE)

    logical_lines = []
    buf = ""
    for raw_line in text.splitlines():
        stripped = raw_line.strip()
        if not buf and (not stripped or stripped.startswith("#")):
            continue
        if stripped.startswith("#"):
            continue
        if stripped.endswith("\\"):
            buf += stripped[:-1].rstrip() + " "
        else:
            buf += stripped
            logical_lines.append(buf.strip())
            buf = ""
    if buf:
        logical_lines.append(buf.strip())

    for line in logical_lines:
        match = from_re.match(line)
        if match:
            if current_base is not None:
                stages.append((current_name, current_base, current_lines))
            current_base = match.group(1)
            current_name = match.group(2)
            current_lines = []
        elif current_base is not None:
            current_lines.append(line)

    if current_base is not None:
        stages.append((current_name, current_base, current_lines))
    return stages


class ComposeMatrixTest(unittest.TestCase):
    """Validate docker-compose.yml profile isolation, loopback bindings, and host mount paths."""

    @classmethod
    def setUpClass(cls):
        cls.compose = yaml.safe_load(COMPOSE_FILE.read_text(encoding="utf-8"))

    def test_default_and_existing_services_are_unchanged(self):
        services = self.compose["services"]
        for expected in ("tracker", "postgres", "rustfs"):
            self.assertIn(expected, services)

        # `postgres` is the only profile-less service started by a plain `docker compose up -d`.
        default_services = [name for name, svc in services.items() if "profiles" not in svc]
        self.assertEqual(default_services, ["postgres"])
        self.assertEqual(services["postgres"]["image"], "postgres:17-alpine")
        self.assertEqual(services["postgres"]["ports"], ["127.0.0.1:${TRK_PG_PORT:-5432}:5432"])
        self.assertEqual(services["postgres"]["volumes"], ["postgres:/var/lib/postgresql/data"])

        # Existing `app` and `cluster` profile services remain intact.
        self.assertEqual(services["tracker"]["profiles"], ["app"])
        self.assertEqual(services["tracker"]["ports"], ["127.0.0.1:${TRK_PORT:-8080}:8080"])
        self.assertEqual(services["tracker"]["volumes"], ["tracker-data:/var/lib/trk"])
        self.assertEqual(
            set(services["tracker"]["environment"].keys()),
            {"TRK_MODE", "TRK_LISTEN", "TRK_DATA", "TRK_WEB_DIR", "TRK_TOKEN"},
        )

        self.assertEqual(services["rustfs"]["profiles"], ["cluster"])
        self.assertTrue(services["rustfs"]["image"].startswith("rustfs/rustfs@sha256:"))
        self.assertEqual(services["rustfs"]["ports"], ["127.0.0.1:${TRK_S3_PORT:-9000}:9000"])
        self.assertEqual(services["rustfs"]["volumes"], ["objects:/data"])

    def test_opt_in_minio_and_observability_profiles(self):
        services = self.compose["services"]
        for name in ("minio", "minio-init"):
            self.assertIn(name, services)
            self.assertEqual(services[name]["profiles"], ["minio"])

        minio_img = expand_compose_defaults(services["minio"]["image"])
        self.assertIn("minio/minio:RELEASE.", minio_img)
        self.assertNotIn(":latest", minio_img)
        self.assertEqual(expand_compose_defaults(services["minio"]["environment"]["MINIO_ROOT_USER"]), "trkstore")
        self.assertEqual(
            expand_compose_defaults(services["minio"]["environment"]["MINIO_ROOT_PASSWORD"]),
            "trk-local-only",
        )
        self.assertIn("healthcheck", services["minio"])
        self.assertIn("minio-data:/data", services["minio"]["volumes"])
        self.assertEqual(services["minio-init"]["depends_on"]["minio"]["condition"], "service_healthy")
        self.assertNotIn("ports", services["minio-init"])

        for name in ("prometheus", "grafana"):
            self.assertIn(name, services)
            self.assertEqual(services[name]["profiles"], ["observability"])
            self.assertIn("healthcheck", services[name])
            resolved_image = expand_compose_defaults(services[name]["image"])
            self.assertIn(":", resolved_image)
            self.assertFalse(resolved_image.endswith(":latest"))

        self.assertTrue(services["prometheus"]["image"].startswith("prom/prometheus:v"))
        self.assertTrue(services["grafana"]["image"].startswith("grafana/grafana:"))
        self.assertEqual(services["grafana"]["depends_on"]["prometheus"]["condition"], "service_healthy")

    def test_all_exposed_ports_bind_strictly_to_loopback_without_profile_collisions(self):
        services = self.compose["services"]
        resolved_ports_by_service = {}

        for name, svc in services.items():
            ports = svc.get("ports", [])
            resolved_ports_by_service[name] = []
            for raw_port in ports:
                self.assertIsInstance(raw_port, str, f"service {name} port should use explicit string syntax")
                self.assertTrue(
                    raw_port.startswith("127.0.0.1:"),
                    f"service {name} port {raw_port!r} must bind strictly to 127.0.0.1",
                )
                resolved = expand_compose_defaults(raw_port)
                parts = resolved.split(":")
                self.assertEqual(len(parts), 3, f"unexpected port mapping {resolved!r} on {name}")
                self.assertEqual(parts[0], "127.0.0.1")
                host_port = int(parts[1])
                container_port = int(parts[2].split("/")[0])
                self.assertTrue(1 <= host_port <= 65535)
                self.assertTrue(1 <= container_port <= 65535)
                resolved_ports_by_service[name].append(host_port)

        self.assertEqual(resolved_ports_by_service["minio"], [9000, 9001])
        self.assertEqual(resolved_ports_by_service["prometheus"], [9091])
        self.assertEqual(resolved_ports_by_service["grafana"], [3000])

        # Verify zero host-port conflicts across valid profile combinations.
        profile_combinations = [
            set(),
            {"minio"},
            {"observability"},
            {"minio", "observability"},
            {"cluster", "observability"},
            {"app", "minio", "observability"},
            {"app", "cluster", "observability"},
        ]
        for active_profiles in profile_combinations:
            with self.subTest(profiles=sorted(active_profiles)):
                seen_ports = {}
                for name, svc in services.items():
                    svc_profiles = set(svc.get("profiles", []))
                    if not svc_profiles or (svc_profiles & active_profiles):
                        for host_port in resolved_ports_by_service[name]:
                            self.assertNotIn(
                                host_port,
                                seen_ports,
                                f"host port {host_port} collides between {seen_ports.get(host_port)} and {name}",
                            )
                            seen_ports[host_port] = name

    def test_every_volume_mount_exists_and_observability_mounts_are_read_only(self):
        declared_volumes = set(self.compose.get("volumes", {}).keys())
        self.assertTrue(
            {"postgres", "objects", "tracker-data", "minio-data", "prometheus-data", "grafana-data"}.issubset(
                declared_volumes
            )
        )

        observability_bind_sources = set()
        for name, svc in self.compose["services"].items():
            for mount in svc.get("volumes", []):
                self.assertIsInstance(mount, str)
                parts = mount.split(":")
                self.assertIn(len(parts), (2, 3), f"invalid volume spec {mount!r} on {name}")
                src = parts[0]
                mode = parts[2] if len(parts) == 3 else ""
                if src.startswith((".", "/")):
                    host_path = (REPO_ROOT / src).resolve() if src.startswith(".") else Path(src)
                    self.assertTrue(host_path.exists(), f"missing bind-mount path {src!r} on service {name}")
                    if "observability" in svc.get("profiles", []):
                        self.assertEqual(mode, "ro", f"observability bind mount {mount!r} on {name} must be :ro")
                        observability_bind_sources.add(host_path)
                else:
                    self.assertIn(src, declared_volumes, f"undeclared named volume {src!r} on service {name}")

        expected_bind_paths = {
            (MONITORING / "prometheus.yml").resolve(),
            (MONITORING / "prometheus-alerts.yaml").resolve(),
            (MONITORING / "grafana-dashboard.json").resolve(),
            (MONITORING / "grafana" / "provisioning").resolve(),
        }
        self.assertEqual(observability_bind_sources, expected_bind_paths)

    def test_docker_compose_cli_config_validation(self):
        if shutil.which("docker") is None:
            self.skipTest("docker CLI not installed")
        probe = subprocess.run(["docker", "compose", "version"], capture_output=True)
        if probe.returncode != 0:
            self.skipTest("docker compose plugin not available")

        flag_matrix = [
            [],
            ["--profile", "minio"],
            ["--profile", "observability"],
            ["--profile", "minio", "--profile", "observability"],
        ]
        for flags in flag_matrix:
            with self.subTest(flags=flags):
                res = subprocess.run(
                    ["docker", "compose", "-f", str(COMPOSE_FILE), *flags, "config", "--quiet"],
                    cwd=REPO_ROOT,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(res.returncode, 0, res.stderr)


class MonitoringProvisioningTest(unittest.TestCase):
    """Validate Prometheus config, Grafana provisioning, dashboard JSON, and alert rules."""

    @classmethod
    def setUpClass(cls):
        # Extract all `trk_*` metric names documented in docs/observability.md and metrics.rs.
        exported = set(PROM_METRIC_RE.findall(METRICS_RS.read_text(encoding="utf-8")))
        exported |= set(PROM_METRIC_RE.findall(STORE_METRICS_DOCS.read_text(encoding="utf-8")))
        cls.exported_trk_metrics = exported

    def test_prometheus_yml_scrapes_server_and_router_without_crd_rule_crash(self):
        prom_cfg = yaml.safe_load((MONITORING / "prometheus.yml").read_text(encoding="utf-8"))
        self.assertIsInstance(prom_cfg, dict)

        # Ensure standalone Prometheus never loads a Kubernetes PrometheusRule CRD directly.
        for rule_file in prom_cfg.get("rule_files", []) or []:
            candidate = Path(rule_file)
            if not candidate.is_absolute():
                candidate = (MONITORING / candidate).resolve()
            self.assertTrue(candidate.exists(), f"referenced rule_files entry {rule_file!r} does not exist")
            parsed_rule = yaml.safe_load(candidate.read_text(encoding="utf-8"))
            self.assertNotEqual(parsed_rule.get("kind"), "PrometheusRule")
            self.assertIn("groups", parsed_rule)

        jobs = {job["job_name"]: job for job in prom_cfg.get("scrape_configs", [])}
        self.assertIn("experiment-tracker", jobs)
        self.assertIn("experiment-tracker-router", jobs)

        trk_targets = [t for sc in jobs["experiment-tracker"]["static_configs"] for t in sc["targets"]]
        self.assertTrue(any(t.endswith(":9090") for t in trk_targets))
        self.assertEqual(jobs["experiment-tracker"].get("metrics_path", "/metrics"), "/metrics")

        router_targets = [t for sc in jobs["experiment-tracker-router"]["static_configs"] for t in sc["targets"]]
        self.assertTrue(any(t.endswith(":8404") for t in router_targets))

    def test_grafana_provisioning_wires_prometheus_and_dashboard(self):
        ds_file = MONITORING / "grafana" / "provisioning" / "datasources" / "prometheus.yml"
        dash_file = MONITORING / "grafana" / "provisioning" / "dashboards" / "trk.yml"
        self.assertTrue(ds_file.is_file())
        self.assertTrue(dash_file.is_file())

        ds_cfg = yaml.safe_load(ds_file.read_text(encoding="utf-8"))
        self.assertEqual(ds_cfg["apiVersion"], 1)
        self.assertGreaterEqual(len(ds_cfg["datasources"]), 1)
        prom_ds = ds_cfg["datasources"][0]
        self.assertEqual(prom_ds["type"], "prometheus")
        self.assertEqual(prom_ds["url"], "http://prometheus:9090")
        self.assertTrue(prom_ds["isDefault"])

        dash_cfg = yaml.safe_load(dash_file.read_text(encoding="utf-8"))
        self.assertEqual(dash_cfg["apiVersion"], 1)
        provider = dash_cfg["providers"][0]
        self.assertEqual(provider["type"], "file")
        self.assertEqual(provider["options"]["path"], "/var/lib/grafana/dashboards")

        compose = yaml.safe_load(COMPOSE_FILE.read_text(encoding="utf-8"))
        grafana_mounts = compose["services"]["grafana"]["volumes"]
        self.assertIn(
            "./deploy/monitoring/grafana-dashboard.json:/var/lib/grafana/dashboards/grafana-dashboard.json:ro",
            grafana_mounts,
        )

    def test_grafana_dashboard_json_and_metrics_match_exporter(self):
        dashboard = json.loads((MONITORING / "grafana-dashboard.json").read_text(encoding="utf-8"))
        self.assertEqual(dashboard["uid"], "trk-observability")
        panels = dashboard.get("panels", [])
        self.assertGreater(len(panels), 10)

        expr_count = 0
        for panel in panels:
            for target in panel.get("targets", []):
                expr = target.get("expr", "").strip()
                self.assertTrue(expr, f"empty PromQL expression in panel {panel.get('title')!r}")
                expr_count += 1
                for metric in PROM_METRIC_RE.findall(expr):
                    self.assertIn(
                        metric,
                        self.exported_trk_metrics,
                        f"dashboard panel {panel.get('title')!r} references unknown metric {metric!r}",
                    )
        self.assertGreater(expr_count, 15)

    def test_prometheus_alerts_yaml_structure_and_metrics(self):
        alerts = yaml.safe_load((MONITORING / "prometheus-alerts.yaml").read_text(encoding="utf-8"))
        self.assertEqual(alerts["apiVersion"], "monitoring.coreos.com/v1")
        self.assertEqual(alerts["kind"], "PrometheusRule")
        groups = alerts["spec"]["groups"]
        self.assertGreaterEqual(len(groups), 3)

        rule_count = 0
        for group in groups:
            self.assertTrue(group.get("name"))
            for rule in group.get("rules", []):
                rule_count += 1
                self.assertTrue(rule.get("alert"))
                self.assertTrue(rule.get("expr"))
                self.assertTrue(rule.get("for"))
                self.assertIn(rule["labels"]["severity"], {"critical", "warning", "info"})
                self.assertTrue(rule["annotations"].get("summary"))
                self.assertTrue(rule["annotations"].get("description"))
                self.assertTrue(rule["annotations"].get("runbook_url"))
                for metric in PROM_METRIC_RE.findall(rule["expr"]):
                    self.assertIn(
                        metric,
                        self.exported_trk_metrics,
                        f"alert {rule['alert']} references unknown metric {metric!r}",
                    )
        self.assertGreaterEqual(rule_count, 7)


class HelmPresetsAndK3sSchemaMatrixTest(unittest.TestCase):
    """Validate all 8 S3 provider presets and k3s profiles against values.schema.json (Draft-07)."""

    @classmethod
    def setUpClass(cls):
        cls.default_values = yaml.safe_load((CHART / "values.yaml").read_text(encoding="utf-8"))
        cls.schema = json.loads((CHART / "values.schema.json").read_text(encoding="utf-8"))

    def validate_schema(self, values_obj):
        if jsonschema is None:
            self.skipTest("python3-jsonschema is not installed")
        jsonschema.Draft7Validator.check_schema(self.schema)
        jsonschema.Draft7Validator(self.schema).validate(values_obj)

    def test_default_values_and_all_eight_presets_validate_and_align_s3_ports(self):
        self.validate_schema(self.default_values)
        actual = sorted(p.name for p in PRESETS.glob("values-*.yaml"))
        self.assertEqual(actual, sorted(EXPECTED_PRESETS))

        for preset_name in EXPECTED_PRESETS:
            with self.subTest(preset=preset_name):
                overlay = yaml.safe_load((PRESETS / preset_name).read_text(encoding="utf-8"))
                self.assertIsInstance(overlay, dict)
                merged = deep_merge(self.default_values, overlay)
                self.validate_schema(merged)

                endpoint = merged.get("s3", {}).get("endpoint", "")
                if endpoint:
                    parsed = urlparse(endpoint)
                    if parsed.port is not None:
                        egress_ports = merged.get("networkPolicy", {}).get("egress", {}).get("s3Ports", [])
                        self.assertIn(
                            parsed.port,
                            egress_ports,
                            f"{preset_name} endpoint {endpoint!r} uses explicit port {parsed.port} "
                            f"missing from networkPolicy.egress.s3Ports ({egress_ports})",
                        )

    def test_all_k3s_yaml_files_validate(self):
        k3s_files = sorted(p.name for p in K3S.glob("*.yaml"))
        self.assertTrue({"file.yaml", "local.yaml", "cluster.yaml", "external.yaml"}.issubset(set(k3s_files)))

        for name in k3s_files:
            with self.subTest(file=name):
                docs = [d for d in yaml.safe_load_all((K3S / name).read_text(encoding="utf-8")) if d is not None]
                self.assertGreaterEqual(len(docs), 1)
                if name in {"file.yaml", "local.yaml", "cluster.yaml", "external.yaml"}:
                    self.assertEqual(len(docs), 1)
                    self.validate_schema(deep_merge(self.default_values, docs[0]))
                else:
                    for doc in docs:
                        self.assertIn("apiVersion", doc)
                        self.assertIn("kind", doc)
                        self.assertTrue(doc.get("metadata", {}).get("name"))

    def test_runbook_helm_cronjob_examples_validate_against_chart_schema(self):
        runbook_text = DR_RUNBOOK.read_text(encoding="utf-8")
        yaml_blocks = re.findall(r"```yaml\n(# values-dr-backup-[^\n]+\n.*?)```", runbook_text, flags=re.DOTALL)
        self.assertGreaterEqual(len(yaml_blocks), 2, "expected cluster and single-node Helm YAML examples in runbook")
        for idx, block in enumerate(yaml_blocks):
            with self.subTest(example=idx):
                overlay = yaml.safe_load(block)
                self.assertTrue(overlay["backup"]["enabled"])
                self.validate_schema(deep_merge(self.default_values, overlay))


class DockerfileRuntimeOpsTest(unittest.TestCase):
    """Verify Dockerfile defines opt-in `runtime-ops` before the final `runtime` target."""

    def test_runtime_ops_stage_order_packages_and_non_root_user(self):
        stages = parse_dockerfile_stages(DOCKERFILE.read_text(encoding="utf-8"))
        stage_names = [name for name, _, _ in stages]
        self.assertIn("runtime-api", stage_names)
        self.assertIn("runtime-ops", stage_names)
        self.assertIn("runtime", stage_names)

        idx_api = stage_names.index("runtime-api")
        idx_ops = stage_names.index("runtime-ops")
        idx_runtime = stage_names.index("runtime")

        # `runtime` MUST remain the final stage so `docker build .` without `--target` is unchanged.
        self.assertEqual(idx_runtime, len(stages) - 1, "final Dockerfile stage must remain `runtime`")
        self.assertLess(idx_api, idx_ops)
        self.assertLess(idx_ops, idx_runtime)

        _, ops_base, ops_lines = stages[idx_ops]
        self.assertEqual(ops_base, "runtime-api")
        self.assertEqual(ops_lines[0], "USER root")
        self.assertEqual(ops_lines[-1], "USER trk")

        joined_ops = "\n".join(ops_lines)
        self.assertIn("postgresql-client-17", joined_ops)
        self.assertIn("--no-install-recommends", joined_ops)
        self.assertIn("rm -rf /var/lib/apt/lists/*", joined_ops)
        self.assertIn("10001", joined_ops)

        # Ensure `runtime-api` and `runtime` stay minimal without postgresql-client.
        _, _, api_lines = stages[idx_api]
        _, runtime_base, runtime_lines = stages[idx_runtime]
        self.assertEqual(runtime_base, "runtime-api")
        self.assertNotIn("postgresql-client", "\n".join(api_lines))
        self.assertNotIn("postgresql-client", "\n".join(runtime_lines))
        self.assertIn("USER 10001:10001", api_lines)


class BackupAndRestoreRunbookTest(unittest.TestCase):
    """Verify docs/backup-and-restore.md covers all 4 modes, RPO/RTO matrix, and DR drill checklist."""

    def test_runbook_completeness(self):
        self.assertTrue(DR_RUNBOOK.is_file())
        text = DR_RUNBOOK.read_text(encoding="utf-8")

        required_markers = [
            "RPO / RTO Target Matrix",
            "`file`",
            "`sqlite`",
            "`local`",
            "`cluster`",
            "store.json",
            "catalog/CURRENT",
            "catalog.db",
            "trk_instance",
            "store_id",
            "VACUUM INTO",
            "pg_dump",
            "pg_current_wal_lsn()",
            "pg_restore",
            "--single-transaction",
            "--exit-on-error",
            "gc_pitr_horizon_ms",
            "AWS S3",
            "Cloudflare R2",
            "Google Cloud Storage",
            "MinIO",
            "RustFS",
            "Backblaze B2",
            "Ceph RGW",
            "runtime-ops",
            "concurrencyPolicy: Forbid",
            "sourcePvcName",
            "Quarterly Restore Drill Checklist",
            "trk store check",
            "KMS",
        ]
        for marker in required_markers:
            with self.subTest(marker=marker):
                self.assertIn(marker, text)


if __name__ == "__main__":
    unittest.main(verbosity=2)
