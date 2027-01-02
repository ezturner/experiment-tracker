"""Offline operational contract tests for Docker Compose profiles, monitoring provisioning,
Helm provider presets, Dockerfile `runtime-ops` stage isolation, and the DR runbook.

Run with:
    python3 -m unittest deploy/test_ops_matrix.py -v
"""

import copy
import json
import re
import shlex
import shutil
import subprocess
import unittest
from dataclasses import dataclass, field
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
SHA256_DIGEST_RE = re.compile(r"@sha256:[0-9a-f]{64}$")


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


@dataclass
class DockerInstruction:
    keyword: str
    arguments: str


@dataclass
class DockerStage:
    index: int
    base: str
    alias: str | None
    instructions: list[DockerInstruction] = field(default_factory=list)


def parse_dockerfile_stages(text: str) -> list[DockerStage]:
    """Structurally parse a Dockerfile into ordered stages and `(KEYWORD, arguments)` instructions."""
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

    stages: list[DockerStage] = []
    from_re = re.compile(r"^FROM\s+(?:--platform=\S+\s+)?(\S+)(?:\s+AS\s+(\S+))?\s*$", re.IGNORECASE)
    instr_re = re.compile(r"^([A-Z]+)\s+(.*)$", re.DOTALL)

    for line in logical_lines:
        from_match = from_re.match(line)
        if from_match:
            stages.append(
                DockerStage(
                    index=len(stages),
                    base=from_match.group(1),
                    alias=from_match.group(2),
                )
            )
            continue
        instr_match = instr_re.match(line)
        if instr_match and stages:
            stages[-1].instructions.append(
                DockerInstruction(
                    keyword=instr_match.group(1).upper(),
                    arguments=instr_match.group(2).strip(),
                )
            )
    return stages


def extract_pg_cli_invocations(markdown_text: str) -> list[str]:
    """Extract every shell command segment invoking `pg_dump`, `pg_restore`, or `psql` in fenced blocks."""
    fenced_blocks = re.findall(r"```(?:bash|sh|yaml)\n(.*?)```", markdown_text, flags=re.DOTALL)
    invocations = []
    pg_cmd_re = re.compile(r"(?:^|[;&|]\s*|\$\()\s*(pg_dump|pg_restore|psql)\b")

    for block in fenced_blocks:
        # Join backslash-continued lines inside shell scripts and YAML block scalars.
        logical = re.sub(r"\\\n\s*", " ", block)
        for line in logical.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            if pg_cmd_re.search(stripped):
                invocations.append(stripped)
    return invocations


class ComposeMatrixTest(unittest.TestCase):
    """Validate docker-compose.yml profile isolation, loopback bindings, and host mount paths."""

    @classmethod
    def setUpClass(cls):
        cls.compose = yaml.safe_load(COMPOSE_FILE.read_text(encoding="utf-8"))

    def test_default_and_existing_services_preserve_contracts(self):
        services = self.compose["services"]
        for expected in ("tracker", "postgres", "rustfs"):
            self.assertIn(expected, services)

        # `postgres` is the only profile-less service started by a plain `docker compose up -d`.
        default_services = [name for name, svc in services.items() if "profiles" not in svc]
        self.assertEqual(default_services, ["postgres"])
        self.assertEqual(services["postgres"]["image"], "postgres:17-alpine")
        self.assertEqual(services["postgres"]["ports"], ["127.0.0.1:${TRK_PG_PORT:-5432}:5432"])
        self.assertEqual(services["postgres"]["volumes"], ["postgres:/var/lib/postgresql/data"])

        # `tracker` stays in `app` profile, exposes only loopback :8080 externally, and enables
        # internal metrics on :9090 for Compose `prometheus` scraping.
        self.assertEqual(services["tracker"]["profiles"], ["app"])
        self.assertEqual(services["tracker"]["ports"], ["127.0.0.1:${TRK_PORT:-8080}:8080"])
        self.assertEqual(services["tracker"]["volumes"], ["tracker-data:/var/lib/trk"])
        self.assertEqual(
            expand_compose_defaults(services["tracker"]["environment"]["TRK_METRICS_LISTEN"]),
            "0.0.0.0:9090",
        )

        self.assertEqual(services["rustfs"]["profiles"], ["cluster"])
        self.assertRegex(services["rustfs"]["image"], SHA256_DIGEST_RE)
        self.assertEqual(services["rustfs"]["ports"], ["127.0.0.1:${TRK_S3_PORT:-9000}:9000"])
        self.assertEqual(services["rustfs"]["volumes"], ["objects:/data"])

    def test_opt_in_minio_is_digest_pinned_and_observability_is_version_pinned(self):
        services = self.compose["services"]
        self.assertIn("minio", services)
        self.assertEqual(services["minio"]["profiles"], ["minio"])
        resolved_img = expand_compose_defaults(services["minio"]["image"])
        self.assertRegex(
            resolved_img,
            SHA256_DIGEST_RE,
            f"minio default image {resolved_img!r} must be pinned by @sha256 digest",
        )
        self.assertNotIn("docker.io/minio/minio", resolved_img)

        self.assertEqual(expand_compose_defaults(services["minio"]["environment"]["MINIO_ROOT_USER"]), "trkstore")
        self.assertEqual(
            expand_compose_defaults(services["minio"]["environment"]["MINIO_ROOT_PASSWORD"]),
            "trk-local-only",
        )
        self.assertEqual(expand_compose_defaults(services["minio"]["environment"]["TRK_S3_BUCKET"]), "trk")
        self.assertIn("healthcheck", services["minio"])
        hc_cmd = " ".join(services["minio"]["healthcheck"]["test"])
        self.assertIn("mc mb --ignore-existing", hc_cmd)
        self.assertIn("minio-data:/data", services["minio"]["volumes"])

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

    def test_all_exposed_ports_bind_strictly_to_loopback_without_any_collisions(self):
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

        self.assertEqual(resolved_ports_by_service["rustfs"], [9000])
        self.assertEqual(resolved_ports_by_service["minio"], [9002, 9003])
        self.assertEqual(resolved_ports_by_service["prometheus"], [9091])
        self.assertEqual(resolved_ports_by_service["grafana"], [3000])

        # Verify zero host-port collisions even when ALL profiles (including `cluster` + `minio`) run together.
        seen_ports = {}
        for name, host_ports in resolved_ports_by_service.items():
            for host_port in host_ports:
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
            ["--profile", "app", "--profile", "cluster", "--profile", "minio", "--profile", "observability"],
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
        exported = set(PROM_METRIC_RE.findall(METRICS_RS.read_text(encoding="utf-8")))
        exported |= set(PROM_METRIC_RE.findall(STORE_METRICS_DOCS.read_text(encoding="utf-8")))
        cls.exported_trk_metrics = exported
        cls.compose = yaml.safe_load(COMPOSE_FILE.read_text(encoding="utf-8"))

    def test_prometheus_yml_active_targets_match_docker_compose_without_crd_crash(self):
        prom_text = (MONITORING / "prometheus.yml").read_text(encoding="utf-8")
        prom_cfg = yaml.safe_load(prom_text)
        self.assertIsInstance(prom_cfg, dict)

        # Documented optional HAProxy router job stays commented out until a router is running.
        self.assertIn("experiment-tracker-router", prom_text)
        self.assertIn(":8404", prom_text)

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
        self.assertEqual(set(jobs.keys()), {"experiment-tracker"})
        self.assertEqual(jobs["experiment-tracker"].get("metrics_path", "/metrics"), "/metrics")

        trk_targets = [t for sc in jobs["experiment-tracker"]["static_configs"] for t in sc["targets"]]
        self.assertEqual(trk_targets, ["tracker:9090"])

        # Cross-check against docker-compose.yml `tracker` service name and TRK_METRICS_LISTEN port.
        compose_services = self.compose["services"]
        for target in trk_targets:
            svc_name, port_str = target.split(":", 1)
            self.assertIn(svc_name, compose_services, f"active scrape target {target!r} has no Compose service")
            metrics_listen = expand_compose_defaults(
                compose_services[svc_name]["environment"]["TRK_METRICS_LISTEN"]
            )
            self.assertTrue(
                metrics_listen.endswith(f":{port_str}"),
                f"Compose {svc_name} TRK_METRICS_LISTEN ({metrics_listen!r}) does not match target {target!r}",
            )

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

        grafana_mounts = self.compose["services"]["grafana"]["volumes"]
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
    """Structurally verify Dockerfile defines opt-in `runtime-ops` before the final `runtime` stage."""

    def test_runtime_ops_stage_structure_ordering_and_non_root_user(self):
        stages = parse_dockerfile_stages(DOCKERFILE.read_text(encoding="utf-8"))
        by_alias = {s.alias: s for s in stages if s.alias is not None}
        for required in ("runtime-api", "runtime-ops", "runtime"):
            self.assertIn(required, by_alias)

        api_stage = by_alias["runtime-api"]
        ops_stage = by_alias["runtime-ops"]
        runtime_stage = by_alias["runtime"]

        # `runtime` MUST remain the final stage so `docker build .` without `--target` is unchanged.
        self.assertEqual(stages[-1].alias, "runtime", "final Dockerfile stage must remain `runtime`")
        self.assertLess(api_stage.index, ops_stage.index)
        self.assertLess(ops_stage.index, runtime_stage.index)
        self.assertEqual(ops_stage.base, "runtime-api")
        self.assertEqual(runtime_stage.base, "runtime-api")

        user_instructions = [i.arguments for i in ops_stage.instructions if i.keyword == "USER"]
        self.assertEqual(user_instructions, ["root", "10001:10001"])
        self.assertEqual(ops_stage.instructions[-1].keyword, "USER")
        self.assertEqual(ops_stage.instructions[-1].arguments, "10001:10001")

        run_commands = [i.arguments for i in ops_stage.instructions if i.keyword == "RUN"]
        self.assertGreaterEqual(len(run_commands), 1)
        joined_runs = "\n".join(run_commands)
        self.assertIn("postgresql-client-17", joined_runs)
        self.assertIn("sqlite3", joined_runs)
        self.assertIn("--no-install-recommends", joined_runs)
        self.assertIn("rm -rf /var/lib/apt/lists/*", joined_runs)
        self.assertIn("--uid 10001", joined_runs)
        self.assertIn("--gid 10001", joined_runs)

        # Ensure `runtime-api` and `runtime` never install postgresql-client/sqlite3 or end as root.
        for untouched in (api_stage, runtime_stage):
            body = "\n".join(f"{i.keyword} {i.arguments}" for i in untouched.instructions)
            self.assertNotIn("postgresql-client", body)
            self.assertNotIn("sqlite3", body)
        api_users = [i.arguments for i in api_stage.instructions if i.keyword == "USER"]
        self.assertEqual(api_users, ["10001:10001"])
        self.assertEqual([i for i in runtime_stage.instructions if i.keyword == "USER"], [])


class BackupAndRestoreRunbookTest(unittest.TestCase):
    """Verify docs/backup-and-restore.md covers all 4 modes, RPO/RTO matrix, and zero-argv credential safety."""

    @classmethod
    def setUpClass(cls):
        cls.runbook_text = DR_RUNBOOK.read_text(encoding="utf-8")

    def test_runbook_completeness(self):
        self.assertTrue(DR_RUNBOOK.is_file())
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
            "VolumeSnapshot",
            "current_schema()",
            "PGPASSFILE",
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
                self.assertIn(marker, self.runbook_text)

        # runtime-ops omits python3, and staging must never copy SQLite's transient -shm file.
        self.assertNotIn("python3", self.runbook_text)
        self.assertNotRegex(self.runbook_text, r"cp\s+[^\n]*catalog\.db-shm")

    def test_pg_cli_commands_never_pass_database_urls_or_passwords_on_argv(self):
        invocations = extract_pg_cli_invocations(self.runbook_text)
        self.assertGreaterEqual(len(invocations), 6, "expected multiple pg_dump/pg_restore/psql examples in runbook")

        forbidden_argv_patterns = (
            "TRK_DATABASE_URL",
            "DATABASE_URL",
            "postgres://",
            "postgresql://",
            "PGPASSWORD=",
        )
        for cmd_line in invocations:
            with self.subTest(cmd=cmd_line):
                for forbidden in forbidden_argv_patterns:
                    self.assertNotIn(
                        forbidden,
                        cmd_line,
                        f"PostgreSQL CLI command passes credential-bearing URI/secret on argv: {cmd_line!r}",
                    )
                # Also verify `--dbname` / `-d` is never given a URI or `$...DATABASE_URL` token.
                try:
                    tokens = shlex.split(cmd_line)
                except ValueError:
                    tokens = cmd_line.split()
                for tok in tokens:
                    self.assertFalse(
                        tok.startswith(("--dbname=postgres", "-dpostgres")),
                        f"PostgreSQL CLI token leaks connection URI on argv: {tok!r}",
                    )
                # Every `pg_restore` invocation must explicitly specify `-d` / `--dbname=` (PGDATABASE alone prints SQL to stdout).
                if tokens and tokens[0] == "pg_restore":
                    has_dbname = any(
                        tok == "-d" or tok.startswith(("--dbname=", "-d")) and len(tok) > 2
                        for tok in tokens[1:]
                    )
                    self.assertTrue(
                        has_dbname,
                        f"pg_restore example omits --dbname/-d (would dump SQL to stdout instead of restoring): {cmd_line!r}",
                    )


if __name__ == "__main__":
    unittest.main(verbosity=2)
