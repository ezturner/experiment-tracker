"""Validate Helm chart schemas offline and render deployment contracts with Helm and PyYAML."""

import copy
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

try:
    import jsonschema
except ImportError:  # pragma: no cover - fallback for runners without python3-jsonschema
    jsonschema = None

DEPLOY = Path(__file__).resolve().parent
CHART = DEPLOY.parent / "charts" / "experiment-tracker"
PRESETS = DEPLOY / "presets"
K3S = DEPLOY / "k3s"
RENDER = ["helm", "template", "tracker", str(CHART), "--namespace", "lab"]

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


def deep_merge(base, override):
    """Emulate Helm's coalesceTables deep-merge of values overlays onto values.yaml."""
    if not isinstance(base, dict) or not isinstance(override, dict):
        return copy.deepcopy(override)
    merged = copy.deepcopy(base)
    for key, val in override.items():
        if key in merged and isinstance(merged[key], dict) and isinstance(val, dict):
            merged[key] = deep_merge(merged[key], val)
        else:
            merged[key] = copy.deepcopy(val)
    return merged


def render(profile, *overrides):
    command = [*RENDER, "-f", str(K3S / f"{profile}.yaml"), *overrides]
    docs = yaml.safe_load_all(subprocess.check_output(command))
    return {(d["kind"], d["metadata"]["name"]): d for d in docs if d}


def render_values(*args):
    docs = yaml.safe_load_all(subprocess.check_output([*RENDER, *args]))
    return {(d["kind"], d["metadata"]["name"]): d for d in docs if d}


def render_preset(preset_name, *overrides):
    command = [*RENDER, "-f", str(PRESETS / preset_name), *overrides]
    docs = yaml.safe_load_all(subprocess.check_output(command))
    return {(d["kind"], d["metadata"]["name"]): d for d in docs if d}


class SchemaTest(unittest.TestCase):
    """Offline YAML and JSON Schema Draft-07 validation (runs without requiring `helm`)."""

    @classmethod
    def setUpClass(cls):
        cls.chart_meta = yaml.safe_load((CHART / "Chart.yaml").read_text(encoding="utf-8"))
        cls.default_values = yaml.safe_load((CHART / "values.yaml").read_text(encoding="utf-8"))
        cls.schema = json.loads((CHART / "values.schema.json").read_text(encoding="utf-8"))
        if jsonschema is None and shutil.which("helm") is None:
            raise RuntimeError("Either jsonschema or helm must be installed to validate values.schema.json")

    def validate_values(self, merged_values):
        if jsonschema is not None:
            jsonschema.Draft7Validator(self.schema).validate(merged_values)
            return
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", encoding="utf-8") as handle:
            yaml.safe_dump(merged_values, handle)
            handle.flush()
            subprocess.check_output([*RENDER, "-f", handle.name], stderr=subprocess.STDOUT)

    def assert_invalid_values(self, patch):
        merged = deep_merge(self.default_values, patch)
        if jsonschema is not None:
            with self.assertRaises(jsonschema.ValidationError):
                jsonschema.Draft7Validator(self.schema).validate(merged)
            return
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", encoding="utf-8") as handle:
            yaml.safe_dump(merged, handle)
            handle.flush()
            result = subprocess.run([*RENDER, "-f", handle.name], capture_output=True)
            self.assertNotEqual(result.returncode, 0)

    def test_chart_metadata(self):
        self.assertEqual(self.chart_meta["apiVersion"], "v2")
        self.assertEqual(self.chart_meta["name"], "experiment-tracker")
        self.assertEqual(self.chart_meta["version"], "0.2.0")
        self.assertEqual(self.chart_meta["appVersion"], "0.1.0")

    def test_schema_is_valid_draft7(self):
        self.assertEqual(self.schema["$schema"], "https://json-schema.org/draft-07/schema#")
        if jsonschema is not None:
            jsonschema.Draft7Validator.check_schema(self.schema)

    def test_default_values_match_schema_and_preserve_reservations(self):
        self.validate_values(self.default_values)
        # Preserve P3a-1 reservation: keep PR #16's backends.nvmeCacheMiB without adding backends.nvmeCache.
        self.assertEqual(self.default_values["backends"]["nvmeCacheMiB"], 0)
        self.assertNotIn("nvmeCache", self.default_values["backends"])

    def test_k3s_yaml_files_and_profiles_match_schema(self):
        k3s_files = sorted(p.name for p in K3S.glob("*.yaml"))
        self.assertTrue({"file.yaml", "local.yaml", "cluster.yaml", "external.yaml"}.issubset(set(k3s_files)))
        for name in k3s_files:
            with self.subTest(file=name):
                docs = [d for d in yaml.safe_load_all((K3S / name).read_text(encoding="utf-8")) if d is not None]
                self.assertGreaterEqual(len(docs), 1)
                if name in {"file.yaml", "local.yaml", "cluster.yaml", "external.yaml"}:
                    self.assertEqual(len(docs), 1)
                    merged = deep_merge(self.default_values, docs[0])
                    self.validate_values(merged)
                else:
                    # Lab backing service manifests (e.g. postgres.yaml, rustfs.yaml).
                    for doc in docs:
                        self.assertIn("apiVersion", doc)
                        self.assertIn("kind", doc)

    def test_all_eight_provider_presets_match_schema(self):
        actual = sorted(p.name for p in PRESETS.glob("*.yaml"))
        self.assertEqual(actual, sorted(EXPECTED_PRESETS))
        for name in EXPECTED_PRESETS:
            with self.subTest(preset=name):
                overlay = yaml.safe_load((PRESETS / name).read_text(encoding="utf-8"))
                self.assertIsInstance(overlay, dict)
                merged = deep_merge(self.default_values, overlay)
                self.validate_values(merged)

    def test_valid_feature_combinations_match_schema(self):
        valid_overlays = [
            {"mode": "sqlite", "backends": {"nvmeCacheMiB": 1024}},
            {"mode": "cluster", "replicaCount": 3, "disruption": {"minAvailable": 2}},
            {"mode": "cluster", "replicaCount": 3, "disruption": {"minAvailable": "50%"}},
            {"mode": "cluster", "replicaCount": 3, "disruption": {"maxUnavailable": 1}},
            {
                "mode": "cluster",
                "s3": {"authMode": "irsa"},
                "serviceAccount": {"create": True, "name": "trk-sa"},
            },
            {
                "mode": "cluster",
                "s3": {"authMode": "podIdentity"},
                "serviceAccount": {"create": False, "name": "precreated-sa", "automountServiceAccountToken": True},
            },
            {
                "mode": "cluster",
                "s3": {"authMode": "anonymous", "endpoint": "http://rustfs:9000", "bucket": "trk", "region": "us-east-1"},
            },
            {"mode": "cluster", "router": {"autoscaling": {"enabled": True, "minReplicas": 2, "maxReplicas": 6}}},
            {"backup": {"enabled": True, "schedule": "0 2 * * *"}},
            {
                "ingress": {
                    "enabled": True,
                    "className": "nginx",
                    "hosts": [{"host": "trk.example.com", "paths": [{"path": "/", "pathType": "Prefix"}]}],
                }
            },
            {"gateway": {"enabled": True, "parentRefs": [{"name": "internal-gw"}]}},
            {"tls": {"caBundle": {"secretName": "internal-ca-secret", "key": "ca.pem"}}},
        ]
        for idx, overlay in enumerate(valid_overlays):
            with self.subTest(case=idx, overlay=overlay):
                self.validate_values(deep_merge(self.default_values, overlay))

    def test_schema_rejects_unsafe_configurations(self):
        invalid_cases = {
            "file_multi_replica": {"mode": "file", "replicaCount": 2},
            "sqlite_multi_replica": {"mode": "sqlite", "replicaCount": 2},
            "local_multi_replica": {"mode": "local", "replicaCount": 2},
            "zero_server_replicas": {"mode": "cluster", "replicaCount": 0},
            "zero_router_replicas": {"mode": "cluster", "router": {"replicaCount": 0}},
            "unknown_mode": {"mode": "unknown"},
            "empty_existing_secret": {"existingSecret": ""},
            "conflicting_pdb_budgets": {
                "mode": "cluster",
                "disruption": {"minAvailable": 1, "maxUnavailable": 1},
            },
            "irsa_with_automount_disabled": {
                "mode": "cluster",
                "s3": {"authMode": "irsa"},
                "serviceAccount": {"automountServiceAccountToken": False},
            },
            "pod_identity_with_automount_disabled": {
                "mode": "cluster",
                "s3": {"authMode": "podIdentity"},
                "serviceAccount": {"automountServiceAccountToken": False},
            },
            "workload_identity_with_automount_disabled": {
                "mode": "cluster",
                "s3": {"authMode": "workloadIdentity"},
                "serviceAccount": {"automountServiceAccountToken": False},
            },
            "irsa_without_service_account": {
                "mode": "cluster",
                "s3": {"authMode": "irsa"},
                "serviceAccount": {"create": False, "name": ""},
            },
            "unknown_s3_auth_mode": {"mode": "cluster", "s3": {"authMode": "kerberos"}},
            "backup_enabled_without_schedule": {"backup": {"enabled": True, "schedule": ""}},
            "statefulset_hpa_forbidden": {"autoscaling": {"enabled": True}},
            "router_hpa_in_single_node_mode": {
                "mode": "file",
                "router": {"autoscaling": {"enabled": True}},
            },
            "router_hpa_when_router_disabled": {
                "mode": "cluster",
                "router": {"enabled": False, "autoscaling": {"enabled": True}},
            },
            "conflicting_ca_bundle_sources": {
                "tls": {"caBundle": {"configMapName": "ca-cm", "secretName": "ca-sec"}},
            },
            "ingress_enabled_without_hosts": {"ingress": {"enabled": True, "hosts": []}},
            "gateway_enabled_without_parent_refs": {"gateway": {"enabled": True, "parentRefs": []}},
            "reserved_nvme_cache_object_rejected": {
                "backends": {"nvmeCache": {"size": "50Gi"}},
            },
        }
        for name, patch in invalid_cases.items():
            with self.subTest(case=name):
                self.assert_invalid_values(patch)


class ChartEnvironmentTest(unittest.TestCase):
    def test_ci_requires_helm_binary(self):
        if os.environ.get("GITHUB_ACTIONS") == "true" or os.environ.get("CI") == "true":
            self.assertIsNotNone(shutil.which("helm"), "helm CLI must be present in CI")


@unittest.skipUnless(shutil.which("helm") is not None, "helm CLI not installed locally; offline SchemaTest still ran")
class ChartTest(unittest.TestCase):
    def test_profiles(self):
        for profile, count in [("file", 1), ("local", 1), ("cluster", 2), ("external", 3)]:
            with self.subTest(profile=profile):
                objects = render(profile)
                server = objects["StatefulSet", "tracker"]["spec"]
                pod = server["template"]["spec"]
                env = {item["name"]: item for item in pod["containers"][0]["env"]}
                self.assertEqual(server["replicas"], count)
                self.assertEqual(env["TRK_MODE"]["value"], profile if count == 1 else "cluster")
                self.assertIn("secretKeyRef", env["TRK_TOKEN"]["valueFrom"])
                self.assertEqual("TRK_DATABASE_URL" in env, profile != "file")
                self.assertEqual("TRK_S3_BUCKET" in env, count > 1)
                self.assertEqual("volumeClaimTemplates" in server, count == 1)
                self.assertEqual(any(v["name"] == "data" and "emptyDir" in v for v in pod["volumes"]), count > 1)
                service = objects["Service", "tracker"]["spec"]
                self.assertEqual(service["type"], "ClusterIP")
                self.assertEqual(service["selector"]["app.kubernetes.io/component"], "server" if count == 1 else "router")
                self.assertEqual(("Deployment", "tracker-router") in objects, count > 1)
                peers = objects["Service", "tracker-peers"]["spec"]
                self.assertTrue(peers["publishNotReadyAddresses"])

    def test_resize_updates_router_membership_and_rollout(self):
        def routing(count):
            objects = render("cluster", "--set", f"replicaCount={count}")
            config = objects["ConfigMap", "tracker-router"]["data"]["haproxy.cfg"]
            template = objects["Deployment", "tracker-router"]["spec"]["template"]
            backends = {}
            current = None
            for line in config.splitlines():
                stripped = line.strip()
                if stripped.startswith("backend "):
                    current = stripped.split()[1]
                    backends[current] = []
                elif stripped.startswith(("frontend ", "global", "defaults", "resolvers ")):
                    current = None
                elif current is not None and stripped.startswith("server "):
                    backends[current].append(stripped)
            self.assertEqual(set(backends), {"trackers", "trackers_watch"})
            for name, servers in backends.items():
                with self.subTest(backend=name, count=count):
                    self.assertEqual(len(servers), count)
                    for i in range(count):
                        self.assertIn(
                            f"tracker-{i}.tracker-peers.lab.svc.cluster.local:8080",
                            servers[i],
                        )
            return template["metadata"]["annotations"]["checksum/config"]

        self.assertNotEqual(routing(2), routing(4))

    def test_sqlite_and_nvme_overrides(self):
        by_key = render_values(
            "--set", "mode=sqlite",
            "--set", "backends.nvmeCacheMiB=1024",
        )
        server = by_key["StatefulSet", "tracker"]["spec"]
        env = {item["name"]: item for item in server["template"]["spec"]["containers"][0]["env"]}
        self.assertEqual(env["TRK_MODE"]["value"], "sqlite")
        self.assertNotIn("TRK_DATABASE_URL", env)
        self.assertEqual(env["TRK_NVME_CACHE_MIB"]["value"], "1024")
        self.assertIn("volumeClaimTemplates", server)

    def test_catalog_backend_override_controls_database_url(self):
        # mode=file with explicit backends.catalog=postgres must wire TRK_DATABASE_URL
        by_key = render_values(
            "--set", "mode=file",
            "--set", "backends.catalog=postgres",
        )
        env = {item["name"]: item for item in by_key["StatefulSet", "tracker"]["spec"]["template"]["spec"]["containers"][0]["env"]}
        self.assertIn("TRK_DATABASE_URL", env)

        # mode=local with explicit backends.catalog=sqlite must omit TRK_DATABASE_URL
        by_key = render_values(
            "--set", "mode=local",
            "--set", "backends.catalog=sqlite",
        )
        env = {item["name"]: item for item in by_key["StatefulSet", "tracker"]["spec"]["template"]["spec"]["containers"][0]["env"]}
        self.assertNotIn("TRK_DATABASE_URL", env)

    def test_unsafe_settings_are_rejected(self):
        for settings in (
            "mode=file,replicaCount=2",
            "mode=sqlite,replicaCount=2",
            "mode=local,replicaCount=2",
            "mode=cluster,replicaCount=0",
            "mode=cluster,router.replicaCount=0",
            "mode=unknown",
            "existingSecret=",
            "mode=cluster,disruption.minAvailable=1,disruption.maxUnavailable=1",
            "mode=cluster,s3.authMode=irsa,serviceAccount.automountServiceAccountToken=false",
            "mode=cluster,s3.authMode=podIdentity,serviceAccount.automountServiceAccountToken=false",
            "mode=cluster,s3.authMode=irsa,serviceAccount.create=false,serviceAccount.name=",
            "backup.enabled=true",
            "autoscaling.enabled=true",
            "mode=file,router.autoscaling.enabled=true",
            "mode=cluster,router.enabled=false,router.autoscaling.enabled=true",
            "tls.caBundle.configMapName=cm,tls.caBundle.secretName=sec",
            "ingress.enabled=true",
            "gateway.enabled=true",
        ):
            with self.subTest(settings=settings):
                result = subprocess.run([*RENDER, "--set", settings], capture_output=True)
                self.assertNotEqual(result.returncode, 0)

    def test_helm_lint_strict_default_and_all_presets(self):
        subprocess.check_output(["helm", "lint", "--strict", str(CHART)], stderr=subprocess.STDOUT)
        for name in EXPECTED_PRESETS:
            with self.subTest(preset=name):
                subprocess.check_output(
                    ["helm", "lint", "--strict", str(CHART), "-f", str(PRESETS / name)],
                    stderr=subprocess.STDOUT,
                )

    def test_all_eight_provider_presets_render_contracts(self):
        for name in EXPECTED_PRESETS:
            with self.subTest(preset=name):
                objects = render_preset(name)
                cm = objects["ConfigMap", "tracker-s3"]["data"]
                self.assertIn("TRK_S3_ENDPOINT", cm)
                self.assertIn("TRK_S3_BUCKET", cm)
                self.assertIn("TRK_S3_REGION", cm)
                self.assertEqual(cm["TRK_S3_CREATE_BUCKET"], "false")
                self.assertEqual(cm["TRK_S3_ALLOW_HTTP"], "false")

                server = objects["StatefulSet", "tracker"]["spec"]["template"]
                self.assertIn("checksum/s3-config", server["metadata"]["annotations"])
                pod = server["spec"]
                container = pod["containers"][0]
                self.assertEqual(
                    container["lifecycle"]["preStop"]["exec"]["command"],
                    ["sh", "-c", "sleep 5"],
                )
                data_vol = next(v for v in pod["volumes"] if v["name"] == "data")
                self.assertEqual(data_vol["emptyDir"]["sizeLimit"], "20Gi")

                env = {item["name"]: item for item in container["env"]}
                self.assertEqual(env["TRK_S3_ENDPOINT"]["valueFrom"]["configMapKeyRef"]["name"], "tracker-s3")
                self.assertEqual(env["TRK_S3_BUCKET"]["valueFrom"]["configMapKeyRef"]["name"], "tracker-s3")
                self.assertEqual(env["TRK_S3_REGION"]["valueFrom"]["configMapKeyRef"]["name"], "tracker-s3")

                if name == "values-aws-irsa.yaml":
                    self.assertNotIn("TRK_S3_ACCESS_KEY", env)
                    self.assertNotIn("TRK_S3_SECRET_KEY", env)
                else:
                    self.assertIn("secretKeyRef", env["TRK_S3_ACCESS_KEY"]["valueFrom"])
                    self.assertIn("secretKeyRef", env["TRK_S3_SECRET_KEY"]["valueFrom"])

                if name in {"values-minio.yaml", "values-ceph-rgw.yaml"}:
                    self.assertEqual(env["SSL_CERT_FILE"]["value"], "/etc/trk/certs/ca.crt")
                    ca_mount = next(m for m in container["volumeMounts"] if m["name"] == "ca-bundle")
                    self.assertEqual(ca_mount["mountPath"], "/etc/trk/certs/ca.crt")
                    self.assertTrue(ca_mount["readOnly"])

    def test_irsa_token_mount_asymmetry_and_legacy_secret_fallback(self):
        # IRSA preset: server mounts projected SA token and omits static S3 keys; router keeps automount=false.
        irsa_objs = render_preset("values-aws-irsa.yaml")
        sa = irsa_objs["ServiceAccount", "experiment-tracker"]
        self.assertTrue(sa["automountServiceAccountToken"])
        self.assertIn("eks.amazonaws.com/role-arn", sa["metadata"]["annotations"])

        server_pod = irsa_objs["StatefulSet", "tracker"]["spec"]["template"]["spec"]
        router_pod = irsa_objs["Deployment", "tracker-router"]["spec"]["template"]["spec"]
        self.assertEqual(server_pod["serviceAccountName"], "experiment-tracker")
        self.assertTrue(server_pod["automountServiceAccountToken"])
        self.assertFalse(router_pod["automountServiceAccountToken"])

        # Legacy existingSecret-only cluster profile: no tracker-s3 ConfigMap, all 5 TRK_S3_* keys from Secret, automount=false.
        legacy_objs = render("cluster")
        self.assertNotIn(("ConfigMap", "tracker-s3"), legacy_objs)
        legacy_pod = legacy_objs["StatefulSet", "tracker"]["spec"]["template"]["spec"]
        self.assertFalse(legacy_pod["automountServiceAccountToken"])
        legacy_env = {item["name"]: item for item in legacy_pod["containers"][0]["env"]}
        for key in ("TRK_S3_ENDPOINT", "TRK_S3_BUCKET", "TRK_S3_REGION", "TRK_S3_ACCESS_KEY", "TRK_S3_SECRET_KEY"):
            self.assertEqual(legacy_env[key]["valueFrom"]["secretKeyRef"]["name"], "trk-credentials")

    def test_haproxy_trusted_proxies_timeouts_and_isolated_metrics(self):
        # Default cluster config: unconditional header stripping, no :8404 listener.
        default_cfg = render("cluster")["ConfigMap", "tracker-router"]["data"]["haproxy.cfg"]
        self.assertIn("http-request del-header x-forwarded-for\n", default_cfg)
        self.assertNotIn("trusted_proxy", default_cfg)
        self.assertNotIn("prometheus-exporter", default_cfg)

        # Trusted proxies + router metrics enabled.
        objs = render(
            "cluster",
            "--set", "router.trustedProxyCidrs={10.0.0.0/8,172.16.0.0/12}",
            "--set", "router.metrics.enabled=true",
            "--set", "router.maxconn=8192",
            "--set", "router.serverMaxconn=2048",
            "--set", "router.watchMaxconn=1024",
            "--set", "router.timeouts.tunnel=7200s",
        )
        cfg = objs["ConfigMap", "tracker-router"]["data"]["haproxy.cfg"]
        self.assertIn("maxconn 8192", cfg)
        self.assertIn("maxconn 2048", cfg)
        self.assertIn("maxconn 1024", cfg)
        self.assertIn("timeout tunnel 7200s", cfg)
        self.assertIn("acl trusted_proxy src 10.0.0.0/8 172.16.0.0/12", cfg)
        self.assertIn("http-request del-header x-forwarded-for if !trusted_proxy", cfg)
        self.assertIn("http-request del-header x-real-ip if !trusted_proxy", cfg)
        self.assertIn("frontend metrics\n    bind :8404", cfg)
        self.assertIn("http-request use-service prometheus-exporter if { path /metrics }", cfg)

        # Ensure :8404 is NEVER exposed on the public tracker Service.
        public_ports = [p["port"] for p in objs["Service", "tracker"]["spec"]["ports"]]
        self.assertEqual(public_ports, [8080])
        router_metrics_ports = [p["port"] for p in objs["Service", "tracker-router-metrics"]["spec"]["ports"]]
        self.assertEqual(router_metrics_ports, [8404])

    def test_ingress_gateway_networkpolicy_observability_hpa_pdb_and_backup(self):
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", encoding="utf-8") as overlay:
            yaml.safe_dump(
                {
                    "mode": "cluster",
                    "replicaCount": 3,
                    "serviceAccount": {
                        "create": True,
                        "name": "trk-irsa",
                        "annotations": {"eks.amazonaws.com/role-arn": "arn:aws:iam::123456789012:role/trk"},
                    },
                    "s3": {
                        "authMode": "irsa",
                        "endpoint": "https://s3.us-west-2.amazonaws.com",
                        "bucket": "trk-prod",
                        "region": "us-west-2",
                        "prefix": "env/prod",
                        "virtualHostedStyle": True,
                        "createBucket": False,
                        "sse": "aws:kms",
                        "sseKmsKeyId": "arn:aws:kms:us-west-2:123456789012:key/abcd",
                    },
                    "tls": {
                        "caBundle": {
                            "secretName": "corp-root-ca",
                            "key": "root.pem",
                        }
                    },
                    "metrics": {"enabled": True, "port": 9090},
                    "router": {
                        "metrics": {"enabled": True, "port": 8404},
                        "autoscaling": {
                            "enabled": True,
                            "minReplicas": 2,
                            "maxReplicas": 8,
                            "targetCPUUtilizationPercentage": 70,
                        },
                    },
                    "disruption": {"minAvailable": "50%"},
                    "ingress": {
                        "enabled": True,
                        "className": "nginx",
                        "annotations": {"nginx.ingress.kubernetes.io/proxy-buffering": "off"},
                        "hosts": [
                            {
                                "host": "trk.internal.example",
                                "paths": [{"path": "/", "pathType": "Prefix"}],
                            }
                        ],
                        "tls": [{"secretName": "trk-tls", "hosts": ["trk.internal.example"]}],
                    },
                    "gateway": {
                        "enabled": True,
                        "parentRefs": [{"name": "platform-gateway", "namespace": "infra"}],
                        "hostnames": ["trk.internal.example"],
                        "timeouts": {"request": "3600s"},
                    },
                    "networkPolicy": {
                        "enabled": True,
                        "metricsFrom": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "monitoring"}}}],
                    },
                    "serviceMonitor": {"enabled": True, "labels": {"release": "prometheus"}},
                    "prometheusRule": {"enabled": True, "labels": {"release": "prometheus"}},
                    "backup": {
                        "enabled": True,
                        "schedule": "0 3 * * *",
                        "image": {"tag": "0.1.0-ops"},
                    },
                },
                overlay,
            )
            overlay.flush()
            objs = render_values("-f", overlay.name)

        # Router-only HPA (never an HPA for StatefulSet/tracker); router Deployment omits static spec.replicas.
        hpas = [d for (kind, _), d in objs.items() if kind == "HorizontalPodAutoscaler"]
        self.assertEqual(len(hpas), 1)
        self.assertEqual(hpas[0]["spec"]["scaleTargetRef"]["name"], "tracker-router")
        self.assertNotIn("replicas", objs["Deployment", "tracker-router"]["spec"])

        # PDB uses minAvailable: "50%" without maxUnavailable.
        pdb_spec = objs["PodDisruptionBudget", "tracker-server"]["spec"]
        self.assertEqual(pdb_spec["minAvailable"], "50%")
        self.assertNotIn("maxUnavailable", pdb_spec)

        # Ingress & HTTPRoute target public Service tracker:8080.
        ing = objs["Ingress", "tracker"]["spec"]
        self.assertEqual(ing["ingressClassName"], "nginx")
        self.assertEqual(ing["rules"][0]["http"]["paths"][0]["backend"]["service"]["name"], "tracker")
        route = objs["HTTPRoute", "tracker"]["spec"]
        self.assertEqual(route["rules"][0]["backendRefs"][0]["name"], "tracker")
        self.assertEqual(route["rules"][0]["timeouts"]["request"], "3600s")

        # NetworkPolicies cover server, router, and backup pods.
        self.assertIn(("NetworkPolicy", "tracker-server"), objs)
        self.assertIn(("NetworkPolicy", "tracker-router"), objs)
        self.assertIn(("NetworkPolicy", "tracker-backup"), objs)

        # ServiceMonitors & PrometheusRule rendered for both server and router metrics.
        self.assertIn(("ServiceMonitor", "tracker"), objs)
        self.assertIn(("ServiceMonitor", "tracker-router"), objs)
        self.assertIn(("PrometheusRule", "tracker"), objs)
        server_env = {
            item["name"]: item
            for item in objs["StatefulSet", "tracker"]["spec"]["template"]["spec"]["containers"][0]["env"]
        }
        self.assertEqual(server_env["TRK_METRICS_LISTEN"]["value"], "0.0.0.0:9090")

        # Backup CronJob inherits IRSA SA, automount=true, non-root securityContext, CA bundle Secret, and S3 ConfigMap.
        cron = objs["CronJob", "tracker-backup"]["spec"]
        self.assertEqual(cron["schedule"], "0 3 * * *")
        self.assertEqual(cron["concurrencyPolicy"], "Forbid")
        job_pod = cron["jobTemplate"]["spec"]["template"]["spec"]
        self.assertEqual(job_pod["serviceAccountName"], "trk-irsa")
        self.assertTrue(job_pod["automountServiceAccountToken"])
        self.assertTrue(job_pod["securityContext"]["runAsNonRoot"])
        backup_container = job_pod["containers"][0]
        self.assertEqual(backup_container["args"], ["store", "backup"])
        backup_env = {item["name"]: item for item in backup_container["env"]}
        self.assertEqual(backup_env["SSL_CERT_FILE"]["value"], "/etc/trk/certs/ca.crt")
        self.assertIn("TRK_DATABASE_URL", backup_env)
        self.assertEqual(backup_env["TRK_S3_PREFIX"]["valueFrom"]["configMapKeyRef"]["name"], "tracker-s3")
        self.assertEqual(backup_env["TRK_S3_SSE"]["valueFrom"]["configMapKeyRef"]["name"], "tracker-s3")
        self.assertEqual(backup_env["TRK_S3_SSE_KMS_KEY_ID"]["valueFrom"]["configMapKeyRef"]["name"], "tracker-s3")
        self.assertNotIn("TRK_S3_ACCESS_KEY", backup_env)
        ca_vol = next(v for v in job_pod["volumes"] if v["name"] == "ca-bundle")
        self.assertEqual(ca_vol["secret"]["secretName"], "corp-root-ca")
        self.assertEqual(ca_vol["secret"]["items"][0]["key"], "root.pem")


if __name__ == "__main__":
    unittest.main()
