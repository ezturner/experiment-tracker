"""Render the deployment contracts offline with Helm and PyYAML."""

import subprocess
import unittest
from pathlib import Path

import yaml

DEPLOY = Path(__file__).resolve().parent
CHART = DEPLOY.parent / "charts" / "experiment-tracker"
RENDER = ["helm", "template", "tracker", CHART, "--namespace", "lab"]


def render(profile, *overrides):
    command = [*RENDER, "-f", DEPLOY / "k3s" / f"{profile}.yaml", *overrides]
    docs = yaml.safe_load_all(subprocess.check_output(command))
    return {(d["kind"], d["metadata"]["name"]): d for d in docs if d}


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

    def test_resize_updates_router_membership_and_rollout(self):
        def routing(count):
            objects = render("cluster", "--set", f"replicaCount={count}")
            config = objects["ConfigMap", "tracker-router"]["data"]["haproxy.cfg"]
            template = objects["Deployment", "tracker-router"]["spec"]["template"]
            # Both `trackers` and `trackers_watch` pools list every replica.
            self.assertEqual(config.count(".tracker-peers.lab.svc.cluster.local:8080"), count * 2)
            for i in range(count):
                self.assertIn(f"tracker-{i}.tracker-peers.lab.svc.cluster.local:8080", config)
            return template["metadata"]["annotations"]["checksum/config"]

        self.assertNotEqual(routing(2), routing(4))

    def test_sqlite_and_nvme_overrides(self):
        objects = yaml.safe_load_all(subprocess.check_output([
            *RENDER,
            "--set", "mode=sqlite",
            "--set", "backends.nvmeCacheMiB=1024",
        ]))
        by_key = {(d["kind"], d["metadata"]["name"]): d for d in objects if d}
        server = by_key["StatefulSet", "tracker"]["spec"]
        env = {item["name"]: item for item in server["template"]["spec"]["containers"][0]["env"]}
        self.assertEqual(env["TRK_MODE"]["value"], "sqlite")
        self.assertNotIn("TRK_DATABASE_URL", env)
        self.assertEqual(env["TRK_NVME_CACHE_MIB"]["value"], "1024")
        self.assertIn("volumeClaimTemplates", server)

    def test_clickhouse_overrides(self):
        objects = yaml.safe_load_all(subprocess.check_output([
            *RENDER,
            "-f", DEPLOY / "k3s" / "cluster.yaml",
            "--set", "backends.metrics=parquet-clickhouse",
            "--set", "backends.traces=clickhouse",
            "--set", "backends.tables=clickhouse",
            "--set", "backends.sql=hybrid",
            "--set", "backends.clickhouse.url=http://clickhouse:8123",
            "--set", "backends.clickhouse.engine=replicated-merge-tree",
            "--set", "backends.clickhouse.consistency=quorum-sequential",
            "--set", "backends.clickhouse.cluster=trk_cluster",
        ]))
        by_key = {(d["kind"], d["metadata"]["name"]): d for d in objects if d}
        server = by_key["StatefulSet", "tracker"]["spec"]
        env = {item["name"]: item for item in server["template"]["spec"]["containers"][0]["env"]}
        self.assertEqual(env["TRK_METRICS_BACKEND"]["value"], "parquet-clickhouse")
        self.assertEqual(env["TRK_TRACES_BACKEND"]["value"], "clickhouse")
        self.assertEqual(env["TRK_TABLES_BACKEND"]["value"], "clickhouse")
        self.assertEqual(env["TRK_SQL_BACKEND"]["value"], "hybrid")
        self.assertEqual(env["TRK_CLICKHOUSE_URL"]["value"], "http://clickhouse:8123")
        self.assertEqual(env["TRK_CLICKHOUSE_ENGINE"]["value"], "replicated-merge-tree")
        self.assertEqual(env["TRK_CLICKHOUSE_CONSISTENCY"]["value"], "quorum-sequential")
        self.assertEqual(env["TRK_CLICKHOUSE_CLUSTER"]["value"], "trk_cluster")

    def test_unsafe_settings_are_rejected(self):
        for settings in ("mode=file,replicaCount=2", "mode=sqlite,replicaCount=2",
                         "mode=local,replicaCount=2",
                         "mode=cluster,replicaCount=0", "mode=cluster,router.replicaCount=0",
                         "mode=unknown", "existingSecret="):
            with self.subTest(settings=settings):
                result = subprocess.run([*RENDER, "--set", settings], capture_output=True)
                self.assertNotEqual(result.returncode, 0)


if __name__ == "__main__":
    unittest.main()
