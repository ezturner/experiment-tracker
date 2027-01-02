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

    def test_unsafe_settings_are_rejected(self):
        for settings in ("mode=file,replicaCount=2", "mode=local,replicaCount=2",
                         "mode=cluster,replicaCount=0", "mode=cluster,router.replicaCount=0",
                         "mode=unknown", "existingSecret="):
            with self.subTest(settings=settings):
                result = subprocess.run([*RENDER, "--set", settings], capture_output=True)
                self.assertNotEqual(result.returncode, 0)


if __name__ == "__main__":
    unittest.main()
