"""Offline contract tests for S3 provider presets and release/infrastructure GitHub workflows.

Complements `deploy/terraform/scripts/verify_helm_contract.py` (which validates OpenTofu plan JSON
and Helm template renders) with two fast, zero-cloud-credential CI gates:
1. `PresetsContractTest`: validates every `deploy/presets/values-*.yaml` overlay against
   `charts/experiment-tracker/values.schema.json` (Draft-07) and cross-checks that any explicit
   port in `s3.endpoint` (e.g. `:9000`, `:7480`) is included in `networkPolicy.egress.s3Ports`.
2. `WorkflowSecurityContractTest`: verifies `.github/workflows/{infra,release}.yml` pin every
   `uses:` action to a full 40-char commit SHA, declare minimal top-level `permissions:
   {contents: read}`, never interpolate `${{ ... }}` expressions directly into `run:` shell
   commands, and strictly isolate `packages: write` / `id-token: write` / `attestations: write`
   away from read-only dry-run jobs onto tag-only publish jobs.
"""

from __future__ import annotations

import copy
import json
import re
import unittest
from pathlib import Path
from urllib.parse import urlparse

import jsonschema
import yaml

DEPLOY_DIR = Path(__file__).resolve().parent
REPO_ROOT = DEPLOY_DIR.parent
CHART_DIR = REPO_ROOT / "charts" / "experiment-tracker"
PRESETS_DIR = DEPLOY_DIR / "presets"
WORKFLOWS_DIR = REPO_ROOT / ".github" / "workflows"

SHA_PINNED_USES_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+@[0-9a-f]{40}$")
WRITE_PERMISSIONS = {"packages", "id-token", "attestations"}

REQUIRED_PRESETS = {
    "values-aws-s3.yaml",
    "values-aws-irsa.yaml",
    "values-r2.yaml",
    "values-gcs-hmac.yaml",
    "values-minio.yaml",
    "values-rustfs.yaml",
    "values-b2.yaml",
    "values-ceph-rgw.yaml",
}


def deep_merge(base: dict, override: dict) -> dict:
    """Emulate Helm's coalesceTables deep-merge of `values` overlays onto `values.yaml`."""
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


def check_preset_endpoint_port_contract(preset_name: str, raw_preset: dict) -> None:
    """Ensure any explicit port in `s3.endpoint` is permitted by `networkPolicy.egress.s3Ports`."""
    endpoint = (raw_preset.get("s3") or {}).get("endpoint", "")
    if not endpoint:
        return
    parsed = urlparse(endpoint)
    if parsed.scheme not in ("http", "https"):
        raise AssertionError(
            f"{preset_name}: s3.endpoint {endpoint!r} must use an http or https scheme"
        )
    if parsed.port is not None:
        s3_ports = ((raw_preset.get("networkPolicy") or {}).get("egress") or {}).get(
            "s3Ports", []
        )
        if parsed.port not in s3_ports:
            raise AssertionError(
                f"{preset_name} sets explicit s3.endpoint port :{parsed.port} ({endpoint!r}) "
                f"without including {parsed.port} in networkPolicy.egress.s3Ports (got {s3_ports!r})"
            )


class PresetsContractTest(unittest.TestCase):
    """Verify all `deploy/presets/values-*.yaml` validate and keep NetworkPolicy S3 ports synced."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.default_values = yaml.safe_load(
            (CHART_DIR / "values.yaml").read_text(encoding="utf-8")
        )
        cls.schema = json.loads((CHART_DIR / "values.schema.json").read_text(encoding="utf-8"))
        jsonschema.Draft7Validator.check_schema(cls.schema)
        cls.validator = jsonschema.Draft7Validator(cls.schema)

    def test_presets_validate_against_helm_schema_and_sync_s3_egress_ports(self) -> None:
        preset_files = sorted(PRESETS_DIR.glob("values-*.yaml"))
        discovered = {p.name for p in preset_files}
        self.assertTrue(
            REQUIRED_PRESETS.issubset(discovered),
            f"Missing expected S3 presets: {REQUIRED_PRESETS - discovered}",
        )

        for preset_path in preset_files:
            with self.subTest(preset=preset_path.name):
                raw_preset = yaml.safe_load(preset_path.read_text(encoding="utf-8"))
                self.assertIsInstance(raw_preset, dict)
                merged = deep_merge(self.default_values, raw_preset)
                self.validator.validate(merged)
                check_preset_endpoint_port_contract(preset_path.name, raw_preset)

    def test_negative_preset_contract_guards(self) -> None:
        with self.assertRaises(AssertionError):
            check_preset_endpoint_port_contract(
                "synthetic-missing-port.yaml",
                {
                    "s3": {"endpoint": "https://minio.internal:9443"},
                    "networkPolicy": {"egress": {"s3Ports": [443]}},
                },
            )
        with self.assertRaises(jsonschema.ValidationError):
            self.validator.validate(
                deep_merge(self.default_values, {"s3": {"unknownDriftedKey": True}})
            )


class WorkflowSecurityContractTest(unittest.TestCase):
    """Verify `.github/workflows/{infra,release}.yml` supply-chain and least-privilege contracts."""

    @staticmethod
    def _iter_key_strings(node: object, target_key: str, location: str = "") -> list[tuple[str, str]]:
        found: list[tuple[str, str]] = []
        if isinstance(node, dict):
            for k, v in node.items():
                path = f"{location}.{k}" if location else str(k)
                if k == target_key and isinstance(v, str):
                    found.append((path, v))
                else:
                    found.extend(
                        WorkflowSecurityContractTest._iter_key_strings(v, target_key, path)
                    )
        elif isinstance(node, list):
            for idx, item in enumerate(node):
                found.extend(
                    WorkflowSecurityContractTest._iter_key_strings(
                        item, target_key, f"{location}[{idx}]"
                    )
                )
        return found

    def test_infra_and_release_workflows_pin_all_actions_to_40_char_shas(self) -> None:
        for wf_name in ("infra.yml", "release.yml"):
            wf_path = WORKFLOWS_DIR / wf_name
            self.assertTrue(wf_path.exists(), f"Missing workflow file {wf_path}")
            wf = yaml.safe_load(wf_path.read_text(encoding="utf-8"))
            self.assertIsInstance(wf, dict)

            self.assertEqual(
                wf.get("permissions"),
                {"contents": "read"},
                f"{wf_name} must declare minimal top-level `permissions: {{contents: read}}`",
            )

            uses_refs = self._iter_key_strings(wf, "uses")
            self.assertGreater(len(uses_refs), 0, f"{wf_name} has no `uses:` steps")
            for step_path, ref in uses_refs:
                self.assertRegex(
                    ref,
                    SHA_PINNED_USES_RE,
                    f"{wf_name} ({step_path}) uses non-SHA-pinned action {ref!r}",
                )

    def test_infra_and_release_workflows_never_interpolate_expressions_into_run_scripts(self) -> None:
        for wf_name in ("infra.yml", "release.yml"):
            wf = yaml.safe_load((WORKFLOWS_DIR / wf_name).read_text(encoding="utf-8"))
            run_blocks = self._iter_key_strings(wf, "run")
            self.assertGreater(len(run_blocks), 0, f"{wf_name} has no `run:` steps")
            for step_path, script in run_blocks:
                self.assertNotIn(
                    "${{",
                    script,
                    f"{wf_name} ({step_path}) interpolates a `${{{{ ... }}}}` GitHub expression "
                    f"directly into a `run:` shell script; pass values via `env:` instead",
                )

    def test_release_workflow_isolates_write_permissions_to_tag_only_publish_jobs(self) -> None:
        release_wf = yaml.safe_load((WORKFLOWS_DIR / "release.yml").read_text(encoding="utf-8"))
        # PyYAML 1.1 parses bare `on:` as boolean `True`.
        triggers = release_wf.get("on") or release_wf.get(True)
        self.assertIsInstance(triggers, dict)
        self.assertIn("v*.*.*", triggers["push"]["tags"])
        dry_run_input = triggers["workflow_dispatch"]["inputs"]["dry_run"]
        self.assertEqual(dry_run_input["type"], "boolean")
        self.assertIs(dry_run_input["default"], True)

        jobs = release_wf["jobs"]
        expected_jobs = {
            "verify",
            "docker-dry-run",
            "docker-publish",
            "helm-dry-run",
            "helm-publish",
        }
        self.assertEqual(set(jobs.keys()), expected_jobs)

        # Read-only verification & dry-run jobs must never hold write/OIDC/attestation permissions.
        for ro_job in ("verify", "docker-dry-run", "helm-dry-run"):
            perms = jobs[ro_job].get("permissions", {"contents": "read"})
            self.assertEqual(
                perms,
                {"contents": "read"},
                f"Read-only job {ro_job!r} must only have `contents: read` (got {perms!r})",
            )
            for forbidden in WRITE_PERMISSIONS:
                self.assertNotIn(forbidden, perms)

        for dry_job in ("docker-dry-run", "helm-dry-run"):
            cond = str(jobs[dry_job].get("if", ""))
            self.assertIn(
                "needs.verify.outputs.publish != 'true'",
                cond,
                f"{dry_job} must run only when `needs.verify.outputs.publish != 'true'`",
            )

        # Publish jobs must require `github.event_name == 'push'`, `publish == 'true'`, AND `refs/tags/v` ref guard.
        for pub_job in ("docker-publish", "helm-publish"):
            cond = str(jobs[pub_job].get("if", ""))
            self.assertIn("github.event_name == 'push'", cond)
            self.assertIn("needs.verify.outputs.publish == 'true'", cond)
            self.assertIn("startsWith(github.ref, 'refs/tags/v')", cond)
            perms = jobs[pub_job].get("permissions", {})
            self.assertEqual(
                perms,
                {
                    "contents": "read",
                    "packages": "write",
                    "id-token": "write",
                    "attestations": "write",
                },
            )

        # Verify `verify` never permits `workflow_dispatch` to set `publish = True`.
        verify_scripts = "\n".join(
            script for _, script in self._iter_key_strings(jobs["verify"], "run")
        )
        self.assertIn('publish = event_name == "push"', verify_scripts)

        # Both docker jobs must build `runtime` and `runtime-api` and scan BOTH amd64 and arm64.
        for docker_job in ("docker-dry-run", "docker-publish"):
            targets = {
                item["target"] for item in jobs[docker_job]["strategy"]["matrix"]["include"]
            }
            self.assertEqual(targets, {"runtime", "runtime-api"})
            job_scripts = "\n".join(
                script for _, script in self._iter_key_strings(jobs[docker_job], "run")
            )
            self.assertIn("trivy image", job_scripts)
            self.assertIn("for arch in amd64 arm64", job_scripts)

        # `docker-dry-run` must export per-platform OCI tarballs (`-amd64.tar` & `-arm64.tar`) and scan them via `--input`.
        dry_outputs = {
            step.get("with", {}).get("outputs")
            for step in jobs["docker-dry-run"]["steps"]
            if isinstance(step, dict)
            and str(step.get("uses", "")).startswith("docker/build-push-action@")
        }
        self.assertEqual(
            dry_outputs,
            {
                "type=oci,dest=/tmp/image-${{ matrix.target }}-amd64.tar",
                "type=oci,dest=/tmp/image-${{ matrix.target }}-arm64.tar",
            },
        )
        dry_scripts = "\n".join(
            script for _, script in self._iter_key_strings(jobs["docker-dry-run"], "run")
        )
        self.assertIn('--input "/tmp/image-${TARGET_NAME}-${arch}.tar"', dry_scripts)

        # Publish Trivy scan must bind `IMAGE_DIGEST` to `steps.build.outputs.digest` and scan both platforms by digest.
        publish_scripts = "\n".join(
            script for _, script in self._iter_key_strings(jobs["docker-publish"], "run")
        )
        self.assertIn("${IMAGE_NAME}@${IMAGE_DIGEST}", publish_scripts)
        self.assertIn('--platform "linux/${arch}"', publish_scripts)

        trivy_publish_steps = [
            step
            for step in jobs["docker-publish"]["steps"]
            if isinstance(step, dict) and "trivy image" in str(step.get("run", ""))
        ]
        self.assertEqual(len(trivy_publish_steps), 1)
        trivy_publish_env = trivy_publish_steps[0].get("env", {})
        self.assertEqual(
            trivy_publish_env.get("IMAGE_DIGEST"),
            "${{ steps.build.outputs.digest }}",
        )
        self.assertEqual(
            trivy_publish_env.get("IMAGE_NAME"),
            "${{ steps.meta.outputs.image_name }}",
        )

        publish_build_uses = [
            ref
            for _, ref in self._iter_key_strings(jobs["docker-publish"], "uses")
            if ref.startswith("docker/build-push-action@")
        ]
        self.assertEqual(
            len(publish_build_uses),
            1,
            "docker-publish must invoke docker/build-push-action exactly once (no rebuild for Trivy)",
        )

        # Documented Wave 5 `runtime-ops` plug-in point must remain present.
        raw_release = (WORKFLOWS_DIR / "release.yml").read_text(encoding="utf-8")
        self.assertIn("runtime-ops", raw_release)


if __name__ == "__main__":
    unittest.main()
