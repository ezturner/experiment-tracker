#!/usr/bin/env python3
"""Run isolated regression suites against the locked checkout. Run from the repository root."""
import argparse
import contextlib
import json
import os
import pathlib
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent
ROOT = pathlib.Path.cwd()
SUITES = {p.parent.name: p for p in sorted((HERE / "reviewers").glob("*/probe.rs"))}
SUPPLEMENTS = {
    "slots": ("ui/slots", "audit_curve_resource_keys"),
    "transcripts": ("client_state/rollout", "rollout_"),
    "parity": ("store/parity", ""),
    "identity": ("integrations/identity", "identity_"),
    "canary": ("operations/rollout", ""),
    "provider": ("sql/provider", ""),
    "compare": ("evals/peer", ""),
    "boundary": ("api/boundary", "boundary_"),
    "descendant": ("api/descendant", "detached_intermediate_"),
    "ordering": ("client_state/ordering", "ready_reply_before_switch_back"),
    "handoff": ("integrations/handoff", "handoff_"),
    "endpoint": ("evals/endpoint", ""),
    "ownership": ("data_correctness/ownership", "ownership_"),
    "budget": ("sql/budget", ""),
    "upgrade": ("durability/upgrade", ""),
    "publication": ("catalog/publication", ""),
    "recount": ("operations/recount", ""),
}
LIBS = set("""trk_core trk_store trk_sql trk_mcp trk_compat trk_server trk_viz_data trk_viz_scene
trk_shaders tokio tempfile arrow_array arrow_schema arrow_select serde_json futures bytes axum tracing
bytemuck egui eframe egui_extras web_time tower http_body_util datafusion serde reqwest""".split())


def prepare(env):
    args = ["cargo", "test", "--workspace", "--release", "--locked", "--all-features",
            "--no-run", "--message-format=json"]
    output = subprocess.check_output(args, env=env, text=True)
    libs = {}
    for line in output.splitlines():
        item = json.loads(line)
        if item.get("reason") != "compiler-artifact":
            continue
        target = item["target"]
        name = target["name"]
        if name == "trk" and target["kind"] == ["bin"] and item.get("executable") and not item["profile"]["test"]:
            env["CARGO_BIN_EXE_trk"] = item["executable"]
        if name not in LIBS or (name == "reqwest" and "reqwest@0.12." not in item["package_id"]):
            continue
        for filename in item["filenames"]:
            if filename.endswith(".rlib"):
                libs.setdefault(name, filename)
    assert pathlib.Path(env["CARGO_BIN_EXE_trk"]).is_file()
    deps = pathlib.Path(libs["trk_store"]).parent
    cmd = ["rustc", "--test", "--edition=2024", "-C", "debuginfo=0", "-L", "dependency=" + str(deps)]
    for name, filename in libs.items():
        cmd += ["--extern", f"{name}={filename}"]
    return cmd


@contextlib.contextmanager
def disposable_cluster(env):
    # Only this function enables the five ignored service tests. Never use an existing project.
    with socket.socket() as db, socket.socket() as s3:
        db.bind(("127.0.0.1", 0))
        s3.bind(("127.0.0.1", 0))
        pg_port, s3_port = db.getsockname()[1], s3.getsockname()[1]
    project = "trk-audit-" + secrets.token_hex(8)
    command = ["docker", "compose", "-f", str(ROOT / "docker-compose.yml"),
               "--env-file", os.devnull, "-p", project, "--profile", "cluster"]
    e = dict(env, TRK_PG_PORT=str(pg_port), TRK_S3_PORT=str(s3_port),
             TRK_DATABASE_URL=f"postgres://trk:trk@127.0.0.1:{pg_port}/trk",
             TRK_S3_ENDPOINT=f"http://127.0.0.1:{s3_port}",
             TRK_REQUIRE_PG="1", TRK_REQUIRE_CLUSTER="1", TRK_AUDIT_DISPOSABLE="1")
    try:
        subprocess.run(command + ["up", "-d", "--wait"], env=e, check=True)
        health = e["TRK_S3_ENDPOINT"] + "/health"
        for _ in range(35):
            try:
                with urllib.request.urlopen(health, timeout=1) as r:
                    if r.status == 200:
                        break
            except OSError:
                time.sleep(1)
        else:
            raise RuntimeError("Disposable RustFS failed to become ready")
        yield e
    finally:
        subprocess.run(command + ["down", "-v"], env=e, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suites", nargs="*", help="default all. Available: " + ", ".join(SUITES))
    parser.add_argument("--cluster", action="store_true", help="also run store tests on fresh Docker services")
    parser.add_argument("--extra", action="store_true", help="select supplementary suites: " + ", ".join(SUPPLEMENTS))
    parser.add_argument("--filter", default="", help="substring matched against Rust test names")
    args = parser.parse_args()
    tests = SUITES
    if args.extra:
        tests = {key: HERE / "reviewers" / (prefix + ".rs") for key, (prefix, _) in SUPPLEMENTS.items()}
    selected = args.suites or sorted(tests)
    if not (ROOT / "crates/trk-store").is_dir() or not (ROOT / "Cargo.lock").is_file():
        parser.error("Run this from the experiment-tracker checkout")
    if not set(selected).issubset(tests):
        parser.error("Unknown suite. Available: " + ", ".join(tests))
    if {"ui", "slots", "transcripts"}.intersection(selected) and HERE.parent != (ROOT / "target").resolve():
        parser.error("Unpack this directory immediately under <repo>/target for the headless UI test")
    if args.cluster and "store" not in selected:
        parser.error("Use --cluster with the store suite or with no suite names")
    env = {k: v for k, v in os.environ.items() if not k.startswith("TRK_")}
    env.update(NO_PROXY="127.0.0.1,localhost", no_proxy="127.0.0.1,localhost")
    cmd = prepare(env)
    failed = []
    for name in selected:
        print("==", name, "==", flush=True)
        source = tests[name]
        with tempfile.TemporaryDirectory(dir=source.parent) as temp:
            exe = pathlib.Path(temp) / "tests"
            subprocess.run(cmd + [str(source), "-o", str(exe)], env=env, check=True)
            flags = ["--test-threads=1", "--nocapture"]
            if name == "ui":
                if not args.filter:
                    flags.append("audit_")
            if args.extra and SUPPLEMENTS[name][1]:
                if args.filter and args.filter not in SUPPLEMENTS[name][1] and SUPPLEMENTS[name][1] not in args.filter:
                    parser.error("Use the supplemental suite without --filter")
                if not args.filter:
                    flags.append(SUPPLEMENTS[name][1])
            if args.filter:
                flags.append(args.filter)
            live = args.cluster and name == "store"
            if live:
                flags.append("--include-ignored")
            with (disposable_cluster(env) if live else contextlib.nullcontext(env)) as test_env:
                if subprocess.call([str(exe), *flags], env=test_env):
                    failed.append(name)
    if failed:
        print("Suites with failing assertions:", ", ".join(failed))
    return int(bool(failed))


if __name__ == "__main__":
    sys.exit(main())
