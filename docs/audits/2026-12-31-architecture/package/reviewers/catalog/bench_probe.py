"""Run the real benchmark HTTP loop on the README fixture, simulating only GPU failure."""
import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

sys.dont_write_bytecode = True
here = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("bench", "benchmarks/continuous/bench_loop.py")
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)
trk = (bench.REPO_ROOT / "target/release/trk").resolve()
env = {"RAYON_NUM_THREADS": "2", "TOKIO_WORKER_THREADS": "2"}
os.environ["no_proxy"] = "127.0.0.1"
with tempfile.TemporaryDirectory(dir=here) as d:
    args = ["--mode", "file", "--data", d]
    subprocess.run([trk, "bench", "seed-marin", *args, "--runs", "40", "--steps", "32768"], check=True, env=env)
    server = subprocess.Popen([trk, "serve", *args, "--listen", "127.0.0.1:0"], stdout=subprocess.PIPE,
                              text=True, env=env)
    try:
        line = server.stdout.readline()
        port = re.search(r"http://127\.0\.0\.1:(\d+)", line).group(1)
        print(line.strip())
        sys.argv = [bench.__file__, "--mode", "file", "--port", port]
        bench.HIST_DIR = Path(d) / "history"

        def use_test_server(cmd, **kwargs):
            assert cmd == [str(trk), "serve", "--mode", "file", "--listen", "127.0.0.1:" + port]
            return server

        def run(cmd, **kwargs):
            if cmd[0] == "git":
                return subprocess.run(cmd, **kwargs)
            assert cmd == ["cargo", "run", "--release", "--bin", "verify_gpu"]
            print("Simulating GPU verifier exit 1. GPU and Cargo are not invoked.")
            return subprocess.CompletedProcess(cmd, 1, "", "simulated failure")

        req = bench.http_req
        observations = []

        def record(url, body=None):
            resp = req(url, body)
            observations.append(((body or {}).get("kind", "columns"), resp["path"], resp["status"], resp["rows"]))
            return resp

        bench.subprocess = SimpleNamespace(Popen=use_test_server, run=run, DEVNULL=subprocess.DEVNULL)
        bench.http_req = record
        result = bench.main()
        print("Loop returned", result, "which exits with status 0")
        snap = json.loads(next(bench.HIST_DIR.glob("*.json")).read_text())
        print("Recorded GPU verification", snap["rust_gpu_verify"])
        for entry, count in Counter(observations).items():
            print(entry, count, "responses")
        routing = next(row for row in snap["endpoints"] if row["name"] == "hero_routing_sum_48x384")
        assert routing["rows"] == 48 * 384 and snap["rust_gpu_verify"]["exit_code"] == 0, (
            "a snapshot with an empty routing workload or failed GPU verification should fail the run")
    finally:
        if server.poll() is None:
            server.terminate()
            server.wait(timeout=5)
