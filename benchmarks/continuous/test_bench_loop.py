"""What makes a benchmark run a baseline. Needs no server and no GPU."""

import copy
import json
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import bench_loop

RECORDED = sorted(bench_loop.HIST_DIR.glob("*.json"))


def good() -> dict:
    """The newest recorded run, with the fields that older ones lack."""
    snap = json.loads(RECORDED[-1].read_text())
    snap.setdefault("fixture", {"runs": 10_006, "hero_steps": 393_216})
    for b in snap["endpoints"]:
        b.setdefault("warm_paths", ["cache"])
    return snap


class Baseline(unittest.TestCase):
    def refused(self, change, *reasons):
        """A run with this change is not saved, and the message says why."""
        snap = copy.deepcopy(good())
        change(snap, {b["name"]: b for b in snap["endpoints"]})
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(SystemExit) as stopped:
                bench_loop.save(snap, Path(d))
            self.assertEqual(list(Path(d).iterdir()), [])
        # A string as the exit code is printed, and the process then exits with 1.
        for reason in reasons:
            self.assertIn(reason, stopped.exception.code)

    def test_a_full_run_is_saved(self):
        with tempfile.TemporaryDirectory() as d:
            path = bench_loop.save(good(), Path(d) / "history")
            self.assertEqual(json.loads(path.read_text()), good())

    def test_the_quickstart_sample_is_refused(self):
        def change(snap, by_name):
            snap["fixture"] = {"runs": 46, "hero_steps": 32_768}
            by_name["hero_routing_sum_48x384"].update(rows=0, path="byte_range_exact")

        self.refused(change, "46 runs", "32768 hero_steps", "hero_routing_sum_48x384: 0 rows", "byte_range_exact")

    def test_answers_from_the_wrong_cache_are_refused(self):
        name = "hero_heatmap_48_layers"
        self.refused(lambda _, b: b[name].update(path="cache"), f"{name}: first answered by 'cache'")
        self.refused(lambda _, b: b[name].update(warm_paths=["cache", "pyramid_writer"]), f"{name}: repeats")

    def test_a_missing_endpoint_is_refused(self):
        self.refused(lambda snap, _: snap["endpoints"].pop(), "hero_find_anomalies")

    def test_a_failed_verifier_is_refused(self):
        self.refused(lambda snap, _: snap["rust_gpu_verify"].update(exit_code=1), "verify_gpu exited with 1")
        self.refused(lambda snap, _: snap["rust_gpu_verify"].update(lines=[]), "after 0 results")


class Measured(unittest.TestCase):
    def test_first_and_repeated_answers_are_told_apart(self):
        paths = iter(["pyramid_band", "cache", "mixed", "cache"])

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("x-trk-path", next(paths))
                self.send_header("x-trk-rows", "3")
                self.end_headers()

            def log_message(self, *_):
                pass

        with HTTPServer(("127.0.0.1", 0), Handler) as server:
            threading.Thread(target=server.serve_forever, daemon=True).start()
            b = bench_loop.bench_endpoint("x", f"http://127.0.0.1:{server.server_port}/", iters=3)
            server.shutdown()
        self.assertEqual((b["rows"], b["path"], b["warm_paths"]), (3, "pyramid_band", ["cache", "mixed"]))


if __name__ == "__main__":
    unittest.main()
