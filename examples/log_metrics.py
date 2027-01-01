"""Log a small experiment to TRK_SERVER (default localhost) with an optional TRK_TOKEN.

Given the PROJECT/RUN of an earlier experiment, check that it still reads back.
"""

import json
import os
import random
import struct
import sys
import uuid
from urllib.request import Request, urlopen

VALUES = [1.0 / (step + 1) for step in range(10)]


def call(path, body, method="POST", **headers):
    server = os.getenv("TRK_SERVER", "http://127.0.0.1:8080").rstrip("/")
    request = Request(
        f"{server}/v1/{path}",
        data=json.dumps(body).encode(),
        method=method,
        headers={"Content-Type": "application/json", **headers},
    )
    if token := os.getenv("TRK_TOKEN"):
        request.add_header("Authorization", f"Bearer {token}")
    with urlopen(request, timeout=10) as response:
        return response.headers, response.read()


def send(path, body, method="POST"):
    return json.loads(call(path, body, method, Accept="application/json")[1])


def log():
    """Record the samples of a new run and return its project and name."""
    project = "demo"
    name = "example-" + uuid.uuid4().hex[:12]
    runs = f"projects/{project}/runs"
    run = f"{runs}/{name}"
    send(runs, {"name": name, "config": {"learning_rate": 0.001}})
    attempt = send(f"{run}/attempts", {"client_attempt_token": "first"})["attempt_id"]
    writer = send(f"{run}/attempts/{attempt}/writers", {"label": "trainer"})["writer_id"]

    batch = {
        "attempt": attempt,
        "writer": writer,
        "seq": 1,
        "points": [
            {"metric": "loss", "step": step, "value": value}
            for step, value in enumerate(VALUES)
        ],
    }
    send(f"{run}/batches", batch)
    # Simulate a lost acknowledgement by resending the identical batch.
    receipt = send(f"{run}/batches", batch)
    if not receipt["duplicate"]:
        raise RuntimeError("The retry was not recognized")
    # New samples wait in a write-ahead log. Sealing writes them to segment storage now, and fails
    # if that is broken. Otherwise the server would do it later, and nobody would be told.
    send(f"{run}/seal", {})
    send(run, {"state": "finished"}, method="PATCH")
    return project, name


def verify(project, name):
    """Check the sample count in SQL, and the samples themselves in segment storage."""
    result = send("query/sql", {
        "project": project,
        "run": name,
        "sql": "SELECT samples FROM metrics WHERE name = 'loss'",
    })
    count = result["rows"][0]["samples"]
    if count != len(VALUES):
        raise RuntimeError(f"Expected {len(VALUES)} samples, got {count}")

    # Asking for a range that nobody asked for before keeps the answer from coming out of a cache.
    query = {"kind": "scan", "metric": "loss", "step_range": [0, random.randrange(10, 1 << 40)]}
    headers, body = call(f"projects/{project}/runs/{name}/query", query, **{"X-Trk-Arrow-Compression": "none"})
    source, rows = headers["X-Trk-Path"], headers["X-Trk-Rows"]
    if (source, rows) != ("byte_range_exact", str(len(VALUES))):
        raise RuntimeError(f"Expected {len(VALUES)} samples from a segment, got {rows} from {source}")
    # An uncompressed Arrow column is plain numbers in a row, so this needs no Arrow library.
    if struct.pack(f"<{len(VALUES)}d", *VALUES) not in body:
        raise RuntimeError("The samples in the segment differ from the ones logged")
    print(f"{project}/{name} recorded {count} loss samples at snapshot {result['snapshot']}")


if __name__ == "__main__":
    verify(*(sys.argv[1].split("/") if len(sys.argv) > 1 else log()))
