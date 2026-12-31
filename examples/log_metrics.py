"""Log a small experiment to TRK_SERVER (default localhost) with an optional TRK_TOKEN."""

import json
import os
import uuid
from urllib.request import Request, urlopen


def send(path, body, method="POST"):
    server = os.getenv("TRK_SERVER", "http://127.0.0.1:8080").rstrip("/")
    request = Request(
        f"{server}/v1/{path}",
        data=json.dumps(body).encode(),
        method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    if token := os.getenv("TRK_TOKEN"):
        request.add_header("Authorization", f"Bearer {token}")
    with urlopen(request, timeout=10) as response:
        return json.load(response)


def main():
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
            {"metric": "loss", "step": step, "value": 1.0 / (step + 1)}
            for step in range(10)
        ],
    }
    send(f"{run}/batches", batch)
    # Simulate a lost acknowledgement by resending the identical batch.
    receipt = send(f"{run}/batches", batch)
    if not receipt["duplicate"]:
        raise RuntimeError("The retry was not recognized")
    send(run, {"state": "finished"}, method="PATCH")
    result = send("query/sql", {
        "project": project,
        "run": name,
        "sql": "SELECT samples FROM metrics WHERE name = 'loss'",
    })
    count = result["rows"][0]["samples"]
    if count != len(batch["points"]):
        raise RuntimeError(f"Expected 10 samples, got {count}")
    print(f"{project}/{name} recorded {count} loss samples at snapshot {result['snapshot']}")


if __name__ == "__main__":
    main()
