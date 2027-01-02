# `trk` Python SDK (with drop-in `wandb` compatibility)

Native Python bindings over Rust's [`trk-client`](../crates/trk-client) using PyO3 + maturin:

- **Non-blocking `log()`**: appends BLAKE3-checksummed frames to a local WAL spool (`spool.wal`) and returns immediately without touching the network.
- **Background uploader**: uploads binary `TRKB` frames on a dedicated Rust thread with idempotent `(attempt, writer, seq)` retries.
- **Fork-safe**: detects Unix `fork()` atomically and isolates child writers into `fork-<pid>/` spools without deadlocking on parent locks.
- **Bounded `finish()`**: drains pending records up to a time budget; any remainder can be synced later with `trk.sync(spool_dir)` or `trk sync`.
- **Drop-in `wandb` compatibility**: `import trk.wandb as wandb`, runtime `trk.install_wandb_shim()`, or optional `python/wandb_shim` package.

## Quick start

```python
import trk.wandb as wandb

with wandb.init(project="demo", config={"lr": 3e-4}) as run:
    wandb.define_metric("train.loss", summary="min", goal="minimize")
    for step in range(100):
        wandb.log({"train": {"loss": 1.0 / (step + 1)}})
```

### Zero-code-change `import wandb` shim

```python
import trk
trk.install_wandb_shim()

import wandb  # backed by trk.wandb
```

Or install the optional shim package in `python/wandb_shim` (or add it to `PYTHONPATH`).

> **Note:** Do not install `python/wandb_shim` into the same Python environment as the official `wandb` package, because both provide top-level `wandb/__init__.py`. When both packages coexist, use `import trk.wandb as wandb` or `trk.install_wandb_shim()`.

## Development

```sh
cd python
maturin develop
pytest
```
