"""Optional drop-in `wandb` module backed by `trk.wandb`.

Install `python/wandb_shim` (or add it to `PYTHONPATH`) to redirect `import wandb` to `trk`
with zero code changes.
"""

from __future__ import annotations

import sys
import trk.wandb as _trk_wandb

# Point `sys.modules["wandb"]` directly at `trk.wandb` so mutable module attributes such as
# `wandb.run` stay 100% synchronized between `import wandb` and `import trk.wandb`.
sys.modules[__name__] = _trk_wandb
