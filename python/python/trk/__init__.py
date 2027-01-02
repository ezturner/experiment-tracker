"""Native Python SDK for `experiment-tracker` (`trk`) with drop-in `wandb` compatibility."""

from __future__ import annotations

from trk import wandb
from trk._api import Api, ApiRun
from trk._env import capture_python_env
from trk._errors import (
    InvalidArgumentError,
    ServerError,
    SpoolCorruptError,
    SpoolLockedError,
    TrkError,
    UploaderError,
)
from trk._http import TrkHttpClient as Client
from trk._native import (
    RunHandle,
    SyncStats,
    __version__,
    blake3_bytes,
    blake3_file,
    check_slug,
    normalize_slug,
    sync_spool,
)
from trk._run import Run, init, login, sync
from trk._types import AlertLevel, Artifact, Config, Histogram, Image, Routing, Settings, Summary, Table
from trk import integrations

install_wandb_shim = wandb.install
uninstall_wandb_shim = wandb.uninstall

__all__ = [
    "__version__",
    "AlertLevel",
    "Api",
    "ApiRun",
    "Artifact",
    "Client",
    "Config",
    "Histogram",
    "Image",
    "InvalidArgumentError",
    "Routing",
    "Run",
    "RunHandle",
    "ServerError",
    "Settings",
    "SpoolCorruptError",
    "SpoolLockedError",
    "Summary",
    "SyncStats",
    "Table",
    "TrkError",
    "UploaderError",
    "blake3_bytes",
    "blake3_file",
    "capture_python_env",
    "check_slug",
    "init",
    "install_wandb_shim",
    "integrations",
    "login",
    "normalize_slug",
    "sync",
    "sync_spool",
    "uninstall_wandb_shim",
    "wandb",
]
