from __future__ import annotations

import argparse
import math
from pathlib import Path
from typing import Any

import pytest

import trk
import trk.wandb as wandb
from trk import AlertLevel, Artifact, Config, Histogram, Image, Summary, Table


def test_config_dict_attr_update_and_namespace() -> None:
    cfg = Config({"lr": 1e-3, "batch_size": 32})
    assert cfg["lr"] == 1e-3
    assert cfg.lr == 1e-3
    assert "batch_size" in cfg
    assert len(cfg) == 2

    cfg.epochs = 10
    assert cfg["epochs"] == 10

    ns = argparse.Namespace(optimizer="adamw", weight_decay=0.01)
    cfg.update(ns)
    assert cfg.optimizer == "adamw"
    assert cfg["weight_decay"] == 0.01

    cfg.setdefaults({"lr": 999.0, "seed": 42})
    assert cfg.lr == 1e-3  # unchanged
    assert cfg.seed == 42  # added

    with pytest.raises(ValueError):
        cfg.update({"lr": 2e-3}, allow_val_change=False)
    cfg.update({"lr": 2e-3}, allow_val_change=True)
    assert cfg.lr == 2e-3

    del cfg.seed
    assert "seed" not in cfg
    assert cfg.as_dict()["optimizer"] == "adamw"


def test_summary_dict_attr_and_trk_wire_format() -> None:
    s = Summary()
    s._observe_scalar("loss", 2.0)
    s._observe_scalar("loss", 0.5)
    s._observe_scalar("loss", math.nan)
    s["custom"] = math.inf
    s.best_score = 0.99

    assert s.best_score == 0.99
    assert s["custom"] == math.inf
    wire = s.to_trk_summary()
    assert wire["loss"]["lst"] == "NaN"
    assert wire["loss"]["min"] == 0.5
    assert wire["loss"]["max"] == 2.0
    assert wire["custom"]["sum"] == "Infinity"
    assert wire["best_score"]["sum"] == 0.99


def test_table_operations_and_dataframe_interop() -> None:
    tbl = Table(columns=["step", "prompt", "score"], data=[[1, "hi", 0.8]])
    tbl.add_data(2, "bye", 0.95)
    tbl.add_column("passed", [True, True])

    assert len(tbl) == 2
    assert tbl.get_column("score") == [0.8, 0.95]
    assert tbl.get_index() == [0, 1]
    assert list(tbl.iterrows()) == [(0, [1, "hi", 0.8, True]), (1, [2, "bye", 0.95, True])]

    j = tbl.to_json_dict()
    assert j["_type"] == "table"
    assert j["nrows"] == 2 and j["ncols"] == 4
    assert "step,prompt,score,passed" in tbl.to_csv()

    class _FakeDF:
        columns = ["x", "y"]

        class _Vals:
            @staticmethod
            def tolist() -> list[list[int]]:
                return [[1, 2], [3, 4]]

        values = _Vals()

    from_df = Table(dataframe=_FakeDF())
    assert from_df.columns == ["x", "y"]
    assert from_df.data == [[1, 2], [3, 4]]


def test_image_from_arrays_bytes_path_and_pil_ducktype(tmp_path: Path) -> None:
    # 2D grayscale array
    gray = [[0, 128, 255], [64, 192, 32]]
    img_gray = Image(gray, caption="gray")
    assert img_gray.data.startswith(b"\x89PNG\r\n\x1a\n")
    assert img_gray.width == 3 and img_gray.height == 2
    assert img_gray.caption == "gray"
    assert len(img_gray.sha256_or_blake3) == 64

    # 3D RGB float [0, 1] array
    rgb = [[[0.0, 0.5, 1.0], [1.0, 0.0, 0.5]]]
    img_rgb = Image(rgb)
    assert img_rgb.data.startswith(b"\x89PNG\r\n\x1a\n")
    assert img_rgb.width == 2 and img_rgb.height == 1

    # From file path
    img_path = tmp_path / "sample.png"
    img_path.write_bytes(img_rgb.data)
    img_from_file = Image(img_path, caption="from-disk")
    assert img_from_file.data == img_rgb.data
    assert img_from_file.format == "png"

    # Duck-typed PIL image
    class _FakePIL:
        size = (4, 4)
        format = "PNG"

        def save(self, buf: Any, format: str = "PNG") -> None:
            _ = format
            buf.write(img_rgb.data)

    img_pil = Image(_FakePIL())
    assert img_pil.width == 4 and img_pil.height == 4
    assert img_pil.data == img_rgb.data


def test_histogram_computation_and_schema() -> None:
    h = Histogram([1.0, 2.0, 3.0, 4.0, 5.0, math.nan, math.inf], num_bins=4)
    assert len(h.histogram) == 4
    assert len(h.bins) == 5
    assert sum(h.histogram) == 5
    assert all(h.bins[i] < h.bins[i + 1] for i in range(4))
    spec = h.to_schema_spec()
    assert spec["type"] == "histogram"
    assert spec["edges"] == h.bins

    h_np = Histogram(np_histogram=([2, 5, 3], [0.0, 1.0, 2.0, 3.0]))
    assert h_np.histogram == [2, 5, 3]
    assert h_np.bins == [0.0, 1.0, 2.0, 3.0]

    h_const = Histogram([7.0, 7.0, 7.0])
    assert h_const.histogram == [3]
    assert h_const.bins[0] < h_const.bins[1]

    h_empty = Histogram([])
    assert h_empty.histogram == [0]


def test_artifact_building_and_local_roundtrip(tmp_path: Path) -> None:
    src_file = tmp_path / "weights.bin"
    src_file.write_bytes(b"\x00\x01\x02weights")
    src_dir = tmp_path / "dataset"
    src_dir.mkdir()
    (src_dir / "train.txt").write_text("hello", encoding="utf-8")
    (src_dir / "val.txt").write_text("world", encoding="utf-8")

    art = Artifact("my-model", type="model", description="checkpoint", metadata={"epoch": 3})
    art.add_file(src_file)
    art.add_dir(src_dir, name="data")
    art.add_reference("s3://bucket/extra.parquet", name="extra")
    with art.new_file("notes.txt") as fh:
        fh.write("created inline")
    art.add(Table(columns=["k"], data=[["v"]]), "metrics_table")

    assert len(art.files()) == 6
    assert art.size > 0
    assert len(art.digest) == 64

    with wandb.init(project="art-proj", name="producer", dir=tmp_path / "trk", mode="offline") as run:
        logged = run.log_artifact(art, aliases=["best", "latest"]).wait()
        assert logged.version == "v0"
        assert logged.state == "COMMITTED"

    with wandb.init(project="art-proj", name="consumer", dir=tmp_path / "trk", mode="offline") as run:
        used = run.use_artifact("my-model:best")
        assert used.version == "v0"
        with pytest.warns(UserWarning, match="Skipping external reference"):
            out = Path(used.download(root=tmp_path / "downloaded"))
        assert (out / "weights.bin").read_bytes() == b"\x00\x01\x02weights"
        assert (out / "data" / "train.txt").read_text(encoding="utf-8") == "hello"
        assert (out / "notes.txt").read_text(encoding="utf-8") == "created inline"


def test_watch_duck_typed_torch_module(tmp_path: Path) -> None:
    class _Handle:
        def __init__(self, hooks: list[Any], fn: Any) -> None:
            self._hooks = hooks
            self._fn = fn

        def remove(self) -> None:
            if self._fn in self._hooks:
                self._hooks.remove(self._fn)

    class _FakeParam:
        requires_grad = True

        def __init__(self, vals: list[float]) -> None:
            self._vals = vals
            self.hooks: list[Any] = []

        def tolist(self) -> list[float]:
            return list(self._vals)

        def register_hook(self, fn: Any) -> _Handle:
            self.hooks.append(fn)
            return _Handle(self.hooks, fn)

        def trigger_grad(self, grad: list[float]) -> None:
            for fn in list(self.hooks):
                fn(grad)

    class _FakeModel:
        def __init__(self) -> None:
            self.w = _FakeParam([3.0, 4.0])

        def named_parameters(self):
            return [("linear.weight", self.w)]

    model = _FakeModel()
    with wandb.init(project="watch-proj", name="watch-run", dir=tmp_path, mode="offline") as run:
        wandb.watch(model, log="all", log_freq=2)
        assert len(model.w.hooks) == 1

        # Trigger 2 backward passes -> hook logs on step 2
        model.w.trigger_grad([0.6, 0.8])
        model.w.trigger_grad([0.6, 0.8])
        wandb.log({"loss": 0.5})

        assert run.summary["gradients/linear.weight.norm"] == pytest.approx(1.0)
        assert run.summary["parameters/linear.weight.norm"] == pytest.approx(5.0)
        wandb.unwatch()
        assert len(model.w.hooks) == 0


def test_alert_rate_limiting_and_save_glob(tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    (work / "ckpt_1.pt").write_bytes(b"ckpt1")
    (work / "ckpt_2.pt").write_bytes(b"ckpt2")

    with wandb.init(project="util-proj", name="util-run", dir=tmp_path / "trk", mode="offline") as run:
        assert wandb.alert(title="Loss spike", text="loss=nan", level=AlertLevel.WARN, wait_duration=60) is True
        # Duplicate within wait_duration is rate-limited
        assert wandb.alert(title="Loss spike", text="loss=nan", level=AlertLevel.WARN, wait_duration=60) is False
        # Different title or wait_duration=0 is sent immediately
        assert wandb.alert(title="OOM", text="gpu 0", level="ERROR", wait_duration=0) is True

        saved = wandb.save("*.pt", base_path=work)
        assert len(saved) == 2
        assert all(Path(p).is_file() for p in saved)

        events_file = run.spool_dir / "events.jsonl"
        lines = events_file.read_text(encoding="utf-8").strip().splitlines()
        assert len(lines) == 2
