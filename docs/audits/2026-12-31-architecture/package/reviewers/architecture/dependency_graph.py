"""Run from the repo root. Measure the resolver graph, never building a target."""
from pathlib import Path
from shutil import copyfile
from subprocess import check_output
from tempfile import TemporaryDirectory
import re

linux = "x86_64-unknown-linux-gnu"
targets = [linux, "x86_64-pc-windows-msvc", "aarch64-apple-darwin", "wasm32-unknown-unknown"]


def graph(root, package, target=linux, edges="normal", defaults=True):
    cmd = ["cargo", "tree", "--locked", "--offline", "-p", package, "--target", target,
           "--edges", edges, "--prefix", "none", "--format", "{p}"]
    if not defaults:
        cmd.append("--no-default-features")
    lines = check_output(cmd, cwd=root, text=True).splitlines()
    assert all(re.match(r"^[A-Za-z0-9_-]+ v[0-9]", line) for line in lines)
    return {tuple(line.split()[:2]) for line in lines}


def names(graph):
    return {k for k, _ in graph}


def workspace(graph):
    return " ".join(sorted(k for k in names(graph) if k.startswith("trk-")))


print("Unique name/version pairs by dependency kind for Linux x86_64, default features")
for package in ["trk-ui", "trk-viz-data", "trk-viz-scene", "trk-server", "trk-mcp", "trk-cli", "trk-shaders"]:
    normal = graph(".", package)
    testing = graph(".", package, edges="normal,dev")
    print(package, "normal", len(normal), workspace(normal))
    print("  with dev", len(testing), "additional workspace packages", workspace(testing-normal) or "(none)")
    print("  notable normal", *sorted(names(normal) & {"eframe","wgpu","ehttp","naga","datafusion","parquet","sqlx-postgres","object_store","zstd-sys"}))

print("UI resolution after suppressing only viz-data's three native directory dependencies")
with TemporaryDirectory(dir=Path(__file__).parent) as scratch:
    root = Path(scratch)
    for file in ("Cargo.toml", "Cargo.lock"):
        copyfile(file, root / file)
    for path in [Path("compat"), *Path("crates").iterdir()]:
        (root / path / "src").mkdir(parents=True)
        copyfile(path / "Cargo.toml", root / path / "Cargo.toml")
        for file in ["src/main.rs","src/lib.rs","tests/compat.rs"]:
            if (path / file).is_file():
                (root / path / file).parent.mkdir(exist_ok=True)
                (root / path / file).touch()
    # Assert the temporary manifest-only workspace resolves identically before the experiment.
    baseline = {target: graph(".", "trk-ui", target) for target in targets}
    for target in targets:
        assert baseline[target] == graph(root, "trk-ui", target)
        assert baseline[target] == graph(".", "trk-ui", target, defaults=False)
    file = root / "crates/trk-viz-data/Cargo.toml"
    text = file.read_text()
    predicate = 'cfg(not(target_arch = "wasm32"))'
    assert text.count(predicate) == 1
    file.write_text(text.replace(predicate, 'cfg(any())'))
    for target in targets:
        actual = baseline[target]
        reduced = graph(root, "trk-ui", target)
        dropped = actual - reduced
        print(target, len(actual), "to", len(reduced), "removed", len(dropped), "added", len(reduced-actual))
        print("  removed workspace packages", workspace(dropped) or "(none)")
        print("  dropped groups", *sorted(names(dropped) & {"datafusion","object_store","parquet","sqlx-postgres","tokio","zstd-sys"}))
        assert {"ehttp","eframe","wgpu","trk-core","trk-viz-data","trk-viz-scene","trk-shaders"} <= names(reduced)
        assert not ({"trk-store","trk-sql","datafusion","sqlx-postgres","parquet"} & names(reduced))
        if "wasm" in target:
            assert actual == reduced
        else:
            assert {"trk-store","trk-sql","datafusion","sqlx-postgres","parquet"} <= names(actual)

    for package in ["trk-cli", "trk-server", "trk-mcp"]:
        normal = graph(".", package)
        after = graph(root, package)
        print("Linux", package, len(normal), "to", len(after))
        assert normal == after
    scene = graph(root, "trk-viz-scene")
    scene_tests = graph(root, "trk-viz-scene", edges="normal,dev")
    print("Linux scene after cut", len(scene), workspace(scene))
    print("Linux scene dev after cut", len(scene_tests), workspace(scene_tests))
    assert "trk-store" not in names(scene)
    assert {"trk-store","trk-sql","trk-server"} <= names(scene_tests)
    print("Linux UI including build dependencies", len(graph(".", "trk-ui", edges="normal,build")),
          "to", len(graph(root, "trk-ui", edges="normal,build")))
