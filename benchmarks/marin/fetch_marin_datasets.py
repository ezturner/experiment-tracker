#!/usr/bin/env python3
"""Resumable downloader for public Marin training run datasets.

Downloads public data from W&B anonymous GraphQL (entity `marin-community`) and
`mtracker.oa.dev/hero-run-535b` into an external cache directory (default
`~/.cache/trk-datasets/marin`) with HTTP 206 Range resume, fresh signed URL
resolution, and a SHA-256 manifest (`manifest.json`). Never writes inside git.

Tiers:
  s (~130 MB)  : mtracker loss/events, metadata JSON for all 14 hero runs, and
                 Parquet history+events for `hero-ragged_a2a-ep-step81k` and
                 `hero-mix-996f4891-step108k`.
  m (~2.5 GB)  : Tier S + `hero-ctx65k-step372k` and both `step390k` fork runs
                 + paginated catalog metadata for `marin` and `marin_moe`.
  l (~37.1 GB) : All 14 hero runs (history + events Parquet), full catalog
                 pagination, and representative `jax_profile` / `nccl_ras`
                 artifacts.
"""

from __future__ import annotations

import argparse
import base64
import concurrent.futures
import gzip
import hashlib
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

WANDB_GQL = "https://api.wandb.ai/graphql"
WANDB_ENTITY = "marin-community"
MTRACKER_BASE = "https://mtracker.oa.dev/api/pages/hero-run-535b"
USER_AGENT = "trk-marin-fetcher/1.0"

HERO_RUNS = [
    "hero-12d8b6f0-dee637",
    "hero-wd-gate-router-p02-step58k",
    "hero-ragged_a2a-ep-step81k",
    "hero-ragged_a2a-nccl2307-ep-step81k",
    "hero-nopdl-step108k",
    "hero-mix-996f4891-step108k",
    "hero-main-step121638",
    "hero-fa4sm100-nomask-step146k",
    "hero-mfu30-step231k",
    "hero-ctx16k-step257k",
    "hero-gradclip-step356k",
    "hero-ctx65k-step372k",
    "hero-lce-global184-step390k",
    "hero-lce-log65536sq-step390k",
]

TIER_S_RUNS = [
    "hero-ragged_a2a-ep-step81k",
    "hero-mix-996f4891-step108k",
]

TIER_M_RUNS = TIER_S_RUNS + [
    "hero-ctx65k-step372k",
    "hero-lce-global184-step390k",
    "hero-lce-log65536sq-step390k",
]

TIER_L_RUNS = list(HERO_RUNS)

RUN_META_QUERY = """
query($entity: String!, $project: String!, $name: String!) {
  project(name: $project, entityName: $entity) {
    run(name: $name) {
      id
      name
      displayName
      state
      createdAt
      heartbeatAt
      tags
      notes
      group
      commit
      host
      runInfo {
        program
        args
        git { commit remote }
      }
      config
      summaryMetrics
      historyLineCount
      historyKeys
    }
  }
}
"""

RUN_ARTIFACTS_QUERY = """
query($entity: String!, $project: String!, $name: String!) {
  project(name: $project, entityName: $entity) {
    run(name: $name) {
      outputArtifacts(last: 50) {
        edges {
          node {
            id
            artifactType { name }
            artifactSequence { name }
            versionIndex
            size
            digest
            files(first: 50) {
              edges {
                node {
                  name
                  sizeBytes
                  md5
                  directUrl
                }
              }
            }
          }
        }
      }
    }
  }
}
"""

CATALOG_RUNS_QUERY = """
query($entity: String!, $project: String!, $first: Int!, $after: String, $order: String) {
  project(name: $project, entityName: $entity) {
    runCount
    runs(first: $first, after: $after, order: $order) {
      pageInfo { hasNextPage endCursor }
      edges {
        node {
          name
          displayName
          state
          createdAt
          heartbeatAt
          group
          tags
          notes
          commit
          host
          historyLineCount
          runInfo { program args }
          summaryMetrics
          config
        }
      }
    }
  }
}
"""

ARTIFACT_TYPE_SCAN_QUERY = """
query($entity: String!, $project: String!, $typeName: String!, $first: Int!) {
  project(name: $project, entityName: $entity) {
    artifactType(name: $typeName) {
      name
      artifactSequences(first: $first) {
        edges {
          node {
            name
            latestArtifact {
              versionIndex
              size
              digest
              files(first: 20) {
                edges {
                  node {
                    name
                    sizeBytes
                    md5
                    directUrl
                  }
                }
              }
            }
          }
        }
      }
    }
  }
}
"""

_MANIFEST_LOCK = threading.Lock()
_PRINT_LOCK = threading.Lock()


def log(msg: str) -> None:
    with _PRINT_LOCK:
        print(msg, flush=True)


def gql(query: str, variables: dict[str, Any], retries: int = 5) -> dict[str, Any]:
    payload = json.dumps({"query": query, "variables": variables}).encode("utf-8")
    last_err: Exception | None = None
    for attempt in range(retries):
        req = urllib.request.Request(
            WANDB_GQL,
            data=payload,
            headers={
                "Content-Type": "application/json",
                "Accept-Encoding": "gzip",
                "User-Agent": USER_AGENT,
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding", "").lower() == "gzip":
                    raw = gzip.decompress(raw)
                data = json.loads(raw)
            if data.get("errors"):
                raise RuntimeError(f"GraphQL errors: {data['errors']}")
            return data
        except Exception as exc:
            last_err = exc
            sleep_s = min(30.0, 1.5 * (2**attempt))
            time.sleep(sleep_s)
    raise RuntimeError(f"GraphQL query failed after {retries} attempts: {last_err}")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(4 << 20)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


class Manifest:
    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = cache_dir
        self.path = cache_dir / "manifest.json"
        self.data: dict[str, Any] = {"version": 1, "files": {}}
        if self.path.exists():
            try:
                loaded = json.loads(self.path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict) and isinstance(loaded.get("files"), dict):
                    self.data = loaded
            except Exception:
                pass

    def record(self, rel_path: str, size: int, sha256: str, source: str, extra: dict[str, Any] | None = None) -> None:
        with _MANIFEST_LOCK:
            entry: dict[str, Any] = {
                "size": size,
                "sha256": sha256,
                "source": source,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
            if extra:
                entry.update(extra)
            self.data["files"][rel_path] = entry
            self.save_locked()

    def has_valid(self, rel_path: str, expected_size: int | None = None) -> bool:
        path = self.cache_dir / rel_path
        if not path.exists():
            return False
        actual_size = path.stat().st_size
        if expected_size is not None and actual_size != expected_size:
            return False
        with _MANIFEST_LOCK:
            entry = self.data["files"].get(rel_path)
            if entry and entry.get("size") == actual_size and entry.get("sha256"):
                return True
        return False

    def save_locked(self) -> None:
        self.data["updated_at"] = datetime.now(timezone.utc).isoformat()
        tmp = self.path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(self.data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(tmp, self.path)


def _safe_dest(dest: Path, cache_dir: Path) -> tuple[Path, str]:
    """Resolve `dest` and enforce that it stays strictly inside `cache_dir`."""
    root = cache_dir.resolve()
    resolved = dest.resolve()
    if resolved == root or not resolved.is_relative_to(root):
        raise ValueError(f"path traversal refused: {dest} resolves outside cache_dir {root}")
    return resolved, resolved.relative_to(root).as_posix()


def _validate_project_name(project: str) -> str:
    if (
        not project
        or project in (".", "..")
        or not all(c.isalnum() or c in "._-" for c in project)
    ):
        raise ValueError(f"invalid W&B project name: {project!r}")
    return project


def fetch_simple_json(url: str, dest: Path, manifest: Manifest, cache_dir: Path, force: bool = False) -> None:
    dest, rel = _safe_dest(dest, cache_dir)
    if not force and manifest.has_valid(rel):
        log(f"[skip] {rel} ({dest.stat().st_size:,} B)")
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    for attempt in range(5):
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                raw = resp.read()
            tmp = dest.with_suffix(dest.suffix + ".part")
            tmp.write_bytes(raw)
            os.replace(tmp, dest)
            digest = hashlib.sha256(raw).hexdigest()
            manifest.record(rel, len(raw), digest, url)
            log(f"[ok]   {rel} ({len(raw):,} B)")
            return
        except Exception as exc:
            if attempt == 4:
                raise RuntimeError(f"failed to fetch {url}: {exc}") from exc
            time.sleep(2**attempt)


def fetch_hero_meta(run_name: str, cache_dir: Path, manifest: Manifest, force: bool = False) -> None:
    dest, rel = _safe_dest(cache_dir / "hero_runs" / run_name / "meta.json", cache_dir)
    if not force and manifest.has_valid(rel):
        log(f"[skip] {rel} ({dest.stat().st_size:,} B)")
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    res = gql(RUN_META_QUERY, {"entity": WANDB_ENTITY, "project": "marin_moe", "name": run_name})
    run = res["data"]["project"]["run"]
    if not run:
        raise RuntimeError(f"Hero run not found: {run_name}")
    # Parse embedded JSON strings if W&B returned them stringified so downstream consumers have clean JSON.
    for field in ("config", "summaryMetrics", "historyKeys"):
        val = run.get(field)
        if isinstance(val, str):
            try:
                run[field] = json.loads(val)
            except Exception:
                pass
    raw = (json.dumps(run, indent=2, sort_keys=True) + "\n").encode("utf-8")
    tmp = dest.with_suffix(".json.part")
    tmp.write_bytes(raw)
    os.replace(tmp, dest)
    manifest.record(rel, len(raw), hashlib.sha256(raw).hexdigest(), f"wandb://{WANDB_ENTITY}/marin_moe/{run_name}")
    log(f"[ok]   {rel} ({len(raw):,} B, lines={run.get('historyLineCount')})")


def resolve_hero_artifact_urls(run_name: str) -> dict[str, dict[str, Any]]:
    """Fetch fresh signed URLs for a hero run's wandb-history and wandb-events Parquet files."""
    res = gql(RUN_ARTIFACTS_QUERY, {"entity": WANDB_ENTITY, "project": "marin_moe", "name": run_name})
    run = res["data"]["project"]["run"]
    if not run:
        raise RuntimeError(f"Hero run not found: {run_name}")
    found: dict[str, dict[str, Any]] = {}
    for edge in run["outputArtifacts"]["edges"]:
        node = edge["node"]
        atype = node["artifactType"]["name"]
        if atype not in ("wandb-history", "wandb-events"):
            continue
        parquet_files = [
            f["node"] for f in node["files"]["edges"] if f["node"]["name"].endswith(".parquet")
        ]
        if not parquet_files:
            continue
        # Pick the primary parquet file (all 14 hero runs have a single 0000.parquet / events_0000.parquet).
        # If multiple existed, sort by name and keep all of them.
        parquet_files.sort(key=lambda f: f["name"])
        key = "history" if atype == "wandb-history" else "events"
        # Prefer highest versionIndex if multiple artifacts of the same type appear.
        prev = found.get(key)
        if prev is None or node["versionIndex"] >= prev["versionIndex"]:
            found[key] = {
                "versionIndex": node["versionIndex"],
                "digest": node["digest"],
                "files": parquet_files,
            }
    return found


def download_resumable(
    url_resolver,
    dest: Path,
    expected_size: int | None,
    manifest: Manifest,
    cache_dir: Path,
    source_label: str,
    extra: dict[str, Any] | None = None,
    max_attempts: int = 8,
) -> None:
    dest, rel = _safe_dest(dest, cache_dir)
    if manifest.has_valid(rel, expected_size=expected_size):
        log(f"[skip] {rel} ({dest.stat().st_size:,} B)")
        return
    if dest.exists() and (expected_size is None or dest.stat().st_size == expected_size):
        log(f"[hash] {rel} ({dest.stat().st_size:,} B) ...")
        digest = sha256_file(dest)
        manifest.record(rel, dest.stat().st_size, digest, source_label, extra=extra)
        return

    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_suffix(dest.suffix + ".part")
    t_start = time.monotonic()

    for attempt in range(max_attempts):
        url, resolved_size = url_resolver()
        target_size = expected_size if expected_size is not None else resolved_size
        existing = part.stat().st_size if part.exists() else 0
        if target_size is not None and existing > target_size:
            part.unlink()
            existing = 0
        if target_size is not None and existing == target_size and existing > 0:
            os.replace(part, dest)
            digest = sha256_file(dest)
            manifest.record(rel, target_size, digest, source_label, extra=extra)
            log(f"[ok]   {rel} ({target_size:,} B, resumed complete)")
            return

        headers = {"User-Agent": USER_AGENT}
        if existing > 0:
            headers["Range"] = f"bytes={existing}-"

        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                status = getattr(resp, "status", 200)
                if existing > 0 and status == 200:
                    # Server ignored Range header; restart from 0.
                    existing = 0
                    mode = "wb"
                elif existing > 0 and status == 206:
                    mode = "ab"
                else:
                    mode = "wb"

                if target_size is None:
                    cl = resp.headers.get("Content-Length")
                    if cl is not None:
                        target_size = existing + int(cl)

                last_report = time.monotonic()
                written = existing
                with part.open(mode) as out:
                    while True:
                        chunk = resp.read(2 << 20)
                        if not chunk:
                            break
                        out.write(chunk)
                        written += len(chunk)
                        now = time.monotonic()
                        if target_size and target_size >= (50 << 20) and now - last_report >= 15.0:
                            elapsed = max(0.001, now - t_start)
                            pct = 100.0 * written / target_size
                            mb_s = (written - existing) / (1 << 20) / elapsed
                            log(
                                f"[prog] {rel}: {written / (1 << 20):.1f}/{target_size / (1 << 20):.1f} MiB "
                                f"({pct:.1f}%, {mb_s:.1f} MiB/s)"
                            )
                            last_report = now

                if target_size is not None and written != target_size:
                    raise IOError(f"short read: got {written} bytes, expected {target_size}")

                os.replace(part, dest)
                elapsed = max(0.001, time.monotonic() - t_start)
                digest = sha256_file(dest)
                manifest.record(rel, written, digest, source_label, extra=extra)
                mb_s = written / (1 << 20) / elapsed
                log(f"[ok]   {rel} ({written:,} B, {mb_s:.1f} MiB/s, sha256={digest[:12]}...)")
                return
        except urllib.error.HTTPError as exc:
            if exc.code == 416 and target_size is not None and part.exists() and part.stat().st_size == target_size:
                os.replace(part, dest)
                digest = sha256_file(dest)
                manifest.record(rel, target_size, digest, source_label, extra=extra)
                log(f"[ok]   {rel} ({target_size:,} B)")
                return
            log(f"[warn] {rel} HTTP {exc.code} on attempt {attempt + 1}/{max_attempts}; refreshing URL...")
            time.sleep(min(30.0, 2.0 * (attempt + 1)))
        except Exception as exc:
            log(f"[warn] {rel} error on attempt {attempt + 1}/{max_attempts}: {exc}")
            time.sleep(min(30.0, 2.0 * (attempt + 1)))

    raise RuntimeError(f"failed to download {rel} after {max_attempts} attempts")


def fetch_hero_parquets(run_name: str, cache_dir: Path, manifest: Manifest) -> None:
    artifacts = resolve_hero_artifact_urls(run_name)
    for kind in ("events", "history"):
        art = artifacts.get(kind)
        if not art:
            log(f"[warn] {run_name}: no {kind} artifact found")
            continue
        files = art["files"]
        for idx, fnode in enumerate(files):
            fname = f"{kind}.parquet" if len(files) == 1 else f"{kind}_{idx:04d}.parquet"
            dest = cache_dir / "hero_runs" / run_name / fname
            expected_size = int(fnode["sizeBytes"])
            orig_name = fnode["name"]
            md5 = fnode.get("md5")

            # Use cached initial URL on attempt 0, then re-query GraphQL on retries.
            first_url = [fnode["directUrl"]]

            def resolver(
                _first=first_url,
                _run=run_name,
                _kind=kind,
                _orig=orig_name,
                _size=expected_size,
            ) -> tuple[str, int]:
                if _first:
                    u = _first.pop()
                    return u, _size
                refreshed = resolve_hero_artifact_urls(_run)
                for fn in refreshed[_kind]["files"]:
                    if fn["name"] == _orig:
                        return fn["directUrl"], int(fn["sizeBytes"])
                raise RuntimeError(f"could not refresh URL for {_run}/{_kind}/{_orig}")

            download_resumable(
                resolver,
                dest,
                expected_size,
                manifest,
                cache_dir,
                source_label=f"wandb://{WANDB_ENTITY}/marin_moe/{run_name}/{kind}/{orig_name}",
                extra={"wandb_md5": md5, "artifact_version": art["versionIndex"], "orig_name": orig_name},
            )


def _relay_cursor(offset: int) -> str | None:
    if offset <= 0:
        return None
    return base64.b64encode(f"arrayconnection:{offset - 1}".encode("ascii")).decode("ascii")


def fetch_catalog(
    project: str,
    limit: int,
    cache_dir: Path,
    manifest: Manifest,
    page_size: int = 200,
    page_workers: int = 6,
) -> None:
    """Paginate W&B project runs into a resumable JSONL file using parallel Relay offset pages.

    `limit=0` paginates all runs in the project.
    """
    project = _validate_project_name(project)
    cat_dir = cache_dir / "catalog"
    cat_dir.mkdir(parents=True, exist_ok=True)
    jsonl_path, rel = _safe_dest(cat_dir / f"{project}_runs.jsonl", cache_dir)
    cursor_path, _ = _safe_dest(cat_dir / f"{project}_runs.cursor.json", cache_dir)

    fetched = 0
    done = False
    total_count: int | None = None

    if cursor_path.exists() and jsonl_path.exists():
        state = json.loads(cursor_path.read_text(encoding="utf-8"))
        fetched = int(state.get("fetched", 0))
        done = bool(state.get("done", False))
        total_count = state.get("total_count")
        if done or (limit > 0 and fetched >= limit):
            if not manifest.has_valid(rel):
                manifest.record(
                    rel,
                    jsonl_path.stat().st_size,
                    sha256_file(jsonl_path),
                    f"wandb://{WANDB_ENTITY}/{project}/runs",
                    extra={"rows": fetched, "complete": done, "total_count": total_count},
                )
            log(f"[skip] {rel} ({fetched:,} runs cached, complete={done})")
            return
        # Ensure jsonl line count matches `fetched` cleanly (in case of mid-write kill).
        with jsonl_path.open("r", encoding="utf-8") as f:
            actual_lines = sum(1 for _ in f)
        if actual_lines != fetched:
            log(f"[resm] {rel} aligning fetched={fetched:,} -> actual_lines={actual_lines:,}")
            fetched = actual_lines
        log(f"[resm] {rel} resuming from {fetched:,} runs (parallel x{page_workers})...")
    else:
        jsonl_path.write_text("", encoding="utf-8")

    if total_count is None:
        probe = gql(
            "query($e: String!, $p: String!) { project(name: $p, entityName: $e) { runCount } }",
            {"e": WANDB_ENTITY, "p": project},
        )
        total_count = int(probe["data"]["project"]["runCount"])

    target = total_count if limit == 0 else min(limit, total_count)

    def fetch_page(offset: int, count: int, order: str) -> tuple[int, list[str], bool]:
        res = gql(
            CATALOG_RUNS_QUERY,
            {
                "entity": WANDB_ENTITY,
                "project": project,
                "first": count,
                "after": _relay_cursor(offset),
                "order": order,
            },
        )
        runs_conn = res["data"]["project"]["runs"]
        lines = []
        for edge in runs_conn["edges"]:
            node = edge["node"]
            # Keep W&B's stringified config/summaryMetrics as-is without re-parsing giant dicts in Python
            # (trk's Rust importer parses both JSON objects and JSON strings directly with bounded memory).
            lines.append(json.dumps(node, separators=(",", ":")) + "\n")
        return offset, lines, bool(runs_conn["pageInfo"].get("hasNextPage"))

    # Meet-in-the-middle pagination avoids W&B's O(N) deep-OFFSET slowdown on 100k+ run projects:
    # fetch the newest half with `order: "-created_at"` and the older half with `order: "+created_at"`.
    fwd_target = target if limit > 0 and target <= 50_000 else (target + 1) // 2
    rev_target = max(0, target - max(fetched, fwd_target))
    rev_fetched = int(state.get("rev_fetched", 0)) if cursor_path.exists() else 0

    t0 = time.monotonic()
    start_total = fetched
    with jsonl_path.open("a", encoding="utf-8") as out, concurrent.futures.ThreadPoolExecutor(
        max_workers=page_workers
    ) as pool:
        # Phase A: newest-first (`-created_at`) up to midpoint
        while fetched < fwd_target:
            wave: list[tuple[int, int]] = []
            off = fetched
            while len(wave) < page_workers and off < fwd_target:
                cnt = min(page_size, fwd_target - off)
                wave.append((off, cnt))
                off += cnt
            futs = [pool.submit(fetch_page, o, c, "-created_at") for o, c in wave]
            pages = sorted((f.result() for f in futs), key=lambda x: x[0])
            saw_eof = False
            for _, lines, has_next in pages:
                for ln in lines:
                    out.write(ln)
                fetched += len(lines)
                if not lines or not has_next:
                    saw_eof = True
                    break
            out.flush()
            cursor_path.write_text(
                json.dumps(
                    {
                        "project": project,
                        "fetched": fetched,
                        "rev_fetched": rev_fetched,
                        "cursor": _relay_cursor(fetched),
                        "done": saw_eof or (fetched >= target and rev_target == 0),
                        "total_count": total_count,
                    },
                    indent=2,
                )
                + "\n",
                encoding="utf-8",
            )
            rate = (fetched - start_total) / max(0.001, time.monotonic() - t0)
            log(f"[cat]  {project} (-created_at): {fetched:,}/{total_count:,} runs ({rate:.0f} runs/s)")
            if saw_eof:
                done = True
                break

        # Phase B: oldest-first (`+created_at`) for the remaining older half
        if not done and fetched < target:
            remaining = target - fetched
            t_rev = time.monotonic()
            rev_start = rev_fetched
            while rev_fetched < remaining:
                wave = []
                off = rev_fetched
                while len(wave) < page_workers and off < remaining:
                    cnt = min(page_size, remaining - off)
                    wave.append((off, cnt))
                    off += cnt
                futs = [pool.submit(fetch_page, o, c, "+created_at") for o, c in wave]
                pages = sorted((f.result() for f in futs), key=lambda x: x[0])
                saw_eof = False
                for _, lines, has_next in pages:
                    for ln in lines:
                        out.write(ln)
                    rev_fetched += len(lines)
                    fetched += len(lines)
                    if not lines or not has_next:
                        saw_eof = True
                        break
                out.flush()
                is_done = saw_eof or fetched >= total_count or rev_fetched >= remaining
                cursor_path.write_text(
                    json.dumps(
                        {
                            "project": project,
                            "fetched": fetched,
                            "rev_fetched": rev_fetched,
                            "cursor": _relay_cursor(rev_fetched),
                            "done": is_done,
                            "total_count": total_count,
                        },
                        indent=2,
                    )
                    + "\n",
                    encoding="utf-8",
                )
                rate = (rev_fetched - rev_start) / max(0.001, time.monotonic() - t_rev)
                log(f"[cat]  {project} (+created_at): {fetched:,}/{total_count:,} runs ({rate:.0f} runs/s)")
                if is_done:
                    done = True
                    break
        if fetched >= total_count:
            done = True

    size = jsonl_path.stat().st_size
    digest = sha256_file(jsonl_path)
    manifest.record(
        rel,
        size,
        digest,
        f"wandb://{WANDB_ENTITY}/{project}/runs",
        extra={"rows": fetched, "complete": done, "total_count": total_count},
    )
    log(f"[ok]   {rel} ({fetched:,} runs, {size / (1 << 20):.1f} MiB, complete={done})")


def fetch_representative_artifacts(cache_dir: Path, manifest: Manifest, max_bytes_per_type: int = 100 << 20) -> None:
    """Scan marin_moe for representative jax_profile and nccl_ras artifacts and cache a small sample."""
    for atype in ("jax_profile", "nccl_ras"):
        res = gql(
            ARTIFACT_TYPE_SCAN_QUERY,
            {"entity": WANDB_ENTITY, "project": "marin_moe", "typeName": atype, "first": 10},
        )
        at = res["data"]["project"].get("artifactType")
        if not at:
            log(f"[warn] artifact type {atype} not found in marin_moe")
            continue
        chosen = None
        for edge in at["artifactSequences"]["edges"]:
            seq = edge["node"]
            art = seq.get("latestArtifact")
            if not art:
                continue
            files = [f["node"] for f in art["files"]["edges"] if f["node"].get("directUrl")]
            total = sum(int(f["sizeBytes"]) for f in files)
            if files and 0 < total <= max_bytes_per_type:
                chosen = (seq["name"], art, files)
                break
        if not chosen:
            log(f"[warn] no downloadable {atype} artifact <= {max_bytes_per_type >> 20} MiB found")
            continue
        seq_name, art, files = chosen
        safe_seq = "".join(c if c.isalnum() or c in "._-" else "_" for c in seq_name)[:96]
        log(f"[art]  {atype}: {seq_name} ({len(files)} files)")
        for fnode in files[:5]:
            fname = fnode["name"].lstrip("/")
            dest, _ = _safe_dest(cache_dir / "artifacts" / atype / safe_seq / fname, cache_dir)
            expected_size = int(fnode["sizeBytes"])
            url = fnode["directUrl"]
            download_resumable(
                lambda _u=url, _s=expected_size: (_u, _s),
                dest,
                expected_size,
                manifest,
                cache_dir,
                source_label=f"wandb://{WANDB_ENTITY}/marin_moe/{atype}/{seq_name}/{fname}",
                extra={"wandb_md5": fnode.get("md5"), "artifact_version": art["versionIndex"]},
                max_attempts=3,
            )


def main() -> int:
    parser = argparse.ArgumentParser(description="Download public Marin datasets into external cache.")
    parser.add_argument("--tier", choices=["s", "m", "l"], default="s", help="Dataset tier to fetch (s, m, or l).")
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=Path.home() / ".cache/trk-datasets/marin",
        help="External cache directory (must be outside git).",
    )
    parser.add_argument(
        "--catalog-limit",
        type=int,
        default=None,
        help="Max runs to paginate per catalog project (0 = all runs; default: 0 for tier l, 10000 for tier m, skip for tier s).",
    )
    parser.add_argument(
        "--catalog-projects",
        default="marin_moe,marin",
        help="Comma-separated W&B projects for catalog pagination.",
    )
    parser.add_argument("--workers", type=int, default=4, help="Concurrent download workers.")
    parser.add_argument("--skip-catalog", action="store_true", help="Skip catalog pagination.")
    parser.add_argument("--skip-artifacts", action="store_true", help="Skip Tier L representative artifact download.")
    args = parser.parse_args()

    cache_dir: Path = args.cache_dir.expanduser().resolve()
    # Guard against accidentally caching inside a git repo.
    repo_root = Path(__file__).resolve().parents[2]
    if cache_dir == repo_root or cache_dir.is_relative_to(repo_root):
        sys.exit(f"ERROR: --cache-dir ({cache_dir}) must be outside the git repository ({repo_root})")

    cache_dir.mkdir(parents=True, exist_ok=True)
    manifest = Manifest(cache_dir)

    log(f"=== Fetching Marin real dataset tier '{args.tier}' into {cache_dir} ===")

    # 1. mtracker loss & events JSON (all tiers)
    fetch_simple_json(f"{MTRACKER_BASE}/loss", cache_dir / "mtracker/loss.json", manifest, cache_dir)
    fetch_simple_json(f"{MTRACKER_BASE}/events", cache_dir / "mtracker/events.json", manifest, cache_dir)

    # 2. Metadata JSON for ALL 14 hero runs (all tiers)
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(args.workers, 6)) as pool:
        futs = [pool.submit(fetch_hero_meta, name, cache_dir, manifest) for name in HERO_RUNS]
        for fut in concurrent.futures.as_completed(futs):
            fut.result()

    # 3 & 4. Run hero Parquet downloads and catalog pagination concurrently
    runs = {"s": TIER_S_RUNS, "m": TIER_M_RUNS, "l": TIER_L_RUNS}[args.tier]
    cat_limit = args.catalog_limit
    if cat_limit is None:
        if args.tier == "m":
            cat_limit = 10_000
        elif args.tier == "l":
            cat_limit = 0
    cat_projects = (
        [p.strip() for p in args.catalog_projects.split(",") if p.strip()]
        if (not args.skip_catalog and cat_limit is not None)
        else []
    )
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers + len(cat_projects)) as pool:
        futs = [pool.submit(fetch_hero_parquets, name, cache_dir, manifest) for name in runs]
        for proj in cat_projects:
            futs.append(pool.submit(fetch_catalog, proj, cat_limit, cache_dir, manifest))
        for fut in concurrent.futures.as_completed(futs):
            fut.result()

    # 5. Representative jax_profile & nccl_ras artifacts (Tier L)
    if args.tier == "l" and not args.skip_artifacts:
        fetch_representative_artifacts(cache_dir, manifest)

    total_bytes = sum(e.get("size", 0) for e in manifest.data["files"].values())
    log(
        f"=== Done! {len(manifest.data['files'])} files cached "
        f"({total_bytes / (1 << 20):.1f} MiB) in {cache_dir} ==="
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
