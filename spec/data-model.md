# Data model

Traditional ML trackers assume `project → run → flat scalar(step)`. Frontier pretraining ([Marin's 535B run](motivation.md#what-marins-runs-show)) and post-training RL (`prime-rl`, GRPO, multi-turn agent rollouts) break that model on forks, multi-checkpoint resumes, dual clocks, high-dimensional histograms, and trajectory tables. This page defines the formal data model every `trk` store, query engine, and client must honor.

## Six data shapes

One catalog coordinates six distinct data shapes rather than forcing everything into one table or JSON blob:

| Shape | What it holds | Primary key / clustering | Scale anchor |
| --- | --- | --- | --- |
| **1. Run metadata & summaries** | Projects, runs, configs, DAG lineage, checkpoints, tags, saved views, typed summary values | `(project_id, run_id)` + project-scoped summary columns | 127,114 runs × up to 4,000 summary keys |
| **2. Scalar series** | Training losses, norms, learning rates, eval scores, hardware sensors | `(run, attempt, metric_group, writer, step)` or `time_ms` | 704 GPUs × 4,000 metrics × 393,216 steps |
| **3. Dense vector / histogram series** | Weight/grad histograms and MoE expert routing counts (`FixedCounts`) | `(run, attempt, metric_id, schema_id, placement_id, step)` | 48 layers × 384 experts × 393k steps (7.25B counts) |
| **4. Lifecycle events** | Restarts, checkpoints, config edits, alerts, notes, eval triggers, trace links | `(run_id, time_ms, event_id)` | Hundreds to thousands per run |
| **5. Profiler traces** | GPU/CPU kernel and communication spans (`gpu, track, start_ns, dur_ns, self_ns, path_id`) | `(trace_id, gpu, start_ns)` | 704 GPUs × 19,200 events (13.5M events/step) |
| **6. Columnar tables, RL rollouts & blobs** | typed tables, RL trajectories `(episode, env_id, turn, prompt, completion, reward)`, media, artifacts | Content-addressed blobs + columnar table segments | Multi-GB rollout logs & multimodal datasets |

## Hierarchy, DAG lineage, and checkpoint provenance

```text
Project
 ├── MetricDictionary (project-scoped string name ↔ compact MetricId)
 ├── SummaryColumns   (typed latest/explicit/checkpoint summary values per run)
 └── Run (DAG node)
      ├── history_parent: Option<{ parent_run_id, cutoff_step, pinned_snapshot }>
      ├── checkpoint_inputs: Vec<{ uri, role, weight, source_step }>
      ├── writers: Vec<Writer>
      ├── events: Vec<Event>
      └── attempts: Vec<Attempt>  (each restart/retry creates a new attempt)
```

- **Separate history lineage from checkpoint provenance.** Marin's 535B launcher forks history at step `390,250`, resumes training at global step `390,251`, averages **11 checkpoints** for model weights, and restores optimizer state from the final checkpoint. History lineage (`history_parent`) controls curve stitching; `checkpoint_inputs` records every artifact that initialized weights (`weights`), optimizer (`optimizer`), data loader (`dataloader`), or RL environment (`env_state`), along with optional blend `weight` and `source_step`.
- **Inclusive `fork_step` & cross-run `Piece` addressing:** `fork_step` (`cutoff_step`) is strictly **inclusive**, so the parent's half-open step piece ends at `parent_end = fork_step + 1` (e.g., `fork_step = 390,250` → parent `0..390251`, child `390251..∞`). Along a chain of forks, every ancestor ends at the lowest such boundary on the way to the queried run. Every `Piece` addresses a globally unique `(run_id, attempt_id)` alongside both `step_range: Option<Range<i64>>` and `time_range_ms: Option<Range<i64>>` (for wall-time-only series under `Lineage`, derived from `[attempt.started_at, next_rewinding_attempt_cutoff_time_ms)`).
- **Pin parent revisions and prevent dangling deletes.** When a child run forks from `parent_run_id` at `fork_step`, the catalog pins `pinned_snapshot` on the parent and reference-counts parent segments (`trk_lineage_refs`) so deleting or compacting the parent cannot corrupt the child's history.

## Attempts and view modes

Restarts often rewind several hundred steps to an earlier checkpoint. One default stitching rule gives the wrong answer for either health alerts or loss curves, so every query selects an explicit `ViewMode`:

| `ViewMode` | Semantics | Primary use |
| --- | --- | --- |
| **`Lineage`** *(default for charts & comparison)* | Resolves `history_parent` recursively and stitches ordered, non-overlapping half-open `Piece { attempt, start, end }` ranges. A rewind masks the entire abandoned suffix of older attempts, including metrics the new attempt has not emitted yet. It starts at the attempt's `resume_step` from the moment the attempt exists, or else at its first logged step from the revision that made that step visible; older snapshots keep the full suffix. | Loss curves, eval progression across forks, comparing two branches from their split point |
| **`Execution(attempt_id)`** | Restricts strictly to one attempt (and wall-time range). No inherited parent history, no older attempts. | Live health alerts (skipped steps, throughput drops, stall detection) where a retry must start fresh |
| **`AllAttempts`** | Returns every attempt's raw ranges separately without masking abandoned suffixes. | Post-mortem debugging of crashes, NaN divergences before a rewind, and checkpoint regressions |

## Dual-clock axis and writer identity

Never conflate logical training step with wall-clock time:

- **Declared series clock & dual clock on every sample:** Every registered metric declares its primary dedup clock (`clock: Step | WallTime`), preventing timestamp-only series from having an undefined dedup key:
  - `step: Option<i64>` — logical training step in `[0, 2^60)` (required when `clock = Step`; `None` for pure wall-time hardware sensors or timestamp-only `prime-rl` rows).
  - `time_ms: Option<i64>` — signed UTC epoch milliseconds when recorded (required when `clock = WallTime`).
  - `source_step: Option<i64>` — optional external step counter (e.g., a logging step when it diverges from global optimizer step, or TorchTitan's `trainer/step`).
- **Step finalization:** Multiple `log()` calls may target the same `(attempt, writer, step)` (e.g., training loop + eval hook). Higher `seq` wins per metric; an explicit `step_finalized` watermark distinguishes an open partial step from a finalized step so live monitors never mistake an unfinalized step for stalled training.
- **Writer identity & cross-fork logical slot:** Every sample belongs to a `Writer` registered in the run catalog:
  `Writer { id: WriterId, logical_slot: u64, label: String, cluster: Option<String>, node: Option<String>, rank: Option<i32>, local_rank: Option<i32>, gpu: Option<i32>, role: WriterRole }` where `WriterRole` is `Trainer | Orchestrator | Sampler | Evaluator | Hardware | Custom(String)`. `logical_slot = hash(role, rank_or_label)` is deterministic across attempts and forks so boundary buckets merge per-rank `last` values across a fork/restart handoff (`n = 64` ranks, never `128`).

## Dense vectors, histograms, and MoE expert routing

Scalar tables cannot efficiently store Marin's 48 layers × 384 experts (`18,432` counts/step = 7.25B counts/run):

- **`FixedCounts` series:** Stores a fixed-length vector of `u32` or `u64` counts per `(attempt, writer, metric_id, step)` tagged with:
  - `schema_id` (bin edges or logical expert count)
  - `placement_id` (for MoE routing, the physical-to-logical expert permutation active at that step)
- **Exact range aggregation:** Precompute aligned 256-step `u64` sum blocks per `(metric_id, placement_id)`. Range queries split cleanly at attempt and placement boundaries, sum complete 256-step blocks, read exact values at the two partial edges, remap each placement slice into source logical order, and return totals alongside `observed_steps` and `missing_layers`.

## Summary values vs. latest samples

A run carries three distinct summary concepts that must never be silently conflated:

1. **`latest_sample`**: The winning sample at the highest step of the current lineage (lowest `writer_id` breaks ties). A backfill of earlier steps does not change it. A rewind does: the value goes back to the newest sample that is still visible, and is empty if none is.
2. **`explicit_summary`**: Values supplied by the user or explicitly aggregated by the client.
3. **`checkpoint_score`**: Evaluation metrics explicitly bound to a saved checkpoint artifact.

The project runs table exposes typed summary columns (indexed in SQL and mirrored in an in-memory columnar summary cache) with explicit provenance so users know which rule produced each column.

## Numeric semantics, NaN safety, and lossless precision

Engines disagree on IEEE-754 edge cases. Every storage format, cache, and SQL query in `trk` enforces:

| Rule | Exact specification |
| --- | --- |
| **NaN representation (Raw vs. Aggregated)** | **Raw/Parquet/SQL rows (`scan`, `find`):** store `value: f64? = NULL` paired with `is_nan: bool = true`; all SQL predicates/aggregates guard with `WHERE NOT is_nan`. **Aggregated tile responses (`bands`, `chart`, `summary`):** use **non-nullable `f32`/`f64`** with IEEE `NaN` for all-NaN buckets so GPU buffers never read unmasked Arrow `0.0` null placeholder bytes. |
| **Missing vs. NaN** | A missing sample has no row; a logged NaN has a row with `is_nan = true, value = NULL`. NaNs are counted in `count` and `nan_count`, never dropped, and excluded from `min`/`max`. If a writer's final step in a bucket is `NaN`, its `last` is `NaN` and that writer is excluded from the cross-writer `lower_median_of_last`. |
| **Infinity and signed zero** | `+Inf` and `-Inf` are valid finite-order extrema values (`is_nan = false`). `-0.0` and `+0.0` compare equal. |
| **Lossless 32-bit storage** | A backend may store a scalar or tile column as `f32` **if and only if** every non-NaN value in that column chunk round-trips bit-identically through `f32` (`(v as f32) as f64 == v`). Otherwise store `f64`. |
| **Bucket alignment & median** | Bucket width `w` is the smallest power of two covering the requested span within `max_buckets`; buckets start at multiples of `w`. Cross-writer `median` takes the **lower middle** (`idx = (n - 1) / 2`) of non-NaN per-writer `last` values in that bucket (`NaN` if none). Never compute a median of medians. |
| **Click-through extrema** | Precomputed extrema cells optionally retain `(min_step, min_writer)` / `(max_step, max_writer)` metadata or resolve directly to exact steps via byte-range lookup. |

## MVCC snapshots, idempotency, and visibility watermarks

- **Idempotency key & bounded receipt retention:** `(project, run, attempt, writer, seq)` with a BLAKE3 payload digest. Retrying identical bytes returns the original `Receipt { snapshot, duplicate: true }` even across restarts or sealing; mismatched bytes at the same key fail with `409 Conflict`. To prevent multi-hundred-million-row receipt index bloat on 704-GPU runs, each `(attempt, writer)` tracks a monotonic `min_retained_seq` watermark retaining at least the last `4,096` receipts (or 24h TTL); retries below `min_retained_seq` return `409 Conflict` (`ReceiptExpired`).
- **Snapshot isolation & retention:** Each committed batch advances the run's monotonic `revision: i64`. Readers omit `snapshot` to pin the current head once per dashboard load, then pass that `snapshot` across all panels and SQL queries for a consistent view of metric data. Run attributes and rollout files are not versioned and always read as current. Snapshots older than the compaction retention window (and not pinned by `trk_lineage_refs`) return `410 SnapshotExpired`. Describing a run at a snapshot follows it too: metrics, writers, sample and NaN counts and the first and last step leave out everything newer, and a step that was logged twice counts once.
- **Deduplicate before filtering:** At the same `(attempt, writer, metric, step)` visible at `revision <= snapshot`, the highest `seq` wins regardless of arrival time. **No value predicate (`WHERE value > X`), aggregation, or `LIMIT` may execute before sequence deduplication.** If `seq=2` replaces `99.0` with `1.0`, `WHERE value > 50` must return zero rows.
- **Four visibility watermarks:** Run status exposes separate monotonic watermarks so UIs and automated monitors can distinguish network lag, client buffering, and stalled training:
  1. `received_step` — accepted by server memory
  2. `durable_step` — committed to durable WAL (local NVMe or cloud group-commit)
  3. `visible_step` — published in live ring buffer / manifest and queryable by readers
  4. `remote_step` — sealed into immutable object storage (S3/GCS)

## RL rollouts and multimodal tables (extensible v1/v2)

For tabular data and RL rollout logs (`prime-rl`, GRPO, agent trajectories), the data model defines typed columnar `Table` objects linked to `(run_id, attempt_id, step)` with optional structured axes (`episode_id: i64`, `env_id: i32`, `turn: i32`, `reward: f64`, `prompt/completion/tool_calls` text/struct columns, and content-addressed media blob references). Keeping rollouts as a first-class columnar `TableStore` prevents them from bloating scalar metrics while allowing instant random trajectory inspection and SQL filtering.

## Catalog entity schemas (`RunStore`)

To keep every backend (flat-file manifest, local Postgres, scaled Postgres, opt-in SQLite) aligned, `RunStore` owns these normalized domain entities:

| Entity | Key Fields & Relationships |
| --- | --- |
| **`Organization` / `Project`** | `project_id, org_id, slug, visibility (private \| team \| public_readonly), storage_route, created_at` |
| **`User` / `ApiKey`** | `user_id, email, role`; `key_id, key_hash, user_id, scopes (project:read \| write \| admin \| share:readonly), expires_at, revoked_at` |
| **`Run`** | `run_id, project_id, name, display_name, group_name, tags[], notes, state, version (optimistic CAS), config_json, git_sha, git_dirty_blob, command, host_meta, history_parent_id, fork_step, fork_pinned_snapshot, created_at, updated_at, finished_at, deleted_at` |
| **`Attempt`** | `attempt_id, run_id, number, resume_step, started_at, ended_at, exit_reason, checkpoint_inputs_json` |
| **`Writer`** | `writer_id, run_id, label, cluster, node, rank, local_rank, gpu, role (trainer \| orchestrator \| sampler \| evaluator \| hardware \| custom), last_heartbeat_at, state` |
| **`Artifact` / `ArtifactVersion` / `Alias`** | `artifact_id, project_id, name, kind (model \| checkpoint \| dataset \| table \| trace)`; `version_num, digest_blake3, manifest_blob, producer_run_id, producer_step, metadata_json, created_at`; `alias (latest \| best \| v1) -> version_num`; `artifact_edges(run_id, version_id, direction: used \| logged)` |
| **`Media` / `ConsoleLog`** | `media_id, run_id, attempt_id, step, key, mime_type, blob_blake3, width, height, caption`; console logs stored as append-only compressed line chunks in `BlobStore` indexed by `(run_id, attempt_id, writer_id, chunk_seq)` |
| **`SavedView` / `AlertRule`** | `view_id, project_id, name, spec_json (checked-in overview/panel defs)`; `alert_id, project_id, name, condition (stall \| spike \| nan \| grad_norm \| eval_drop), view_mode (execution \| lineage), webhook_url, last_fired_at` |

## Run state machine & shared-mode lifecycle

```text
created ──► running ──► finished   (clean exit from all required writers)
               │    ├──► failed     (non-zero exit / unhandled exception)
               │    ├──► crashed    (heartbeat timeout > 3× interval, no finish record)
               │    ├──► preempted  (SIGTERM / SLURM preemption signal captured)
               │    └──► killed     (manual user/orchestrator cancel)
               └───────► running    (new Attempt appended on resume/restart)
```

- **Shared mode (`prime-rl` trainer + orchestrator):** Multiple writers attach to the same `(run_id, attempt_id)` with distinct `WriterRole`s. A run transitions to `finished` only when all `primary` writers finish (or when an explicit `finalize_run` call arrives), preventing an early-exiting evaluator or sampler from prematurely closing an active trainer run.

## Deterministic metric grouping & `define_metric` rules

1. **Auto layer-group folding:** Metric keys are folded deterministically by matching **delimited** numeric path segments (`.12.`, `/12/`, `layer_12`, `block_12`, `expert_12` — never digits embedded inside identifiers like `l2_norm` or `fp16`). Groups with `>= 4` members varying on **exactly one** integer axis fold into a 1D **layer-axis heatmap** (turning Marin's 3,806 keys into 257 groups). Multi-index keys (e.g., `mixture/weight/cNqM`) fold into a grouped multi-line/2D matrix view without mangling them onto a 1D axis.
2. **Type immutability:** Each `(project_id, metric_name)` binds to its first observed value kind (`Scalar`, `FixedCounts`, `Media`, `Table`). Logging an incompatible type to an existing key rejects with `400 Invalid`.
3. **`define_metric` semantics:** Supports custom x-axis mapping (`step_metric`, e.g., TorchTitan's `trainer/step` or token count), custom summary rule (`last | min | max | mean | best`), and goal direction (`minimize | maximize`) stored in the run's metric metadata.
