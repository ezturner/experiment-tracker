//! OSS ClickHouse DDL for scalars, fixed-width MoE counts, rollups, traces, and rollouts.
//!
//! Supports both single-node `MergeTree()` and self-hosted HA `ReplicatedMergeTree(...)` with
//! ClickHouse Keeper, optional OSS S3 cold-tier `storage_policy`, and optional `Distributed`
//! table overlays when a sharded `cluster` is configured.

use super::client::{ClickHouseClient, ClickHouseConfig, ClickHouseEngineKind, quote_str};
use trk_core::Result;

fn on_cluster(cfg: &ClickHouseConfig) -> String {
    match (&cfg.engine, &cfg.cluster) {
        (ClickHouseEngineKind::ReplicatedMergeTree, Some(c)) => format!(" ON CLUSTER {c}"),
        _ => String::new(),
    }
}

fn engine_clause(cfg: &ClickHouseConfig, table: &str) -> String {
    match cfg.engine {
        ClickHouseEngineKind::MergeTree => "MergeTree()".to_owned(),
        ClickHouseEngineKind::ReplicatedMergeTree => {
            let path = cfg.keeper_path.replace("{database}", &cfg.database).replace("{table}", table);
            format!("ReplicatedMergeTree({}, {})", quote_str(&path), quote_str(&cfg.replica_name))
        }
    }
}

fn settings_clause(cfg: &ClickHouseConfig) -> String {
    match &cfg.storage_policy {
        Some(policy) => format!(" SETTINGS storage_policy = {}", quote_str(policy)),
        None => String::new(),
    }
}

/// Coarse run-cohort + hash partition key so old cohorts can be dropped or tiered to S3 without
/// per-run partition explosion.
const RUN_PARTITION: &str = "(intDiv(abs(run_id), 10000), modulo(abs(run_id), 16))";

/// Creates one table (or `{name}_local` + `Distributed` `{name}` when sharded `cluster` is set).
async fn create_table(client: &ClickHouseClient, logical_name: &str, columns: &str, order_by: &str) -> Result<()> {
    let cfg = client.config();
    let cluster = on_cluster(cfg);
    let settings = settings_clause(cfg);
    if cfg.is_distributed() {
        let local = format!("{logical_name}_local");
        let eng = engine_clause(cfg, &local);
        let ddl_local = format!(
            "CREATE TABLE IF NOT EXISTS {local}{cluster} ({columns}) \
             ENGINE = {eng} PARTITION BY {RUN_PARTITION} ORDER BY {order_by}{settings}"
        );
        client.exec(&ddl_local, true).await?;
        let cname = cfg.cluster.as_deref().unwrap_or_default();
        let ddl_dist = format!(
            "CREATE TABLE IF NOT EXISTS {logical_name}{cluster} AS {local} \
             ENGINE = Distributed({}, {}, {}, cityHash64(run_id))",
            quote_str(cname),
            quote_str(&cfg.database),
            quote_str(&local)
        );
        client.exec(&ddl_dist, true).await?;
    } else {
        let eng = engine_clause(cfg, logical_name);
        let ddl = format!(
            "CREATE TABLE IF NOT EXISTS {logical_name}{cluster} ({columns}) \
             ENGINE = {eng} PARTITION BY {RUN_PARTITION} ORDER BY {order_by}{settings}"
        );
        client.exec(&ddl, true).await?;
    }
    Ok(())
}

/// Ensures the configured ClickHouse database and all `trk_*` tables exist.
pub async fn ensure_schema(client: &ClickHouseClient) -> Result<()> {
    let cfg = client.config();
    let cluster = on_cluster(cfg);
    let db = &cfg.database;

    client.exec(&format!("CREATE DATABASE IF NOT EXISTS {db}{cluster}"), false).await?;

    // 1. Authoritative / mirrored versioned scalar observations.
    //    `clock`: 0 = Step, 1 = WallTime.
    //    `row_idx`: intra-batch position for deterministic tie-breaking with `argMax(..., (seq, row_idx))`.
    //    `value` is Nullable(Float64) with `NULL` when `is_nan = 1`.
    create_table(
        client,
        "trk_scalars",
        "project_id Int64, \
         run_id Int64, \
         attempt_id Int32, \
         metric_id Int32, \
         writer_id Int32, \
         clock UInt8, \
         step Nullable(Int64), \
         time_ms Nullable(Int64), \
         source_step Nullable(Int64), \
         seq Int64, \
         row_idx UInt32, \
         revision Int64, \
         value Nullable(Float64), \
         is_nan UInt8",
        "(run_id, metric_id, attempt_id, writer_id, clock, if(clock = 0, ifNull(step, 0), ifNull(time_ms, 0)), seq, row_idx)",
    )
    .await?;

    // 2. Fixed-width MoE routing / histogram count vectors.
    create_table(
        client,
        "trk_fixed_counts",
        "project_id Int64, \
         run_id Int64, \
         attempt_id Int32, \
         metric_id Int32, \
         writer_id Int32, \
         step Int64, \
         time_ms Nullable(Int64), \
         seq Int64, \
         row_idx UInt32, \
         revision Int64, \
         schema_id UInt32, \
         placement_id UInt32, \
         width UInt32, \
         counts Array(UInt64)",
        "(run_id, metric_id, attempt_id, writer_id, step, seq, row_idx)",
    )
    .await?;

    // 3. Attempt-scoped power-of-two summary rollups maintained on seal().
    create_table(
        client,
        "trk_rollups",
        "run_id Int64, \
         metric_id Int32, \
         attempt_id Int32, \
         writer_id Int32, \
         clock UInt8, \
         width Int64, \
         bucket Int64, \
         generation Int64, \
         min_val Nullable(Float64), \
         max_val Nullable(Float64), \
         max_at Int64, \
         last_val Nullable(Float64), \
         last_at Int64, \
         last_seq Int64, \
         last_row_idx UInt32, \
         count UInt64, \
         nan_count UInt64, \
         max_rev Int64",
        "(run_id, metric_id, width, attempt_id, writer_id, clock, bucket, generation)",
    )
    .await?;

    // 4. Pre-folded GPU trace call-path frames (`calls` is UInt32, no i32 truncation).
    create_table(
        client,
        "trk_traces_frames",
        "run_id Int64, \
         step Int64, \
         generation Int64, \
         rank Int32, \
         frame_id UInt32, \
         parent_id Int32, \
         name String, \
         category UInt8, \
         self_ns Int64, \
         calls UInt32",
        "(run_id, step, generation, rank, frame_id)",
    )
    .await?;

    // 5. Per-rank trace metadata facts.
    create_table(
        client,
        "trk_traces_ranks",
        "run_id Int64, \
         step Int64, \
         generation Int64, \
         rank Int32, \
         node String, \
         clock_mhz Nullable(Float32), \
         temp_c Nullable(Float32), \
         throttled UInt8, \
         spans Int64",
        "(run_id, step, generation, rank)",
    )
    .await?;

    // 6. Raw GPU trace spans (for Perfetto export and cross-run trace SQL).
    create_table(
        client,
        "trk_traces_spans",
        "run_id Int64, \
         step Int64, \
         generation Int64, \
         rank Int32, \
         span_idx UInt32, \
         parent Int32, \
         start_ns Int64, \
         dur_ns Int64, \
         track String, \
         name String, \
         category UInt8",
        "(run_id, step, generation, rank, span_idx)",
    )
    .await?;

    // 7. RL rollouts (metadata indexed in ClickHouse; large transcripts offloaded to BlobStore).
    create_table(
        client,
        "trk_rollouts",
        "run_id Int64, \
         step Int64, \
         generation Int64, \
         max_tokens Nullable(Int64), \
         episode_id Int64, \
         prompt_hash String, \
         env_id String, \
         reward Float64, \
         kl_mean Nullable(Float64), \
         tokens Int64, \
         prompt_tokens Int64, \
         status LowCardinality(String), \
         verifier LowCardinality(String), \
         exit_code Nullable(Int32), \
         verifier_ms Nullable(Float64), \
         prompt String, \
         completion String, \
         verifier_output String, \
         token_kl Array(Float32), \
         token_at Array(UInt32), \
         blob_path String, \
         blob_offset UInt64, \
         blob_len UInt64",
        "(run_id, step, generation, status, episode_id)",
    )
    .await?;

    Ok(())
}
