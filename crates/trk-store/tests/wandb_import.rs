//! Unit and E2E parity tests for `trk_store::wandb_import`.
//!
//! Synthetic Parquet tests always run in CI without network.
//! Real-data Tier S parity tests activate when `TRK_MARIN_CACHE_DIR` points to a cached Marin
//! dataset directory (e.g. `~/.cache/trk-datasets/marin`).

use arrow_array::{
    Array, ArrayRef, Float64Array, RecordBatch, StringArray, StructArray,
    builder::{Float64Builder, ListBuilder, StringBuilder, StructBuilder},
    cast::AsArray,
    types::{Float64Type, Int32Type, Int64Type, UInt64Type},
};
use arrow_schema::{DataType, Field, Fields, Schema};
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use serde_json::json;
use std::{fs::File, path::Path, sync::Arc};
use trk_core::{
    Clock, MetricKind, WriterRole,
    api::{CountKind, QueryKind, QueryRequest, RunsTableQuery, Test, ViewName},
    ingest::MetricRef,
};
use trk_store::{
    Mode, Store, StoreConfig,
    wandb_import::{MtrackerEvent, WandbRunInput, import_marin_dir, import_wandb_catalog_jsonl, import_wandb_run},
};

fn hist_struct_fields() -> Fields {
    let packed_fields = Fields::from(vec![
        Field::new("count", DataType::Float64, true),
        Field::new("min", DataType::Float64, true),
        Field::new("size", DataType::Float64, true),
    ]);
    Fields::from(vec![
        Field::new("_type", DataType::Utf8, true),
        Field::new("bins", DataType::List(Arc::new(Field::new("item", DataType::Float64, true))), true),
        Field::new("packedBins", DataType::Struct(packed_fields), true),
        Field::new("values", DataType::List(Arc::new(Field::new("item", DataType::Float64, true))), true),
    ])
}

type HistRow = Option<(Vec<f64>, Option<Vec<f64>>, Option<(f64, f64, f64)>)>;

fn build_hist_array(rows: &[HistRow]) -> ArrayRef {
    let fields = hist_struct_fields();
    let packed_fields = match fields[2].data_type() {
        DataType::Struct(f) => f.clone(),
        _ => unreachable!(),
    };
    let mut sb = StructBuilder::new(
        fields,
        vec![
            Box::new(StringBuilder::new()),
            Box::new(ListBuilder::new(Float64Builder::new())),
            Box::new(StructBuilder::new(
                packed_fields,
                vec![Box::new(Float64Builder::new()), Box::new(Float64Builder::new()), Box::new(Float64Builder::new())],
            )),
            Box::new(ListBuilder::new(Float64Builder::new())),
        ],
    );
    for row in rows {
        match row {
            None => {
                sb.field_builder::<StringBuilder>(0).unwrap().append_null();
                sb.field_builder::<ListBuilder<Float64Builder>>(1).unwrap().append_null();
                let pb = sb.field_builder::<StructBuilder>(2).unwrap();
                pb.field_builder::<Float64Builder>(0).unwrap().append_null();
                pb.field_builder::<Float64Builder>(1).unwrap().append_null();
                pb.field_builder::<Float64Builder>(2).unwrap().append_null();
                pb.append_null();
                sb.field_builder::<ListBuilder<Float64Builder>>(3).unwrap().append_null();
                sb.append_null();
            }
            Some((vals, bins, packed)) => {
                sb.field_builder::<StringBuilder>(0).unwrap().append_value("histogram");
                let bins_b = sb.field_builder::<ListBuilder<Float64Builder>>(1).unwrap();
                match bins {
                    Some(edges) => {
                        for &e in edges {
                            bins_b.values().append_value(e);
                        }
                        bins_b.append(true);
                    }
                    None => bins_b.append_null(),
                }
                let pb = sb.field_builder::<StructBuilder>(2).unwrap();
                match packed {
                    Some((cnt, mn, sz)) => {
                        pb.field_builder::<Float64Builder>(0).unwrap().append_value(*cnt);
                        pb.field_builder::<Float64Builder>(1).unwrap().append_value(*mn);
                        pb.field_builder::<Float64Builder>(2).unwrap().append_value(*sz);
                        pb.append(true);
                    }
                    None => {
                        pb.field_builder::<Float64Builder>(0).unwrap().append_null();
                        pb.field_builder::<Float64Builder>(1).unwrap().append_null();
                        pb.field_builder::<Float64Builder>(2).unwrap().append_null();
                        pb.append_null();
                    }
                }
                let vals_b = sb.field_builder::<ListBuilder<Float64Builder>>(3).unwrap();
                for &v in vals {
                    vals_b.values().append_value(v);
                }
                vals_b.append(true);
                sb.append(true);
            }
        }
    }
    Arc::new(sb.finish())
}

fn write_snappy_parquet(path: &Path, batch: &RecordBatch) {
    let props = WriterProperties::builder().set_compression(Compression::SNAPPY).build();
    let file = File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props)).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

#[tokio::test]
async fn synthetic_wandb_parquet_rewinds_nans_histograms_forks_and_catalog() {
    let tmp = tempfile::tempdir().unwrap();
    let store_dir = tmp.path().join("store");
    let fixtures = tmp.path().join("fixtures");
    std::fs::create_dir_all(&fixtures).unwrap();

    // Parent run: steps 0..20 then rewind to 12..=20 (total 29 rows).
    // Includes exact f64 value, explicit NaNs at step 5 (attempt 1) and step 15 (attempt 2),
    // dot-flattened struct scalar, 4 routing histograms, and a varying-bins histogram (>16 schemas).
    let mut steps = Vec::new();
    let mut ts = Vec::new();
    let mut losses: Vec<Option<f64>> = Vec::new();
    let mut exact_f64: Vec<Option<f64>> = Vec::new();
    let mut nested_a: Vec<Option<f64>> = Vec::new();
    let mut route_hists = vec![vec![]; 4];
    let mut varying_hist = vec![];

    let mut t = 1_789_000_000.0f64;
    let push_row = |step: i64,
                    att: i32,
                    steps: &mut Vec<f64>,
                    ts: &mut Vec<f64>,
                    losses: &mut Vec<Option<f64>>,
                    exact_f64: &mut Vec<Option<f64>>,
                    nested_a: &mut Vec<Option<f64>>,
                    route_hists: &mut [Vec<HistRow>],
                    varying_hist: &mut Vec<HistRow>,
                    t: &mut f64| {
        steps.push(step as f64);
        ts.push(*t);
        *t += 2.5;
        let loss = if (att == 1 && step == 5) || (att == 2 && step == 15) {
            Some(f64::NAN)
        } else if step == 7 {
            None
        } else {
            Some(if att == 1 { 2.0 + step as f64 * 0.01 } else { 1.0 + step as f64 * 0.01 })
        };
        losses.push(loss);
        exact_f64.push(Some(8.138020833333333e-5 + step as f64 * 1e-12));
        nested_a.push((step % 2 == 0).then_some(step as f64 * 3.0));
        for (l, h) in route_hists.iter_mut().enumerate() {
            let base = ((l + 1) * 100) as f64;
            h.push(Some((vec![base, base + 1.0, base + 2.0, base + 3.0], None, Some((4.0, 0.0, 1.0)))));
        }
        // Varying bin edges on every row (29 distinct edges > MAX_SCHEMAS_PER_METRIC=16)
        let off = steps.len() as f64 * 0.1;
        varying_hist.push(Some((vec![10.0, 20.0], Some(vec![off, off + 1.0, off + 2.0]), None)));
    };

    for s in 0..20 {
        push_row(
            s,
            1,
            &mut steps,
            &mut ts,
            &mut losses,
            &mut exact_f64,
            &mut nested_a,
            &mut route_hists,
            &mut varying_hist,
            &mut t,
        );
    }
    for s in 12..=20 {
        push_row(
            s,
            2,
            &mut steps,
            &mut ts,
            &mut losses,
            &mut exact_f64,
            &mut nested_a,
            &mut route_hists,
            &mut varying_hist,
            &mut t,
        );
    }

    let nested_fields = Fields::from(vec![Field::new("alpha", DataType::Float64, true)]);
    let nested_arr: ArrayRef = Arc::new(StructArray::new(
        nested_fields.clone(),
        vec![Arc::new(Float64Array::from(nested_a)) as ArrayRef],
        None,
    ));

    let hist_dt = DataType::Struct(hist_struct_fields());
    let parent_schema = Arc::new(Schema::new(vec![
        Field::new("_step", DataType::Float64, false),
        Field::new("_timestamp", DataType::Float64, false),
        Field::new("train/loss", DataType::Float64, true),
        Field::new("mixture/weight/c0q0", DataType::Float64, true),
        Field::new("nested", DataType::Struct(nested_fields), true),
        Field::new("train/router/layer_0/routing_hist/histogram", hist_dt.clone(), true),
        Field::new("train/router/layer_1/routing_hist/histogram", hist_dt.clone(), true),
        Field::new("train/router/layer_2/routing_hist/histogram", hist_dt.clone(), true),
        Field::new("train/router/layer_3/routing_hist/histogram", hist_dt.clone(), true),
        Field::new("grad/varying_hist", hist_dt.clone(), true),
        Field::new("ignored_text", DataType::Utf8, true),
    ]));
    let ignored_text: ArrayRef = Arc::new(StringArray::from(vec!["note"; steps.len()]));
    let parent_batch = RecordBatch::try_new(
        parent_schema,
        vec![
            Arc::new(Float64Array::from(steps.clone())),
            Arc::new(Float64Array::from(ts.clone())),
            Arc::new(Float64Array::from(losses)),
            Arc::new(Float64Array::from(exact_f64)),
            nested_arr,
            build_hist_array(&route_hists[0]),
            build_hist_array(&route_hists[1]),
            build_hist_array(&route_hists[2]),
            build_hist_array(&route_hists[3]),
            build_hist_array(&varying_hist),
            ignored_text,
        ],
    )
    .unwrap();
    let parent_hist = fixtures.join("parent_history.parquet");
    write_snappy_parquet(&parent_hist, &parent_batch);

    // Hardware events.parquet
    let ev_schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Float64, false),
        Field::new("system.gpu.0.powerWatts", DataType::Float64, true),
        Field::new("system.gpu.1.powerWatts", DataType::Float64, true),
    ]));
    let ev_batch = RecordBatch::try_new(
        ev_schema,
        vec![
            Arc::new(Float64Array::from(vec![1_789_000_001.0, 1_789_000_010.0, 1_789_000_060.0])),
            Arc::new(Float64Array::from(vec![Some(620.5), Some(640.0), Some(655.25)])),
            Arc::new(Float64Array::from(vec![Some(610.0), None, Some(648.0)])),
        ],
    )
    .unwrap();
    let parent_events = fixtures.join("parent_events.parquet");
    write_snappy_parquet(&parent_events, &ev_batch);

    let parent_meta = fixtures.join("parent_meta.json");
    std::fs::write(
        &parent_meta,
        serde_json::to_vec(&json!({
            "name": "hero-parent",
            "state": "finished",
            "createdAt": "2026-11-02T03:11:38Z",
            "heartbeatAt": "2026-11-06T21:30:00Z",
            "group": "marin-535b",
            "tags": ["hero", "moe"],
            "config": {
                "optimizer": { "value": { "learning_rate": 1.5e-4 } },
                "git_commit": { "value": "33189166cf" },
                "git_dirty": { "value": false }
            },
            "summaryMetrics": {
                "eval_dropless/bpb": 0.575
            }
        }))
        .unwrap(),
    )
    .unwrap();

    // Child fork run (steps 21..=25) with automatic `hero_wandb_fork_from`
    let child_schema = Arc::new(Schema::new(vec![
        Field::new("_step", DataType::Float64, false),
        Field::new("_timestamp", DataType::Float64, false),
        Field::new("train/loss", DataType::Float64, true),
    ]));
    let child_batch = RecordBatch::try_new(
        child_schema,
        vec![
            Arc::new(Float64Array::from(vec![21.0, 22.0, 23.0, 24.0, 25.0])),
            Arc::new(Float64Array::from(vec![
                1_789_001_000.0,
                1_789_001_005.0,
                1_789_001_010.0,
                1_789_001_015.0,
                1_789_001_020.0,
            ])),
            Arc::new(Float64Array::from(vec![Some(0.95), Some(0.94), Some(0.93), Some(0.92), Some(0.91)])),
        ],
    )
    .unwrap();
    let child_hist = fixtures.join("child_history.parquet");
    write_snappy_parquet(&child_hist, &child_batch);
    let child_meta = fixtures.join("child_meta.json");
    std::fs::write(
        &child_meta,
        serde_json::to_vec(&json!({
            "name": "hero-fork-a",
            "state": "finished",
            "config": {
                "hero_wandb_fork_from": { "value": "hero-parent?_step=20" },
                "hero_handoff_checkpoint": { "value": "s3://marin/checkpoints/step-21" },
                "optimizer": { "value": { "learning_rate": 1.0e-4 } }
            }
        }))
        .unwrap(),
    )
    .unwrap();

    // Open store and import parent + child
    let store =
        Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, &store_dir) }).await.unwrap();

    let prep = import_wandb_run(
        &store,
        "marin_moe",
        WandbRunInput {
            run_name: "hero-parent".into(),
            history_parquet: parent_hist,
            events_parquet: Some(parent_events),
            meta_json: Some(parent_meta),
            mtracker_events: vec![MtrackerEvent {
                date: Some("2026-11-02T03:34:21Z".into()),
                step: Some(12),
                kind: Some("phase".into()),
                label: Some("65K context".into()),
                text: Some("Switched context length".into()),
                url: None,
                manual: Some(true),
            }],
            parent_run: None,
            fork_step: None,
            recount: true,
        },
    )
    .await
    .unwrap();

    assert_eq!(prep.attempts, 2, "rewind 19->12 must create 2 attempts");
    assert_eq!(prep.nan_rows, 2, "both NaNs must be preserved");
    assert_eq!(prep.count_metrics, 5, "4 routing + 1 varying histogram");
    assert_eq!(prep.hardware_metrics, 2, "2 hardware GPU power metrics");
    assert_eq!(prep.hardware_rows, 5, "3 + 2 non-null hardware samples");
    assert!(prep.histogram_fallbacks > 0, "varying bins > 16 must trigger clean fallback");

    let crep = import_wandb_run(
        &store,
        "marin_moe",
        WandbRunInput {
            run_name: "hero-fork-a".into(),
            history_parquet: child_hist,
            events_parquet: None,
            meta_json: Some(child_meta),
            mtracker_events: vec![],
            parent_run: None, // auto-resolved from meta.json hero_wandb_fork_from!
            fork_step: None,
            recount: true,
        },
    )
    .await
    .unwrap();

    assert_eq!(crep.parent_run.as_deref(), Some("hero-parent"));
    assert_eq!(crep.fork_step, Some(20));

    // Verify Lineage detail on child run
    let child_rec = store.run("marin_moe", "hero-fork-a").await.unwrap();
    let detail = store.run_detail(child_rec.id).await.unwrap();
    assert_eq!(detail.parent.as_ref().unwrap().name, "hero-parent");
    assert_eq!(detail.run.checkpoint_inputs.len(), 1);
    assert_eq!(detail.run.checkpoint_inputs[0].source_step, Some(21));

    // Verify hardware writer & metrics
    assert!(detail.writers.iter().any(|w| w.record.spec.role == WriterRole::Hardware));
    let hw_metric = detail.metrics.iter().find(|m| m.name == "system/gpu.0.powerWatts").unwrap();
    assert_eq!(hw_metric.clock, Clock::WallTime);
    assert_eq!(hw_metric.samples, 3);

    // Verify dot-flattened scalar metric
    let nested_m = detail.metrics.iter().find(|m| m.name == "nested.alpha").unwrap();
    assert_eq!(nested_m.kind, MetricKind::Scalar);

    // Verify routing FixedCounts classification
    let route0 = detail.metrics.iter().find(|m| m.name == "train/router/layer_0/routing_hist/histogram").unwrap();
    assert_eq!(route0.kind, MetricKind::FixedCounts);
    assert_eq!(route0.counts, Some(CountKind::Routing));

    // Verify exact NaN detection via `find(Test::Nan)` on stitched Lineage
    let mut nan_q = QueryRequest::new(QueryKind::Find);
    nan_q.test = Some(Test::Nan);
    let (_, nan_ans) = store.query(child_rec.id, &nan_q).await.unwrap();
    let nan_steps: Vec<i64> =
        nan_ans.batch.column_by_name("step").unwrap().as_primitive::<Int64Type>().values().to_vec();
    assert_eq!(nan_steps, vec![5, 15], "both Lineage NaNs at steps 5 and 15 must be found");

    // Verify Lineage scan stitches parent attempt 1 (0..12), attempt 2 (12..=20), and child (21..=25)
    let mut scan_q = QueryRequest::new(QueryKind::Scan);
    scan_q.metrics = vec![MetricRef::Name("train/loss".into())];
    let (_, scan_ans) = store.query(child_rec.id, &scan_q).await.unwrap();
    let scan_steps = scan_ans.batch.column_by_name("step").unwrap().as_primitive::<Int64Type>();
    let scan_vals = scan_ans.batch.column_by_name("value").unwrap().as_primitive::<Float64Type>();
    let scan_nans = scan_ans.batch.column_by_name("is_nan").unwrap().as_boolean();
    // 26 steps (0..=25) minus step 7 (NULL) = 25 rows!
    assert_eq!(scan_steps.len(), 25);
    // Step 12 must come from attempt 2 (1.12, NOT 2.12 from abandoned attempt 1!)
    let pos12 = (0..scan_steps.len()).find(|&i| scan_steps.value(i) == 12).unwrap();
    assert!((scan_vals.value(pos12) - 1.12).abs() < 1e-12);
    // Step 25 must come from child (0.91)
    let pos25 = (0..scan_steps.len()).find(|&i| scan_steps.value(i) == 25).unwrap();
    assert!((scan_vals.value(pos25) - 0.91).abs() < 1e-12);
    // Step 5 must be NULL + is_nan=true
    let pos5 = (0..scan_steps.len()).find(|&i| scan_steps.value(i) == 5).unwrap();
    assert!(scan_vals.is_null(pos5) && scan_nans.value(pos5));

    // Verify AllAttempts scan sees BOTH attempts (including abandoned 12..20 from attempt 1 = 8 extra rows)
    let mut all_q = QueryRequest::new(QueryKind::Scan);
    all_q.view = ViewName::AllAttempts;
    all_q.metrics = vec![MetricRef::Name("train/loss".into())];
    let (_, all_ans) = store.query(child_rec.id, &all_q).await.unwrap();
    assert_eq!(all_ans.batch.num_rows(), 25 + 8);

    // Verify exact f64 bit-for-bit precision (non-f32 value)
    let mut f64_q = QueryRequest::new(QueryKind::Scan);
    f64_q.metrics = vec![MetricRef::Name("mixture/weight/c0q0".into())];
    let (_, f64_ans) = store.query(child_rec.id, &f64_q).await.unwrap();
    let v0 = f64_ans.batch.column_by_name("value").unwrap().as_primitive::<Float64Type>().value(0);
    assert_eq!(v0, 8.138020833333333e-5, "f64 precision must survive bit-for-bit");

    // Verify routing_sum across 4 layers × 4 experts on Lineage (21 steps: 0..=20)
    let mut rt_q = QueryRequest::new(QueryKind::RoutingSum);
    rt_q.groups = vec!["train/router/layer_N/routing_hist/histogram".into()];
    let (_, rt_ans) = store.query(child_rec.id, &rt_q).await.unwrap();
    assert_eq!(rt_ans.batch.num_rows(), 16);
    let layers = rt_ans.batch.column_by_name("layer").unwrap().as_primitive::<Int32Type>();
    let experts = rt_ans.batch.column_by_name("expert").unwrap().as_primitive::<Int32Type>();
    let counts = rt_ans.batch.column_by_name("count").unwrap().as_primitive::<UInt64Type>();
    let obs = rt_ans.batch.column_by_name("observed_steps").unwrap().as_primitive::<Int64Type>();
    for i in 0..rt_ans.batch.num_rows() {
        let l = layers.value(i) as u64;
        let e = experts.value(i) as u64;
        assert_eq!(obs.value(i), 21);
        assert_eq!(counts.value(i), 21 * ((l + 1) * 100 + e));
    }

    // Verify bulk catalog JSONL import and RunsTableQuery filter/sort
    let cat_path = fixtures.join("catalog.jsonl");
    let lines = [
        json!({"name":"sweep-1","state":"finished","config":{"optimizer":{"value":{"learning_rate":1e-4}}},"summaryMetrics":{"_step":1000,"train/loss":1.8}}),
        json!({"name":"sweep-2","state":"crashed","config":{"optimizer":{"value":{"learning_rate":5e-4}}},"summaryMetrics":{"_step":500,"train/loss":2.9}}),
        json!({"name":"sweep-3","state":"finished","config":{"optimizer":{"value":{"learning_rate":2e-4}}},"summaryMetrics":{"_step":1000,"train/loss":1.6}}),
    ];
    std::fs::write(&cat_path, lines.iter().map(|v| v.to_string()).collect::<Vec<_>>().join("\n")).unwrap();
    let cat_rep = import_wandb_catalog_jsonl(&store, "marin_moe", &cat_path, None).await.unwrap();
    assert_eq!(cat_rep.runs_imported, 3);

    let proj = store.runs.get_project("marin_moe").await.unwrap();
    let page = store
        .runs
        .query_runs_columns(
            proj.id,
            &RunsTableQuery {
                filter: "lr <= 2e-4 loss < 2.0".into(),
                sort: Some("loss:asc".into()),
                ..RunsTableQuery::default()
            },
        )
        .await
        .unwrap();
    assert!(page.matched >= 3, "hero-parent, hero-fork-a, sweep-1, sweep-3 should match; got {}", page.matched);

    // Run full store integrity check (CRC32C, sidecar pyramids, row verification)
    let integrity = trk_store::check::integrity(&store).await.unwrap();
    assert!(integrity.problems.is_empty(), "integrity problems: {:?}", integrity.problems);
    store.close().await.unwrap();
}

/// Verifies that re-importing an existing run fails fast with `Error::Conflict` (without
/// duplicating or corrupting the catalog), and that re-running `import_marin_dir` as new runs
/// arrive (Tier S -> M -> L) skips existing runs while stitching new children to them.
#[tokio::test]
async fn import_wandb_run_is_conflict_safe_and_marin_dir_is_idempotent() {
    let tmp = tempfile::tempdir().unwrap();
    let store_dir = tmp.path().join("store");
    let marin_dir = tmp.path().join("marin_cache");
    let parent_dir = marin_dir.join("hero_runs/hero-ctx65k-step372k");
    std::fs::create_dir_all(&parent_dir).unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("_step", DataType::Float64, true),
        Field::new("_timestamp", DataType::Float64, false),
        Field::new("train/loss", DataType::Float64, true),
    ]));
    // Include one NULL `_step` row to verify it is skipped rather than overwriting the prior step.
    let parent_batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Float64Array::from(vec![Some(390_249.0), None, Some(390_250.0)])),
            Arc::new(Float64Array::from(vec![1_793_893_300.0, 1_793_893_310.0, 1_793_893_320.0])),
            Arc::new(Float64Array::from(vec![Some(1.05), Some(999.0), Some(1.04)])),
        ],
    )
    .unwrap();
    write_snappy_parquet(&parent_dir.join("history.parquet"), &parent_batch);

    let store =
        Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, &store_dir) }).await.unwrap();

    // First import succeeds; NULL `_step` row (999.0) must not overwrite step 390_249 (1.05).
    let r1 = import_marin_dir(&store, "marin_moe", &marin_dir, true).await.unwrap();
    assert_eq!(r1.len(), 1);
    assert_eq!(r1[0].scalar_rows, 2);

    // Direct re-import of the same run name must fail fast with Error::Conflict.
    let dup = import_wandb_run(
        &store,
        "marin_moe",
        WandbRunInput {
            run_name: "hero-ctx65k-step372k".into(),
            history_parquet: parent_dir.join("history.parquet"),
            events_parquet: None,
            meta_json: None,
            mtracker_events: vec![],
            parent_run: None,
            fork_step: None,
            recount: false,
        },
    )
    .await;
    assert!(matches!(dup, Err(trk_core::Error::Conflict(_))), "expected Conflict, got {dup:?}");

    // Add a forked child run and re-run `import_marin_dir` (Tier S -> M upgrade pattern).
    let child_dir = marin_dir.join("hero_runs/hero-lce-global184-step390k");
    std::fs::create_dir_all(&child_dir).unwrap();
    let child_batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Float64Array::from(vec![Some(390_251.0), Some(390_252.0)])),
            Arc::new(Float64Array::from(vec![1_793_893_400.0, 1_793_893_410.0])),
            Arc::new(Float64Array::from(vec![Some(0.95), Some(0.94)])),
        ],
    )
    .unwrap();
    write_snappy_parquet(&child_dir.join("history.parquet"), &child_batch);

    let r2 = import_marin_dir(&store, "marin_moe", &marin_dir, true).await.unwrap();
    assert_eq!(r2.len(), 1, "already-imported parent must be skipped; only new child imported");
    assert_eq!(r2[0].run_name, "hero-lce-global184-step390k");
    assert_eq!(r2[0].parent_run.as_deref(), Some("hero-ctx65k-step372k"));
    assert_eq!(r2[0].fork_step, Some(390_250));

    // Exactly 2 runs total in catalog (no duplicate/orphaned RunIds) and stitched scan has 4 rows.
    let proj = store.runs.get_project("marin_moe").await.unwrap();
    assert_eq!(store.runs.all_runs(proj.id).await.unwrap().len(), 2);

    let child_rec = store.run("marin_moe", "hero-lce-global184-step390k").await.unwrap();
    let mut scan_q = QueryRequest::new(QueryKind::Scan);
    scan_q.metrics = vec![MetricRef::Name("train/loss".into())];
    let (_, scan_ans) = store.query(child_rec.id, &scan_q).await.unwrap();
    let vals = scan_ans.batch.column_by_name("value").unwrap().as_primitive::<Float64Type>().values();
    assert_eq!(vals, &[1.05, 1.04, 0.95, 0.94]);

    let integrity = trk_store::check::integrity(&store).await.unwrap();
    assert!(integrity.problems.is_empty(), "integrity problems: {:?}", integrity.problems);
    store.close().await.unwrap();
}

/// Opt-in E2E test against the real cached Marin Tier S dataset (`TRK_MARIN_CACHE_DIR`).
#[tokio::test]
async fn real_marin_tier_s_import_and_integrity() {
    let Ok(cache_dir) = std::env::var("TRK_MARIN_CACHE_DIR") else {
        return;
    };
    let cache = Path::new(&cache_dir);
    assert!(cache.join("hero_runs/hero-ragged_a2a-ep-step81k/history.parquet").exists(), "missing Tier S cache");

    let tmp = tempfile::tempdir().unwrap();
    let store =
        Store::open(StoreConfig { background: false, ..StoreConfig::new(Mode::File, tmp.path()) }).await.unwrap();
    let reports = import_marin_dir(&store, "marin_moe", cache, true).await.unwrap();
    assert!(reports.len() >= 2, "expected at least 2 Tier S runs, got {}", reports.len());

    let r81 = reports.iter().find(|r| r.run_name == "hero-ragged_a2a-ep-step81k").unwrap();
    assert_eq!(r81.first_step, Some(81_716));
    assert_eq!(r81.last_step, Some(82_025));
    assert_eq!(r81.count_metrics, 48);
    assert_eq!(r81.count_rows, 48 * 310);

    // Verify routing_sum on real 48x384 MoE histograms
    let run_rec = store.run("marin_moe", "hero-ragged_a2a-ep-step81k").await.unwrap();
    let mut rt_q = QueryRequest::new(QueryKind::RoutingSum);
    rt_q.groups = vec!["train/router/layer_N/routing_hist/histogram".into()];
    let (_, rt_ans) = store.query(run_rec.id, &rt_q).await.unwrap();
    assert_eq!(rt_ans.batch.num_rows(), 48 * 384);

    // Full segment + sidecar pyramid integrity check on real Marin data!
    let integrity = trk_store::check::integrity(&store).await.unwrap();
    assert!(integrity.problems.is_empty(), "integrity problems: {:?}", integrity.problems);
    store.close().await.unwrap();
}
