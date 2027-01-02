//! The `/v1` API over real HTTP, in both storage modes.

mod common;

use arrow_array::{Array, RecordBatch, cast::AsArray, types::*};
use common::*;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use trk_core::{Counts, FixedCountsBatch, FixedCountsSeries, ScalarColumns, api::headers, frame::Key};
use trk_server::Options;

fn ints<T: ArrowPrimitiveType>(b: &RecordBatch, name: &str) -> Vec<T::Native> {
    b.column_by_name(name)
        .unwrap_or_else(|| panic!("no {name} in {:?}", b.schema()))
        .as_primitive::<T>()
        .values()
        .to_vec()
}
/// Values as `f64`, whichever float type the server picked; NULL and NaN both come out as NaN.
fn floats(b: &RecordBatch, name: &str) -> Vec<f64> {
    let c = b.column_by_name(name).unwrap_or_else(|| panic!("no {name} in {:?}", b.schema()));
    let at = |i: usize| match c.data_type() {
        _ if c.is_null(i) => f64::NAN,
        arrow_schema::DataType::Float32 => f64::from(c.as_primitive::<Float32Type>().value(i)),
        _ => c.as_primitive::<Float64Type>().value(i),
    };
    (0..c.len()).map(at).collect()
}

both_modes!(everything_a_client_logs_can_be_queried, env, {
    let api = env.serve(Options::default()).await;
    assert_eq!(api.get("/livez").await.ok().body, "ok");
    assert_eq!(api.get("/readyz").await.ok().body, "ready");
    let ids = api.register(2, &["loss", "layers.0.norm", "layers.1.norm"]).await;
    let [loss, l0, l1] = ids.metrics[..] else { panic!() };

    // Rank 0 sends TRKB with routing counts, rank 1 JSON, and rank 0 again Arrow.
    let (schema, placement) = {
        let s = api.post(&format!("{RUN}/schemas"), json!({ "type": "routing", "experts": 3 })).await.ok().json();
        let p =
            api.post(&format!("{RUN}/schemas"), json!({ "type": "placement", "logical": [2, 0, 1] })).await.ok().json();
        (s["schema_id"].as_u64().unwrap() as u32, p["placement_id"].as_u64().unwrap() as u32)
    };
    let intern = json!({ "metrics": [{ "name": "moe/layer_4/expert_counts", "kind": "fixed_counts" }] });
    let moe = api.post("/v1/projects/demo/metrics:intern", intern).await.ok().json()["ids"][0].as_i64().unwrap() as i32;
    let mut c = series(loss, 0..1000, |s| if s == 500 { f64::NAN } else { 1000.0 - s as f64 });
    for (m, scale) in [(l0, 1.0), (l1, 2.0)] {
        (0..1000).for_each(|s| c.push(m, Some(s), None, None, scale * s as f64));
    }
    let counts = |placement_id, steps: Vec<i64>| FixedCountsSeries {
        metric: moe,
        schema_id: schema,
        placement_id,
        width: 3,
        times_ms: vec![1; steps.len()],
        counts: Counts::U32([1, 10, 100].repeat(steps.len())),
        steps,
    };
    let routed = FixedCountsBatch { series: vec![counts(0, vec![0, 1, 2]), counts(placement, vec![3, 4])] };
    let key = Key { attempt: ids.attempt, writer: ids.writers[0], seq: 1 };
    let receipt = api.frame(RUN, key, &c, &routed).await.ok().json();
    assert_eq!(receipt["duplicate"], false);
    assert_eq!(receipt["watermarks"]["visible_step"], 999);

    let points = json!({ "attempt": ids.attempt, "writer": ids.writers[1], "seq": 1,
        "points": [{ "metric": "loss", "step": 7, "value": "Infinity" }, { "metric": "loss", "step": 8, "value": null }],
        "series": [{ "metric": "power", "times_ms": [1000, 2000], "values": [250.5, 251] }] });
    api.post(&format!("{RUN}/batches"), points).await.ok();

    let batch = series(loss, 1000..1010, |s| s as f64).into_batch().unwrap();
    let mut stream = vec![];
    let mut w = arrow_ipc::writer::StreamWriter::try_new(&mut stream, &batch.schema()).unwrap();
    w.write(&batch).unwrap();
    w.finish().unwrap();
    drop(w);
    let path = format!("{RUN}/batches?attempt={}&writer={}&seq=2", ids.attempt, ids.writers[0]);
    let arrow = api.request(Method::POST, &path).header("content-type", trk_core::ipc::STREAM_TYPE).body(stream);
    api.send(arrow).await.ok();

    let check = async |sealed: bool| {
        // scan: exact rows, NULL for NaN
        let r = api.query(RUN, json!({ "kind": "scan", "metric": "loss", "step_range": [499, 502] })).await;
        let t = r.table();
        assert_eq!(ints::<Int64Type>(&t, "step"), [499, 500, 501]);
        let v = floats(&t, "value");
        assert!(v[0] == 501.0 && v[1].is_nan() && v[2] == 499.0);
        assert!(t.column_by_name("is_nan").unwrap().as_boolean().value(1));
        for h in [
            headers::SNAPSHOT,
            headers::LINEAGE_EPOCH,
            headers::PATH,
            headers::WIDTH,
            headers::SERVER_US,
            headers::INSTANCE,
        ] {
            assert!(!r.header(h).is_empty(), "{h}");
        }
        let want = if sealed { "byte_range_exact" } else { "live_ring" };
        assert!([want, "cache"].contains(&r.header(headers::PATH)), "{}", r.header(headers::PATH));

        // bands: one row per bucket, both ranks merged, the infinity visible as the maximum
        let t = api.query(RUN, json!({ "kind": "bands", "metric": "loss", "max_buckets": 4 })).await.table();
        assert!((2..=4).contains(&t.num_rows()));
        assert!(floats(&t, "max").contains(&f64::INFINITY));
        assert_eq!(ints::<Int64Type>(&t, "count").iter().sum::<i64>(), 1012);
        assert_eq!(ints::<Int64Type>(&t, "nan_count").iter().sum::<i64>(), 2);

        let t = api.query(RUN, json!({ "kind": "chart", "metric": "loss", "writers": [ids.writers[1]] })).await.table();
        assert!(ints::<Int32Type>(&t, "writer").iter().all(|w| *w == ids.writers[1]));

        // summary: the highest step wins
        let t = api.query(RUN, json!({ "kind": "summary", "metrics": ["loss", "layers.1.norm"] })).await.table();
        let latest: Vec<_> = ints::<Int32Type>(&t, "metric").into_iter().zip(floats(&t, "last")).collect();
        assert!(latest.contains(&(loss, 1009.0)) && latest.contains(&(l1, 1998.0)), "{latest:?}");

        // heatmap of the folded group
        let t = api.query(RUN, json!({ "kind": "heatmap", "group": "layers.N.norm", "max_buckets": 8 })).await.table();
        let mut layers = ints::<Int32Type>(&t, "layer");
        layers.dedup();
        assert_eq!(layers, [0, 1]);

        // find: every NaN
        let t = api.query(RUN, json!({ "kind": "find", "test": { "kind": "nan" } })).await.table();
        assert_eq!(ints::<Int64Type>(&t, "step"), [8, 500]);

        // routing: slots 0, 1, 2 hold logical experts 2, 0, 1 in the last two steps
        let t = api.query(RUN, json!({ "kind": "routing_sum", "metric": "moe/layer_4/expert_counts" })).await.table();
        assert_eq!(ints::<Int32Type>(&t, "layer"), [0, 0, 0], "metrics asked for by name count from 0");
        assert_eq!(ints::<UInt64Type>(&t, "count"), [3 + 20, 30 + 200, 300 + 2]);
        assert_eq!(ints::<Int64Type>(&t, "observed_steps"), [5, 5, 5]);
    };
    check(false).await;
    assert_eq!(api.post(&format!("{RUN}/seal"), json!({})).await.ok().json()["sealed"], 2);
    // A cached answer would prove nothing about the segments, so make the snapshot a new one.
    api.post(&format!("{RUN}/attempts"), json!({})).await.ok();
    check(true).await;

    let d = api.get(RUN).await.ok().json();
    assert_eq!(d["run"]["state"], "running");
    assert_eq!(d["run"]["nan_count"], 2);
    assert_eq!(d["writers"].as_array().unwrap().len(), 2);
    assert_eq!(d["attempts"][0]["steps"], json!([0, 1009]));
    let group = d["groups"].as_array().unwrap().iter().find(|g| g["key"] == "layers.N.norm").unwrap();
    assert_eq!(group["metrics"], json!([l0, l1]));

    let e = json!({ "kind": "note", "step": 12, "detail": { "text": "hello" } });
    api.post(&format!("{RUN}/events"), e).await.ok();
    let events = api.get(&format!("{RUN}/events")).await.ok().json();
    assert!(events.as_array().unwrap().iter().any(|e| e["kind"] == "note" && e["step"] == 12), "{events}");
    let beat = json!({ "writer": ids.writers[0], "step_finalized": 1009 });
    assert_eq!(api.post(&format!("{RUN}/heartbeat"), beat).await.ok().json()["durable_step"], 1009);
    let stats = api.get("/v1/stats").await.ok().json();
    assert_eq!(stats["engine"]["batches"], 3);
    api.server.stop().await.unwrap();
});

both_modes!(a_restart_changes_nothing, env, {
    let api = env.serve(Options::default()).await;
    let ids = api.register(1, &["loss"]).await;
    let send = async |api: &Api, seq: i64, scale: f64| {
        let key = Key { attempt: ids.attempt, writer: ids.writers[0], seq };
        api.frame(RUN, key, &series(ids.metrics[0], 0..5000, |s| scale * s as f64), &FixedCountsBatch::default()).await
    };
    send(&api, 1, 1.0).await.ok();
    let ask = json!({ "kind": "bands", "metric": "loss", "max_buckets": 50 });
    let before = api.query(RUN, ask.clone()).await;
    api.server.stop().await.unwrap();

    let api = env.serve(Options::default()).await;
    let after = api.query(RUN, ask.clone()).await;
    assert_eq!(before.table(), after.table());
    assert_eq!(before.header(headers::SNAPSHOT), after.header(headers::SNAPSHOT));
    // Receipts survive too: a retry is recognized, a different batch under the same key is not one.
    assert_eq!(send(&api, 1, 1.0).await.ok().json()["duplicate"], true);
    send(&api, 1, 2.0).await.error(409, "Conflict");
    // A late correction replaces sealed values.
    send(&api, 2, 3.0).await.ok();
    let t = api.query(RUN, json!({ "kind": "scan", "metric": "loss", "step_range": [100, 102] })).await.table();
    assert_eq!(floats(&t, "value"), [300.0, 303.0]);
    api.server.stop().await.unwrap();
});

both_modes!(polling_with_since_snapshot_catches_up, env, {
    let api = env.serve(Options::default()).await;
    let ids = api.register(1, &["loss"]).await;
    let log = async |seq: i64, steps: std::ops::Range<i64>, scale: f64| {
        let key = Key { attempt: ids.attempt, writer: ids.writers[0], seq };
        let r = api
            .frame(RUN, key, &series(ids.metrics[0], steps, |s| scale * s as f64), &FixedCountsBatch::default())
            .await;
        r.ok().json()["snapshot"].as_i64().unwrap()
    };
    let rows = |t: &RecordBatch| -> Vec<(i64, f64, f64)> {
        let v = ints::<Int64Type>(t, "bucket").into_iter().zip(floats(t, "min")).zip(floats(t, "max"));
        v.map(|((b, lo), hi)| (b, lo, hi)).collect()
    };
    let range = [0, 8192];
    let ask = |extra: Value| {
        let mut q = json!({ "kind": "bands", "metric": "loss", "max_buckets": 128, "step_range": range });
        q.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        q
    };
    log(1, 0..4000, 1.0).await;
    let full = api.query(RUN, ask(json!({}))).await;
    let mut view: std::collections::BTreeMap<_, _> = rows(&full.table()).into_iter().map(|r| (r.0, r)).collect();
    let since = full.number(headers::SNAPSHOT);

    // Nothing new, nothing returned.
    assert_eq!(api.query(RUN, ask(json!({ "since_snapshot": since }))).await.table().num_rows(), 0);
    // New steps, then a late correction of old ones. Only their buckets come back.
    let (mut since, mut head) = (since, since);
    let mut delta = full;
    for (seq, steps, scale, buckets) in [(2, 4000..4100, 1.0, 3), (3, 10..12, -5.0, 1)] {
        head = log(seq, steps, scale).await;
        delta = api.query(RUN, ask(json!({ "since_snapshot": since }))).await;
        since = delta.number(headers::SNAPSHOT);
        assert_eq!(since, head);
        let changed = rows(&delta.table());
        assert_eq!(changed.len(), buckets, "{changed:?}");
        view.extend(changed.into_iter().map(|r| (r.0, r)));
    }
    let full = rows(&api.query(RUN, ask(json!({}))).await.table());
    assert_eq!(view.into_values().collect::<Vec<_>>(), full);

    // A rewind tells the client from where to drop what it has.
    let a = api.post(&format!("{RUN}/attempts"), json!({ "resume_step": 3000 })).await.ok().json();
    let r = api.query(RUN, ask(json!({ "since_snapshot": head }))).await;
    assert_eq!(r.number(headers::TRUNCATE_FROM), 3000);
    assert!(r.number(headers::LINEAGE_EPOCH) > delta.number(headers::LINEAGE_EPOCH));
    let first = ids.attempt;
    let last = async |view: Value| {
        let mut q = json!({ "kind": "scan", "metric": "loss" });
        q.as_object_mut().unwrap().extend(view.as_object().unwrap().clone());
        ints::<Int64Type>(&api.query(RUN, q).await.table(), "step").into_iter().max()
    };
    assert_eq!(last(json!({})).await, Some(2999));
    assert_eq!(last(json!({ "view": "execution", "attempt": first })).await, Some(4099));
    assert_eq!(last(json!({ "view": "all_attempts" })).await, Some(4099));
    assert_eq!(last(json!({ "view": "execution", "attempt": a["attempt_id"] })).await, None);
    api.server.stop().await.unwrap();
});

both_modes!(forks_inherit_through_the_api, env, {
    let api = env.serve(Options::default()).await;
    let ids = api.register(1, &["loss"]).await;
    let none = FixedCountsBatch::default();
    let key = Key { attempt: ids.attempt, writer: ids.writers[0], seq: 1 };
    api.frame(RUN, key, &series(ids.metrics[0], 0..100, |_| 1.0), &none).await.ok();
    let fork = json!({ "name": "child", "history_parent": { "parent_run": "r1", "fork_step_inclusive": 49 },
        "checkpoint_inputs": [{ "uri": "gs://x", "role": "weights", "weight": 1.0 }] });
    let made = api.post("/v1/projects/demo/runs", fork).await;
    assert_eq!(made.status, StatusCode::CREATED);
    // The parent moves on; the fork does not notice.
    api.frame(RUN, Key { seq: 2, ..key }, &series(ids.metrics[0], 0..200, |_| 9.0), &none).await.ok();
    let child = "/v1/projects/demo/runs/child";
    let t = api.query(child, json!({ "kind": "scan", "metric": "loss" })).await.table();
    assert_eq!(ints::<Int64Type>(&t, "step"), (0..50).collect::<Vec<_>>());
    assert!(floats(&t, "value").iter().all(|v| *v == 1.0));
    assert_eq!(api.get(child).await.ok().json()["parent"]["fork_step"], 49);

    api.send(api.request(Method::DELETE, RUN)).await.error(409, "Conflict");
    api.send(api.request(Method::DELETE, &format!("{RUN}?force=yes"))).await.error(400, "Invalid");
    api.send(api.request(Method::DELETE, &format!("{RUN}?force=detach"))).await.ok();
    api.get(RUN).await.error(404, "NotFound");
    api.server.stop().await.unwrap();
});

both_modes!(groups_are_answered_from_the_cache, env, {
    let api = env.serve(Options::default()).await;
    let names: Vec<String> = (0..6).map(|l| format!("layers.{l}.norm")).collect();
    let ids = api.register(1, &names.iter().map(String::as_str).collect::<Vec<_>>()).await;
    let counts: Vec<Value> =
        (0..6).map(|l| json!({ "name": format!("moe/layer_{l}/expert_counts"), "kind": "fixed_counts" })).collect();
    let moe = api.post("/v1/projects/demo/metrics:intern", json!({ "metrics": counts })).await.ok().json();
    let post = async |body: Value| api.post(&format!("{RUN}/schemas"), body).await.ok().json();
    let schema = post(json!({ "type": "routing", "experts": 3 })).await["schema_id"].as_u64().unwrap();
    let placement = post(json!({ "type": "placement", "logical": [0, 1, 2] })).await["placement_id"].as_u64().unwrap();
    let log = async |seq: i64, steps: std::ops::Range<i64>| {
        let mut c = ScalarColumns::default();
        for (l, m) in ids.metrics.iter().enumerate() {
            steps.clone().for_each(|s| c.push(*m, Some(s), None, None, (l as i64 + s) as f64));
        }
        let of = |m: &Value| FixedCountsSeries {
            metric: m.as_i64().unwrap() as i32,
            schema_id: schema as u32,
            placement_id: placement as u32,
            width: 3,
            times_ms: vec![1; steps.clone().count()],
            counts: Counts::U32([1, 10, 100].repeat(steps.clone().count())),
            steps: steps.clone().collect(),
        };
        let routed = FixedCountsBatch { series: moe["ids"].as_array().unwrap().iter().map(of).collect() };
        api.frame(RUN, Key { attempt: ids.attempt, writer: ids.writers[0], seq }, &c, &routed).await.ok();
    };
    log(1, 0..64).await;
    let asks = [
        json!({ "kind": "heatmap", "groups": ["layers.N.norm"], "max_buckets": 8 }),
        json!({ "kind": "routing_sum", "groups": ["moe/layer_N/expert_counts"], "step_range": [10, 60] }),
    ];
    // How often metrics were listed, and how many queries were computed.
    let work = async || {
        let s = api.get("/v1/stats").await.ok().json();
        let of = |k: &str| s["queries"][k].as_i64().unwrap();
        (of("listed"), of("computed"), s["engine"]["range_reads"].as_i64().unwrap())
    };
    let first = [api.query(RUN, asks[0].clone()).await, api.query(RUN, asks[1].clone()).await];
    assert!(first.iter().all(|r| r.header(headers::PATH) != "cache"));
    assert_eq!(ints::<UInt64Type>(&first[1].table(), "count")[..3], [50, 500, 5000]);
    let before = work().await;
    assert_eq!((before.0, before.1), (1, 2), "both read one list of metrics");
    for _ in 0..3 {
        for (ask, first) in asks.iter().zip(&first) {
            let r = api.query(RUN, ask.clone()).await;
            assert_eq!((r.header(headers::PATH), &r.body), ("cache", &first.body));
        }
    }
    assert_eq!(work().await, before, "a repeated question does no work at all");

    // New data makes a new snapshot, and with it a new answer.
    log(2, 64..128).await;
    let r = api.query(RUN, asks[0].clone()).await;
    assert!(r.header(headers::PATH) != "cache" && r.body != first[0].body);
    assert_eq!(work().await.0, 2);
    // A pinned viewer keeps the old one.
    let mut pinned = asks[0].clone();
    pinned["snapshot"] = first[0].number(headers::SNAPSHOT).into();
    let r = api.query(RUN, pinned).await;
    assert_eq!((r.header(headers::PATH), &r.body), ("cache", &first[0].body));
    api.query(RUN, json!({ "kind": "heatmap", "groups": ["layers.N.nope"] })).await.error(404, "NotFound");
    api.server.stop().await.unwrap();
});

both_modes!(a_rank_registered_later_renames_what_was_cached, env, {
    let api = env.serve(Options::default()).await;
    let ids = api.register(1, &["loss"]).await;
    let key = Key { attempt: ids.attempt, writer: ids.writers[0], seq: 1 };
    api.frame(RUN, key, &series(ids.metrics[0], 0..10, |_| 1.0), &FixedCountsBatch::default()).await.ok();
    let fork = json!({ "name": "child", "history_parent": { "parent_run": "r1", "fork_step_inclusive": 9 } });
    assert_eq!(api.post("/v1/projects/demo/runs", fork).await.status, StatusCode::CREATED);
    let child = "/v1/projects/demo/runs/child";
    let attempt = api.post(&format!("{child}/attempts"), json!({})).await.ok().json();
    let ask = json!({ "kind": "scan", "metric": "loss", "snapshot": attempt["snapshot"] });
    let asked = async || {
        let r = api.query(child, ask.clone()).await;
        (ints::<Int32Type>(&r.table(), "writer")[0], r.header(headers::PATH) == "cache")
    };
    let join = async |rank: i32| {
        let path = format!("{child}/attempts/{}/writers", attempt["attempt_id"]);
        let w = api.post(&path, json!({ "label": format!("rank {rank}"), "rank": rank })).await.ok().json();
        w["writer_id"].as_i64().unwrap() as i32
    };
    assert_eq!(asked().await, (ids.writers[0], false));
    assert_eq!(asked().await, (ids.writers[0], true));
    // A rank the parent never had changes nothing about what it logged.
    join(1).await;
    assert_eq!(asked().await, (ids.writers[0], true));
    let renamed = join(0).await;
    assert_ne!(renamed, ids.writers[0]);
    assert_eq!(asked().await, (renamed, false));
    assert_eq!(asked().await, (renamed, true));
    api.server.stop().await.unwrap();
});

both_modes!(sql_reads_and_never_writes, env, {
    let api = env.serve(Options::default()).await;
    let ids =
        api.register(2, &["train/loss", "layers.0.grad", "layers.1.grad", "layers.2.grad", "layers.3.grad"]).await;
    let mut c = series(ids.metrics[0], 0..1000, |s| if s == 700 { f64::NAN } else { 2.0 + 0.1 * (s % 7) as f64 });
    for m in &ids.metrics[1..] {
        (0..1000).for_each(|s| c.push(*m, Some(s), None, None, if *m == ids.metrics[3] { 0.0 } else { 1.0 }));
    }
    let key = Key { attempt: ids.attempt, writer: ids.writers[0], seq: 1 };
    api.frame(RUN, key, &c, &FixedCountsBatch::default()).await.ok();
    let sql = async |q: &str| api.post("/v1/query/sql", json!({ "sql": q, "project": "demo", "run": "r1" })).await;

    let r = sql("SELECT kind, step, metric, writer, value FROM anomalies").await;
    let t = r.table();
    assert_eq!((t.num_rows(), ints::<Int64Type>(&t, "step")), (1, vec![700]));
    assert_eq!(t.column_by_name("writer").unwrap().as_string::<i32>().value(0), "r0");
    assert!(floats(&t, "value")[0].is_nan() && !t.column_by_name("value").unwrap().is_null(0));
    assert!(r.number(headers::SERVER_US) > 0 && r.number(headers::ROWS) == 1);
    let detail = api.get(RUN).await.ok().json();
    assert_eq!(detail["snapshot"], r.number(headers::SNAPSHOT));
    assert!(!r.headers.contains_key(headers::TRUNCATED));

    for preset in trk_core::api::SQL_PRESETS {
        let t = sql(preset.sql).await.table();
        assert!(t.num_columns() >= 4, "{}", preset.name);
    }
    // For a shell and an agent.
    let ask = json!({ "sql": "SELECT name, loss FROM runs", "project": "demo" });
    let r = api.request(Method::POST, "/v1/query/sql").header("accept", "application/json").json(&ask);
    let r = api.send(r).await.ok().json();
    assert_eq!((&r["rows"][0]["name"], &r["truncated"]), (&json!("r1"), &json!(false)));
    // Two columns of one name are both there, under the labels `columns` lists.
    let twice = "SELECT runs.name, metrics.name FROM runs CROSS JOIN metrics WHERE metrics.name = 'train/loss'";
    let ask = json!({ "sql": twice, "project": "demo", "run": "r1" });
    let r = api.request(Method::POST, "/v1/query/sql").header("accept", "application/json").json(&ask);
    let r = api.send(r).await.ok().json();
    assert_eq!(r["columns"], json!(["name", "name_2"]));
    assert_eq!(r["rows"], json!([{ "name": "r1", "name_2": "train/loss" }]));
    // What does not follow the snapshot is named; a snapshot still to come is no snapshot.
    assert_eq!((&r["live_tables"], &r["snapshot"]), (&json!(["runs"]), &detail["snapshot"]));
    let r = sql("SELECT runs.name, reward FROM rollouts CROSS JOIN runs").await;
    assert_eq!(r.headers[headers::LIVE_TABLES], "runs,rollouts");
    assert!(!sql("SELECT name FROM metrics").await.headers.contains_key(headers::LIVE_TABLES));
    let next = detail["snapshot"].as_i64().unwrap() + 1;
    let ask = json!({ "sql": "SELECT name FROM runs", "project": "demo", "run": "r1", "snapshot": next });
    api.post("/v1/query/sql", ask).await.error(400, "Invalid");

    for write in [
        "DROP TABLE runs",
        "INSERT INTO runs VALUES (1)",
        "UPDATE runs SET loss = 0",
        "DELETE FROM runs",
        "CREATE TABLE t (x INT)",
        "COPY runs TO '/tmp/trk-escape.csv'",
        "COPY (SELECT * FROM runs) TO 's3://bucket/x.parquet'",
        "SELECT 1; DROP TABLE runs",
        "SELECT * FROM '/etc/passwd'",
        "SELECT * FROM 'https://example.com/x.csv'",
    ] {
        let message = sql(write).await.error(403, "Forbidden");
        assert!(message.contains("read-only SQL engine"), "{write}: {message}");
    }
    assert!(!std::path::Path::new("/tmp/trk-escape.csv").exists());
    for wrong in ["", "SELEKT 1", "SELECT * FROM", "SELECT nope FROM runs", "SELECT * FROM nope"] {
        sql(wrong).await.error(400, "Invalid");
    }
    api.post("/v1/query/sql", json!({ "sql": "SELECT 1", "project": "nope" })).await.error(404, "NotFound");
    api.post("/v1/query/sql", json!({ "sql": "SELECT 1", "limit": 5 })).await.error(400, "Invalid");
    api.get("/v1/query/sql").await.error(405, "Invalid");
    assert_eq!(api.get(RUN).await.ok().json()["run"]["version"], detail["run"]["version"], "nothing was written");

    // The same facts as a verdict: a NaN, and a layer without gradients.
    let h = api.get(&format!("{RUN}/health")).await.ok().json();
    assert_eq!((&h["verdict"], &h["findings"]), (&json!("anomaly"), &json!(2)));
    assert_eq!(
        (&h["nans"], &h["layers"]),
        (&json!({ "count": 1, "attempts": [1] }), &json!({ "layers": 4, "dead": [2] }))
    );
    assert_eq!((&h["loss"]["frozen"], &h["gaps"], &h["live"]), (&json!(false), &json!([]), &json!(true)));
    // Steps 1000 to 4999 are skipped, then the loss stands still.
    let key = Key { seq: 2, ..key };
    api.frame(RUN, key, &series(ids.metrics[0], 5000..6000, |_| 2.0), &FixedCountsBatch::default()).await.ok();
    let now = api.get(&format!("{RUN}/health")).await.ok().json();
    assert_eq!((&now["loss"]["frozen"], now["gaps"].as_array().unwrap().len()), (&json!(true), 1));
    let gap: [i64; 2] = serde_json::from_value(now["gaps"][0].clone()).unwrap();
    assert!((1000..1010).contains(&gap[0]) && (4990..5000).contains(&gap[1]), "{gap:?}");
    let old = api.get(&format!("{RUN}/health?snapshot={}", h["snapshot"])).await.ok().json();
    assert_eq!((&old["loss"], &old["live"]), (&h["loss"], &json!(false)));
    // So does the run itself, and a snapshot that it has not reached is refused.
    let steps = |d: &Value| d["metrics"].as_array().unwrap().iter().map(|m| m["last"].as_i64()).max().unwrap();
    let then = api.get(&format!("{RUN}?snapshot={}", h["snapshot"])).await.ok().json();
    let now = api.get(RUN).await.ok().json();
    assert_eq!((&then["snapshot"], steps(&then), steps(&now)), (&h["snapshot"], Some(999), Some(5999)));
    api.get(&format!("{RUN}?snapshot=1000000")).await.error(400, "Invalid");
    api.server.stop().await.unwrap();
});

both_modes!(edits_and_the_runs_table, env, {
    let api = env.serve(Options::default()).await;
    let new = |i: usize| json!({ "name": format!("run-{i}"), "group": "g", "tags": ["t"], "config": { "optim": { "learning_rate": i as f64 * 1e-4 } } });
    for i in 0..5 {
        assert_eq!(api.post("/v1/projects/demo/runs", new(i)).await.status, StatusCode::CREATED);
    }
    let again = api.post("/v1/projects/demo/runs", new(3)).await;
    assert_eq!((again.status, again.json()["created"].clone()), (StatusCode::OK, json!(false)));

    let path = |i: usize| format!("/v1/projects/demo/runs/run-{i}");
    let patch = |i: usize, body: Value| api.request(Method::PATCH, &path(i)).json(&body);
    let version = api.get(&path(1)).await.ok().json()["run"]["version"].as_i64().unwrap();
    let edit = json!({ "notes": "n", "summary": { "loss": { "sum": 1.5 }, "x": { "sum": "NaN" } }, "config": { "api_key": "hunter2" } });
    let r = api.send(patch(1, edit.clone()).header("if-match", version.to_string())).await.ok().json();
    assert_eq!(r["version"], version + 1);
    assert_eq!((&r["summary"]["loss"]["sum"], &r["summary"]["x"]["sum"]), (&json!(1.5), &json!("NaN")));
    assert_eq!(r["config"]["api_key"], "[redacted]");
    api.send(patch(1, edit.clone()).header("if-match", version.to_string())).await.error(409, "Conflict");
    api.send(patch(1, edit).header("if-match", "soon")).await.error(400, "Invalid");
    api.send(patch(2, json!({ "state": "finished", "summary": { "loss": { "sum": 0.5 } } }))).await.ok();
    api.send(patch(2, json!({ "state": "failed" }))).await.error(409, "Conflict");
    assert_eq!(api.get(&path(2)).await.ok().json()["run"]["state"], "finished");

    let columns = "/v1/projects/demo/runs/columns";
    let r = api.get(&format!("{columns}?sort=loss:asc&cols=loss,lr,group")).await;
    let t = r.table();
    assert_eq!((r.number(headers::TOTAL), r.number(headers::MATCHED)), (5, 5));
    let names: Vec<_> =
        t.column_by_name("name").unwrap().as_string::<i32>().iter().map(|n| n.unwrap().to_owned()).collect();
    assert_eq!(names[..2], ["run-2", "run-1"], "runs without a value come last");
    let r = api.get(&format!("{columns}?filter=lr%20%3E%202e-4%20state%3Acreated&limit=1&sort=lr:desc")).await;
    assert_eq!((r.number(headers::MATCHED), r.table().num_rows()), (2, 1));
    let next = r.header(headers::NEXT_CURSOR);
    let r = api
        .get(&format!("{columns}?filter=lr%20%3E%202e-4%20state%3Acreated&limit=1&sort=lr:desc&cursor={next}"))
        .await;
    let t = r.table();
    assert_eq!(t.column_by_name("name").unwrap().as_string::<i32>().value(0), "run-3");
    api.get(&format!("{columns}?cursor=junk")).await.error(400, "Invalid");
    api.get(&format!("{columns}?limit=many")).await.error(400, "Invalid");
    assert_eq!(api.get("/v1/projects").await.ok().json()["projects"][0]["runs"], 5);
    api.server.stop().await.unwrap();
});

#[tokio::test(flavor = "multi_thread")]
async fn bad_input_gets_a_clear_answer() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let api = env.serve(Options::default()).await;
    let ids = api.register(1, &["loss"]).await;
    let key = Key { attempt: ids.attempt, writer: ids.writers[0], seq: 1 };
    let good = series(ids.metrics[0], 0..10, |s| s as f64);
    api.frame(RUN, key, &good, &FixedCountsBatch::default()).await.ok();

    let q = |body: Value| api.query(RUN, body);
    for body in [
        json!({}),
        json!([]),
        json!({ "kind": "nope" }),
        json!({ "kind": "bands" }),
        json!({ "kind": "bands", "metric": "loss", "max_buckets": 0 }),
        json!({ "kind": "bands", "metric": "loss", "max_buckets": 1_000_000 }),
        json!({ "kind": "bands", "metric": "loss", "step_range": [5, 5] }),
        json!({ "kind": "bands", "metric": "loss", "steprange": [1, 5] }),
        json!({ "kind": "find" }),
        json!({ "kind": "scan", "metric": "loss", "limit": 5 }),
        json!({ "kind": "bands", "metric": "loss", "snapshot": 1_000_000 }),
        json!({ "kind": "bands", "metric": "loss", "snapshot": -4 }),
    ] {
        q(body).await.error(400, "Invalid");
    }
    q(json!({ "kind": "bands", "metric": "ghost" })).await.error(404, "NotFound");
    q(json!({ "kind": "bands", "metric": 999 })).await.error(404, "NotFound");
    q(json!({ "kind": "scan", "metric": "loss", "view": "execution", "attempt": 77 })).await.error(404, "NotFound");
    // Extremes that must neither overflow nor scan forever.
    for body in [
        json!({ "kind": "bands", "metric": "loss", "step_range": [i64::MIN, i64::MAX] }),
        json!({ "kind": "scan", "metric": "loss", "step_range": [i64::MAX - 1, i64::MAX] }),
        json!({ "kind": "find", "test": { "kind": "above", "value": 1e308 }, "limit": 0 }),
        json!({ "kind": "bands", "metric": "loss", "time_range_ms": [0, i64::MAX], "max_buckets": 1 }),
    ] {
        let r = q(body.clone()).await;
        assert!(r.status == StatusCode::OK || r.status == StatusCode::BAD_REQUEST, "{body}: {} {:?}", r.status, r.body);
    }

    let batches = format!("{RUN}/batches");
    let raw = |kind: &str, body: Vec<u8>| {
        api.send(api.request(Method::POST, &batches).header("content-type", kind).body(body))
    };
    let frame = trk_core::frame::encode(Key { seq: 2, ..key }, &good, &FixedCountsBatch::default()).0;
    for cut in [0, 3, 31, 40, frame.len() - 1] {
        raw("application/vnd.trk.batch.v1", frame[..cut].to_vec()).await.error(400, "Invalid");
    }
    for at in (0..frame.len()).step_by(17) {
        let mut bad = frame.clone();
        bad[at] ^= 0x55;
        let r = raw("application/vnd.trk.batch.v1", bad).await;
        assert!(r.status.is_client_error(), "byte {at}: {}", r.status);
    }
    raw("text/plain", b"{}".to_vec()).await.error(415, "Invalid");
    raw("application/json", b"{".to_vec()).await.error(400, "Invalid");
    raw(trk_core::ipc::STREAM_TYPE, b"ARROW1".to_vec()).await.error(400, "Invalid");
    raw("application/json", vec![b' '; trk_server::MAX_BODY + 1]).await.error(413, "TooLarge");
    // Well within the limit as JSON, but not as the frame it is logged as.
    let routing = api.post(&format!("{RUN}/schemas"), json!({ "type": "routing", "experts": 384 })).await.ok().json();
    let counts = |step| {
        json!({ "metric": "moe/layer_0/expert_counts", "step": step, "schema_id": routing["schema_id"],
                "counts": vec![1; 384] })
    };
    let wide: Vec<Value> = (0..11_000).map(counts).collect();
    let body = json!({ "attempt": key.attempt, "writer": key.writer, "seq": 2, "fixed_counts": wide });
    let body = serde_json::to_vec(&body).unwrap();
    assert!(body.len() < trk_server::MAX_BODY);
    raw("application/json", body).await.error(413, "TooLarge");
    let mut big = ScalarColumns::default();
    big.push(ids.metrics[0], Some(1 << 60), None, None, 1.0);
    api.frame(RUN, Key { seq: 2, ..key }, &big, &FixedCountsBatch::default()).await.error(400, "Invalid");
    for k in [Key { attempt: 99, ..key }, Key { writer: 99, ..key }] {
        api.frame(RUN, Key { seq: 9, ..k }, &good, &FixedCountsBatch::default()).await.error(404, "NotFound");
    }
    api.frame(RUN, Key { seq: -1, ..key }, &good, &FixedCountsBatch::default()).await.error(400, "Invalid");

    for name in ["columns", "", "a/b", "..", "a b"] {
        api.post("/v1/projects/demo/runs", json!({ "name": name })).await.error(400, "Invalid");
    }
    let text = api.request(Method::POST, "/v1/projects/demo/runs").header("content-type", "text/plain").body("{}");
    api.send(text).await.error(415, "Invalid");
    let clash = json!({ "metrics": [{ "name": "loss", "kind": "fixed_counts" }] });
    api.post("/v1/projects/demo/metrics:intern", clash).await.error(400, "Invalid");
    api.post(&format!("{RUN}/schemas"), json!({ "type": "placement", "logical": [0, 0] })).await.error(400, "Invalid");
    api.post(&format!("{RUN}/attempts/x/writers"), json!({ "label": "a" })).await.error(400, "Invalid");
    api.get("/v1/projects/nope/runs/r1").await.error(404, "NotFound");
    api.get("/v1/what").await.error(404, "NotFound");
    api.get("/what").await.error(404, "NotFound");
    api.get(&batches).await.error(405, "Invalid");
    // None of it changed the run.
    let t = q(json!({ "kind": "scan", "metric": "loss" })).await.table();
    assert_eq!(floats(&t, "value"), (0..10).map(f64::from).collect::<Vec<_>>());
    api.server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn equal_queries_are_computed_once() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let api = env.serve(Options::default()).await;
    let ids = api.register(1, &["loss"]).await;
    let key = Key { attempt: ids.attempt, writer: ids.writers[0], seq: 1 };
    api.frame(RUN, key, &series(ids.metrics[0], 0..200_000, |s| s as f64), &FixedCountsBatch::default()).await.ok();
    let ask = json!({ "kind": "bands", "metric": "loss", "max_buckets": 2000 });
    let all = futures::future::join_all((0..64).map(|_| api.query(RUN, ask.clone()))).await;
    assert!(all.iter().all(|r| r.body == all[0].body && r.status == StatusCode::OK));
    let q = api.get("/v1/stats").await.ok().json()["queries"].clone();
    assert_eq!(q["computed"], 1, "{q}");
    assert_eq!(q["joined"].as_u64().unwrap() + q["cached"].as_u64().unwrap(), 63);
    let r = api.query(RUN, ask.clone()).await;
    assert_eq!(r.header(headers::PATH), "cache");

    // Compression is the client's choice; the rows are the same.
    let plain = api.request(Method::POST, &format!("{RUN}/query")).header(headers::COMPRESSION, "none").json(&ask);
    let plain = api.send(plain).await;
    assert_eq!(plain.table(), r.table());
    assert!(plain.body.len() > r.body.len());
    let bad = api.request(Method::POST, &format!("{RUN}/query")).header(headers::COMPRESSION, "gzip").json(&ask);
    api.send(bad).await.error(400, "Invalid");
    api.server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_live_ring_pushes_back_and_recovers() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let mut cfg = env.config();
    cfg.engine.live_ring_bytes = 8 << 20;
    let api = env.serve_with(cfg, Options::default()).await;
    let ids = api.register(1, &["loss"]).await;
    let (mut refused, mut seq, n) = (0, 1, 20_000);
    let start = std::time::Instant::now();
    while seq <= 60 {
        let key = Key { attempt: ids.attempt, writer: ids.writers[0], seq };
        let c = series(ids.metrics[0], (seq - 1) * n..seq * n, |s| s as f64);
        let r = api.frame(RUN, key, &c, &FixedCountsBatch::default()).await;
        if r.status == StatusCode::TOO_MANY_REQUESTS {
            r.error(429, "Busy");
            assert_eq!(r.header("retry-after"), "1");
            refused += 1;
            assert!(start.elapsed().as_secs() < 60, "sealing never made room");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            continue;
        }
        r.ok();
        seq += 1;
    }
    // 1.2 M samples went through 8 MiB, whether or not a request had to wait on this machine.
    eprintln!("{refused} requests were told to wait");
    let t = api.query(RUN, json!({ "kind": "bands", "metric": "loss", "max_buckets": 16 })).await.table();
    assert_eq!(ints::<Int64Type>(&t, "count").iter().sum::<i64>(), 60 * n);
    assert!(api.get("/v1/stats").await.ok().json()["engine"]["seals"].as_u64().unwrap() > 0);
    api.server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_right_callers_get_in() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let open = env.serve(Options::default()).await;
    let with = |api: &Api, headers: &[(&str, &str)]| {
        let request = api.request(Method::GET, "/v1/projects");
        headers.iter().fold(request, |r, (k, v)| r.header(*k, *v))
    };
    open.get("/v1/projects").await.ok();
    // A page on another site: refused by its origin, or by the name it reached us under.
    open.send(with(&open, &[("origin", "https://evil.example")])).await.error(403, "Forbidden");
    open.send(with(&open, &[("host", "evil.example:8080")])).await.error(403, "Forbidden");
    let r = open.send(with(&open, &[("origin", "http://localhost:5173")])).await.ok();
    assert_eq!(r.header("access-control-allow-origin"), "http://localhost:5173");
    assert!(r.header("access-control-expose-headers").contains(headers::SNAPSHOT));
    let preflight = open.request(Method::OPTIONS, &format!("{RUN}/query"));
    let preflight = preflight.header("origin", "http://localhost:5173").header("access-control-request-method", "POST");
    let r = open.send(preflight.header("access-control-request-headers", "content-type")).await.ok();
    assert!(r.header("access-control-allow-headers").contains("content-type"));
    open.server.stop().await.unwrap();

    let token = "a-long-enough-secret";
    let closed = env.serve(Options { token: Some(token.into()), ..Options::default() }).await;
    let r = closed.get("/v1/projects").await;
    r.error(401, "Unauthorized");
    assert_eq!(r.header("www-authenticate"), "Bearer");
    closed.send(with(&closed, &[("authorization", "Bearer wrong")])).await.error(401, "Unauthorized");
    closed.send(with(&closed, &[("authorization", &format!("Bearer {token}"))])).await.ok();
    closed.send(closed.request(Method::GET, "/v1/projects").basic_auth("api", Some(token))).await.ok();
    closed.get("/livez").await.ok();
    #[cfg(feature = "compat")]
    closed.post("/graphql", json!({ "query": "{ viewer { id } }" })).await.error(401, "Unauthorized");
    #[cfg(not(feature = "compat"))]
    for path in ["/graphql", "/files/local/demo/run/file_stream", "/sdk/otel/events"] {
        closed.post(path, json!({})).await.error(404, "NotFound");
    }
    closed.server.stop().await.unwrap();

    let options = |listen: &str, token: Option<&str>| Options {
        listen: listen.parse().unwrap(),
        token: token.map(Into::into),
        ..Options::default()
    };
    assert!(trk_server::start(env.config(), options("0.0.0.0:0", None)).await.is_err(), "public without a token");
    assert!(trk_server::start(env.config(), options("127.0.0.1:0", Some("short"))).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn serves_the_web_ui_next_to_the_api() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let web = env.dir.path().join("web");
    std::fs::create_dir(&web).unwrap();
    let options = Options { web_dir: Some(web.clone()), ..Options::default() };
    assert!(trk_server::start(env.config(), options.clone()).await.is_err(), "no index.html");
    std::fs::write(web.join("index.html"), "<p>trk</p>").unwrap();
    std::fs::write(web.join("app.wasm"), "\0asm").unwrap();
    let api = env.serve(options).await;
    assert_eq!(api.get("/").await.ok().body, "<p>trk</p>");
    let wasm = api.get("/app.wasm").await.ok();
    assert_eq!(wasm.header("content-type"), "application/wasm");
    assert_eq!(wasm.header("cross-origin-embedder-policy"), "require-corp", "the page gets a fine clock");
    assert_eq!(api.get("/east/runs/marin-535b-hero").await.ok().body, "<p>trk</p>", "the page routes itself");
    api.get("/v1/typo").await.error(404, "NotFound");
    let r = api.get("/../../etc/passwd").await;
    assert_eq!(r.body, "<p>trk</p>");
    api.server.stop().await.unwrap();
}

both_modes!(profiles_and_rollouts_go_in_and_come_out, env, {
    let api = env.serve(Options::default()).await;
    api.register(1, &["loss"]).await;
    let ms = 1_000_000;
    let rank = |rank: i64| {
        let comm = if rank == 1 { 30 } else { 10 };
        json!({ "rank": rank, "node": "node-00", "temp_c": 60 + 23 * (rank == 1) as i64, "spans": [
            { "name": "step_40", "category": "ckpt", "start_ns": 0, "dur_ns": (comm + 21) * ms },
            { "name": "gemm", "start_ns": 0, "dur_ns": 20 * ms, "parent": 0, "track": "stream 7" },
            { "name": "all_to_all", "category": "comm", "start_ns": 20 * ms, "dur_ns": comm * ms, "parent": 0, "track": "stream 13" }
        ] })
    };
    let up = json!({ "step": 40, "ranks": (0..3).map(rank).collect::<Vec<_>>() });
    // A profile may be larger than any other request.
    let send = async |path: &str, size: usize| {
        let mut body = up.to_string().into_bytes();
        body.resize(size.max(body.len()), b' ');
        let r = api.request(Method::POST, &format!("{RUN}/{path}")).header("content-type", "application/json");
        api.send(r.body(body)).await
    };
    send("query", trk_server::MAX_BODY + 1).await.error(413, "TooLarge");
    send("traces", trk_server::MAX_UPLOAD + 1).await.error(413, "TooLarge");
    let made = send("traces", trk_server::MAX_BODY + 1).await.ok().json();
    assert_eq!((&made["ranks"], &made["spans"], &made["run"]), (&3.into(), &9.into(), &"r1".into()));
    let get = async |tail: &str| api.get(&format!("{RUN}{tail}")).await;

    let list = get("/traces").await.ok();
    assert_eq!(list.json()[0]["step"], 40);
    let r = get("/traces/summary?step=40").await.ok();
    assert!(r.number(headers::SERVER_US) >= 0);
    let s = r.json();
    assert_eq!((&s["p50_ms"], &s["p99_ms"], &s["straggler_rank"]), (&31.0.into(), &51.0.into(), &1.into()));
    let slow = &s["ranks"][1];
    for (name, want) in [
        ("compute_ms", 20.0),
        ("nccl_comm_ms", 30.0),
        ("h2d_ms", 0.0),
        ("ckpt_idle_ms", 1.0),
        ("total_ms", 51.0),
        ("elapsed_ms", 51.0),
    ] {
        assert_eq!(slow[name], want, "{name} in {slow}");
    }
    assert_eq!((&s["ranked_by"], &list.json()[0]["ranked_by"]), (&"elapsed".into(), &"elapsed".into()));
    assert_eq!((&slow["label"], &slow["temp_c"], &slow["node"]), (&"gpu_01".into(), &83.0.into(), &"node-00".into()));

    let f = get("/traces/flame?step=40&target=1&ref=median").await.ok().json();
    let node = &f["nodes"][2];
    for (name, want) in [
        ("name", json!("all_to_all")),
        ("category", json!("comm")),
        ("parent_id", json!(0)),
        ("id", json!(2)),
        ("depth", json!(1)),
        ("target_ms", json!(30.0)),
        ("ref_ms", json!(10.0)),
        ("delta_ms", json!(20.0)),
        ("delta_pct", json!(200.0)),
        ("start_frac", json!(20.0 / 51.0)),
        ("width_frac", json!(30.0 / 51.0)),
    ] {
        assert_eq!(node[name], want, "{name} in {node}");
    }
    assert_eq!(
        (&f["target"], &f["ref"], &f["top"][0]["name"]),
        (&"gpu_01".into(), &"median".into(), &"all_to_all".into())
    );
    assert_eq!(get("/traces/flame?target=slowest&ref=gpu:0").await.ok().json()["delta_ms"], 20.0);

    let r = get("/traces/perfetto?step=40&rank=1").await.ok();
    assert_eq!(r.header("content-disposition"), "attachment; filename=\"r1-step40-gpu01.perfetto.json\"");
    assert_eq!(r.header("content-type"), "application/json");
    let events = r.json()["traceEvents"].as_array().unwrap().clone();
    let spans: Vec<_> = events.iter().filter(|e| e["ph"] == "X").collect();
    assert_eq!((spans.len(), &spans[2]["ts"], &spans[2]["dur"]), (3, &20_000.0.into(), &30_000.0.into()));

    // The page that hands it on is the only one that is not isolated, and names the origin it trusts.
    let page = api.get("/perfetto?project=demo&run=r1&step=40&rank=1").await.ok();
    assert_eq!(page.header("cross-origin-opener-policy"), "unsafe-none");
    assert!(page.header("content-security-policy").contains("frame-src https://ui.perfetto.dev;"));
    assert!(String::from_utf8_lossy(&page.body).contains("const PERFETTO = \"https://ui.perfetto.dev\";"));
    assert_eq!(get("/traces").await.header("cross-origin-opener-policy"), "same-origin");

    for (tail, status) in [
        ("/traces/summary?step=41", 404),
        ("/traces/flame?target=9", 404),
        ("/traces/flame?target=fastest", 400),
        ("/traces/perfetto?rank=median", 400),
        ("/traces/summary?step=x", 400),
        ("/rollouts?status=odd", 400),
    ] {
        assert_eq!(get(tail).await.status, status, "{tail}");
    }
    let bad = json!({ "step": 41, "ranks": [{ "rank": 0, "spans": [] }] });
    assert_eq!(api.post(&format!("{RUN}/traces"), bad).await.status, 400);

    // A run without rollouts says so with an empty page.
    let none = get("/rollouts").await.ok().json();
    assert_eq!((&none["step"], &none["episodes"]), (&Value::Null, &json!([])));
    let ep = |id: i64, reward: f64, text: &str| {
        json!({ "episode_id": id, "prompt": "2+2?", "env_id": "math", "completion": text, "reward": reward, "tokens": 4,
                "verifier": if reward > 0.0 { "ok" } else { "boxed_parse" }, "verifier_output": "exit" })
    };
    let good = json!({ "step": 10, "max_tokens": 64, "episodes": [ep(1, 1.0, "\\boxed{4}")] });
    let loops = "wait let me check ".repeat(14);
    let bad = json!({ "step": 20, "max_tokens": 64, "episodes": [ep(2, 0.0, "it is 4"), ep(3, 0.0, &loops)] });
    for up in [good, bad] {
        api.post(&format!("{RUN}/rollouts"), up).await.ok();
    }
    let page = get("/rollouts?step=20&status=fail").await.ok().json();
    assert_eq!((&page["matched"], &page["total"]["fail"], &page["steps"]), (&2.into(), &2.into(), &json!([10, 20])));
    let e = &page["episodes"][1];
    assert_eq!((&e["repeats"][0]["count"], &e["prompt"], &e["status"]), (&14.into(), &"2+2?".into(), &"fail".into()));
    let h = get("/rollouts/healthy?step=20&ep=2").await.ok().json();
    assert_eq!(
        (&h["matched_by"], &h["episode"]["episode_id"], &h["episode"]["step"]),
        (&"prompt_hash".into(), &1.into(), &10.into())
    );
    let r = get("/rollouts/export.parquet?step=20&ids=3").await.ok();
    assert_eq!(r.header("content-disposition"), "attachment; filename=\"r1-rollouts-step20-selection.parquet\"");
    assert_eq!((&r.body[..4], &r.body[r.body.len() - 4..]), (&b"PAR1"[..], &b"PAR1"[..]));
    let q =
        json!({ "sql": "SELECT step, count(*) n FROM rollouts GROUP BY 1 ORDER BY 1", "project": "demo", "run": "r1" });
    let rows = api.http.post(format!("{}/v1/query/sql", api.base)).header("accept", "application/json").json(&q);
    let rows: Value = rows.send().await.unwrap().json().await.unwrap();
    assert_eq!(rows["rows"], json!([{ "step": 10, "n": 1 }, { "step": 20, "n": 2 }]));

    // The run says which steps have more to show, and the project which runs do.
    let run = get("").await.ok().json();
    assert_eq!((&run["traces"][0]["step"], &run["rollouts"][1]["fail"]), (&40.into(), &2.into()));
    let list = api.get("/v1/projects/demo/tables").await.ok().json();
    assert_eq!(
        list,
        json!({ "traces": [{ "run": "r1", "steps": [40] }], "rollouts": [{ "run": "r1", "steps": [10, 20] }] })
    );
    assert_eq!(api.get("/v1/projects/nope/tables").await.status, 404);

    // Cross-step and cross-run flame diffing.
    let fast_step = json!({
        "step": 20,
        "ranks": [{
            "rank": 0, "node": "node-00",
            "spans": [
                { "name": "step", "category": "ckpt", "start_ns": 0, "dur_ns": 26_000_000 },
                { "name": "gemm", "category": "compute", "start_ns": 0, "dur_ns": 20_000_000, "parent": 0 },
                { "name": "all_to_all", "category": "comm", "start_ns": 20_000_000, "dur_ns": 5_000_000, "parent": 0 },
            ]
        }]
    });
    api.post(&format!("{RUN}/traces"), fast_step).await.ok();
    let cross = get("/traces/flame?step=40&target=1&ref=0&ref_step=20").await.ok().json();
    assert_eq!((&cross["step"], &cross["ref_step"], &cross["ref"]), (&json!(40), &json!(20), &json!("gpu_00@step_20")));
    assert_eq!(cross["delta_ms"], 25.0);
    assert_eq!(cross["top"][0]["name"], "all_to_all");
    assert_eq!(cross["top"][0]["delta_ms"], 25.0);

    // Cross-run diff against a second run in the same project.
    api.post("/v1/projects/demo/runs", json!({ "name": "r2" })).await.ok();
    let r2_trace = json!({
        "step": 10,
        "ranks": [{
            "rank": 0, "node": "node-00",
            "spans": [
                { "name": "step", "category": "ckpt", "start_ns": 0, "dur_ns": 21_000_000 },
                { "name": "gemm", "category": "compute", "start_ns": 0, "dur_ns": 20_000_000, "parent": 0 },
            ]
        }]
    });
    api.post("/v1/projects/demo/runs/r2/traces", r2_trace).await.ok();
    let cross_run = get("/traces/flame?step=40&target=1&ref=0&ref_run=r2&ref_step=10").await.ok().json();
    assert_eq!(
        (&cross_run["ref_run"], &cross_run["ref_step"], &cross_run["ref"]),
        (&json!("r2"), &json!(10), &json!("gpu_00@r2@step_10"))
    );
    assert_eq!(cross_run["delta_ms"], 30.0);
});

/// An upload that stalls while the server stops is cut off, and the caller hears of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_that_cuts_off_a_request_says_so() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let api = env.serve(Options::default()).await;
    let ids = api.register(1, &["loss"]).await;
    let points = json!({ "attempt": ids.attempt, "writer": ids.writers[0], "seq": 1,
        "points": [{ "metric": "loss", "step": 1, "value": 1.0 }] })
    .to_string();
    let mut tcp = tokio::net::TcpStream::connect(api.server.addr).await.unwrap();
    let head = format!(
        "POST {RUN}/batches HTTP/1.1\r\nHost: localhost\r\nExpect: 100-continue\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n",
        points.len()
    );
    tcp.write_all(head.as_bytes()).await.unwrap();
    let mut accepted = [0; 25];
    tcp.read_exact(&mut accepted).await.unwrap();
    assert_eq!(&accepted, b"HTTP/1.1 100 Continue\r\n\r\n");

    let stopped = api.server.stop().await;
    assert!(matches!(stopped, Err(trk_core::Error::Unavailable(_))), "{stopped:?}");
    // Even so the directory is free, and the rest of the upload changes nothing.
    let store = trk_store::Store::open(env.config()).await.unwrap();
    let run = store.run("demo", "r1").await.unwrap().id;
    let head = store.metrics.head(run).await.unwrap();
    let _ = tcp.write_all(points.as_bytes()).await;
    let mut late = vec![];
    let _ = tcp.read_to_end(&mut late).await;
    assert!(late.is_empty(), "{}", String::from_utf8_lossy(&late));
    assert_eq!(store.metrics.head(run).await.unwrap(), head);
    store.close().await.unwrap();
}

both_modes!(no_cache_recomputes_every_query, env, {
    let mut cfg = env.config();
    cfg.cache = false;
    let api = env.serve_with(cfg, Options::default()).await;

    let ids = api.register(1, &["loss"]).await;
    let c = series(ids.metrics[0], 0..200, |s| 2.0 - s as f64 * 0.001);
    let key = Key { attempt: ids.attempt, writer: ids.writers[0], seq: 1 };
    api.frame(RUN, key, &c, &FixedCountsBatch::default()).await.ok();
    api.post(&format!("{RUN}/seal"), json!({})).await.ok();

    let req = json!({ "kind": "bands", "metric": "loss", "max_buckets": 16 });
    let r1 = api.query(RUN, req.clone()).await;
    assert_ne!(r1.header(headers::PATH), "cache");
    let r2 = api.query(RUN, req).await;
    assert_ne!(r2.header(headers::PATH), "cache");

    // Repeated run-detail requests re-list metrics when the contents cache is disabled.
    api.get(RUN).await.ok();
    let listed_after_first = api.server.store.listed.load(std::sync::atomic::Ordering::Relaxed);
    api.get(RUN).await.ok();
    assert!(
        api.server.store.listed.load(std::sync::atomic::Ordering::Relaxed) > listed_after_first,
        "contents cache should not retain entries when cache=false"
    );

    // Repeated SQL queries against run tables also recompute instead of hitting the SQL table cache.
    let sql_req = json!({ "project": "demo", "run": "r1", "sql": "SELECT name FROM metrics" });
    api.post("/v1/query/sql", sql_req.clone()).await.ok();
    let listed_after_sql = api.server.store.listed.load(std::sync::atomic::Ordering::Relaxed);
    api.post("/v1/query/sql", sql_req).await.ok();
    assert!(
        api.server.store.listed.load(std::sync::atomic::Ordering::Relaxed) > listed_after_sql,
        "SQL table cache should not retain entries when cache=false"
    );

    let stats = api.get("/v1/stats").await.ok().json();
    assert_eq!(stats["queries"]["cached"], 0);
    assert_eq!(stats["queries"]["cache_bytes"], 0);
    assert_eq!(stats["engine"]["tile_cache_bytes"], 0);
    assert!(stats["queries"]["computed"].as_u64().unwrap() >= 2);
});

both_modes!(console_logs_redaction_idempotency_filter_and_tail, env, {
    let api = env.serve(Options::default()).await;
    let ids = api.register(1, &["loss"]).await;
    let logs_url = format!("{RUN}/logs");

    let chunk0 = json!({
        "attempt": ids.attempt,
        "writer": ids.writers[0],
        "writer_label": "rank-0",
        "chunk_seq": 0,
        "stream": "stdout",
        "lines": [
            "step=0 loss=2.50",
            "connecting with Authorization: Bearer sk-secret-1234567890abcdef"
        ]
    });
    let r0 = api.post(&logs_url, chunk0.clone()).await.ok().json();
    assert_eq!(r0["duplicate"], false);
    assert_eq!(r0["lines"], 2);

    // Exact retry is idempotent.
    let r0_dup = api.post(&logs_url, chunk0).await.ok().json();
    assert_eq!(r0_dup["duplicate"], true);

    // Different content at the same (attempt, writer, stream, chunk_seq) is a 409 Conflict.
    let conflict = api
        .post(
            &logs_url,
            json!({
                "attempt": ids.attempt,
                "writer": ids.writers[0],
                "chunk_seq": 0,
                "stream": "stdout",
                "lines": ["mutated content"]
            }),
        )
        .await;
    assert_eq!(conflict.status, StatusCode::CONFLICT);

    // Stderr chunk on seq 0 (separate stream namespace).
    api.post(
        &logs_url,
        json!({
            "attempt": ids.attempt,
            "writer": ids.writers[0],
            "writer_label": "rank-0",
            "chunk_seq": 0,
            "stream": "stderr",
            "lines": ["WARNING: thermal slowdown detected"]
        }),
    )
    .await
    .ok();

    let all = api.get(&logs_url).await.ok().json();
    assert_eq!(all["total_lines"], 3);
    let lines = all["lines"].as_array().unwrap();
    assert_eq!(lines.len(), 3);
    assert!(lines.iter().all(|l| !l["text"].as_str().unwrap().contains("sk-secret-1234567890abcdef")));
    assert!(lines.iter().any(|l| l["text"].as_str().unwrap().contains("[redacted]")));

    let only_err = api.get(&format!("{logs_url}?stream=stderr")).await.ok().json();
    assert_eq!(only_err["lines"].as_array().unwrap().len(), 1);
    assert!(only_err["lines"][0]["text"].as_str().unwrap().contains("thermal slowdown"));

    let filtered = api.get(&format!("{logs_url}?q=THERMAL")).await.ok().json();
    assert_eq!(filtered["lines"].as_array().unwrap().len(), 1);

    let tailed = api.get(&format!("{logs_url}?tail=1")).await.ok().json();
    assert_eq!(tailed["lines"].as_array().unwrap().len(), 1);
    assert_eq!(tailed["truncated"], true);

    // Uneven stdout/stderr sequences + cursor polling + writer_label resolution.
    let detail = api.get(RUN).await.ok().json();
    let writer_lbl = detail["writers"][0]["label"].as_str().unwrap().to_owned();
    for s in 1..=5i64 {
        api.post(
            &logs_url,
            json!({
                "attempt": ids.attempt,
                "writer": ids.writers[0],
                "chunk_seq": s,
                "stream": "stdout",
                "lines": [format!("stdout chunk {s}")]
            }),
        )
        .await
        .ok();
    }
    let page1 = api.get(&logs_url).await.ok().json();
    let cursor1 = page1["next_seq"].as_i64().unwrap();
    // Polling with no new chunks echoes the cursor so pollers never restart from 0.
    let empty_poll = api.get(&format!("{logs_url}?after_seq={cursor1}")).await.ok().json();
    assert!(empty_poll["lines"].as_array().unwrap().is_empty());
    assert_eq!(empty_poll["next_seq"], cursor1);

    // Unknown writer_label is rejected when writers are registered.
    let unknown_w =
        api.post(&logs_url, json!({ "writer_label": "no-such-rank", "chunk_seq": 0, "lines": ["hi"] })).await;
    assert_eq!(unknown_w.status, StatusCode::NOT_FOUND);

    // Late stderr traceback at chunk_seq=1 (lower than stdout's 5) still surfaces at tail=2 and after_seq!
    api.post(
        &logs_url,
        json!({
            "attempt": ids.attempt,
            "writer_label": writer_lbl,
            "chunk_seq": 1,
            "stream": "stderr",
            "lines": ["Traceback: CUDA OOM\nsecond embedded line"]
        }),
    )
    .await
    .ok();
    let polled = api.get(&format!("{logs_url}?after_seq={cursor1}")).await.ok().json();
    let polled_lines = polled["lines"].as_array().unwrap();
    assert_eq!(polled_lines.len(), 2, "embedded newline must normalize into 2 lines: {polled}");
    assert_eq!(polled_lines[0]["text"], "Traceback: CUDA OOM");
    assert_eq!(polled_lines[1]["text"], "second embedded line");
    let last_tail = api.get(&format!("{logs_url}?tail=2")).await.ok().json();
    assert_eq!(last_tail["lines"][0]["text"], "Traceback: CUDA OOM");
    assert_eq!(last_tail["lines"][1]["text"], "second embedded line");
});

both_modes!(cooperative_stop_sets_flag_heartbeat_and_event, env, {
    let api = env.serve(Options::default()).await;
    let ids = api.register(1, &["loss"]).await;

    let hb_before = api.post(&format!("{RUN}/heartbeat"), json!({ "writer": ids.writers[0] })).await.ok().json();
    assert_eq!(hb_before["stop_requested"], false);

    let stopped = api
        .post(
            &format!("{RUN}/stop"),
            json!({ "reason": "early stop by operator token=ghp_1234567890abcdefghijklmnopqrstuv" }),
        )
        .await
        .ok()
        .json();
    assert_eq!(stopped["stop_requested"], true);

    let detail = api.get(RUN).await.ok().json();
    assert_eq!(detail["run"]["stop_requested"], true);

    let hb_after = api.post(&format!("{RUN}/heartbeat"), json!({ "writer": ids.writers[0] })).await.ok().json();
    assert_eq!(hb_after["stop_requested"], true);

    let events = api.get(&format!("{RUN}/events")).await.ok().json();
    let stop_ev =
        events.as_array().unwrap().iter().find(|e| e["kind"] == "stop_requested").expect("stop_requested event");
    let reason = stop_ev["detail"]["reason"].as_str().unwrap();
    assert!(!reason.contains("ghp_1234567890abcdefghijklmnopqrstuv"), "{reason}");
    assert!(reason.contains("[redacted]"), "{reason}");

    // Starting a new attempt clears `stop_requested` so resumed runs are not immediately killed.
    api.post(&format!("{RUN}/attempts"), json!({ "client_attempt_token": "resumed-attempt" })).await.ok();
    let hb_resumed = api.post(&format!("{RUN}/heartbeat"), json!({ "writer": ids.writers[0] })).await.ok().json();
    assert_eq!(hb_resumed["stop_requested"], false);

    // Stopping a finished run is rejected with 409 Conflict.
    api.send(api.request(Method::PATCH, RUN).json(&json!({ "state": "finished" }))).await.ok();
    let stop_done = api.post(&format!("{RUN}/stop"), json!({})).await;
    assert_eq!(stop_done.status, StatusCode::CONFLICT);
    api.server.stop().await.unwrap();
});

both_modes!(content_addressed_blobs_and_artifacts_dag, env, {
    let api = env.serve(Options::default()).await;
    api.register(1, &["loss"]).await;
    api.post("/v1/projects/demo/runs", json!({ "name": "eval-run" })).await.ok();

    let payload = b"weights-v1-binary-payload-0123456789".to_vec();
    let digest = blake3::hash(&payload).to_hex().to_string();
    let presign = api
        .post(
            "/v1/projects/demo/blobs/presign",
            json!({ "blake3": digest, "size": payload.len(), "content_type": "application/octet-stream" }),
        )
        .await
        .ok()
        .json();
    assert_eq!(presign["exists"], false);
    assert_eq!(presign["method"], "PUT");
    let upload_url = presign["upload_url"].as_str().unwrap().to_owned();
    let token = presign["token"].as_str().unwrap().to_owned();

    // Bad uploads fail without writing.
    api.send(api.http.put(&upload_url).body(b"short".to_vec())).await.error(400, "Invalid");
    let mut wrong = payload.clone();
    wrong[0] ^= 0xff;
    api.send(api.http.put(&upload_url).body(wrong)).await.error(400, "Invalid");
    let bad_url = upload_url.replace(&token, "tampered.token");
    api.send(api.http.put(&bad_url).body(payload.clone())).await.error(403, "Forbidden");

    // Valid upload succeeds, re-presign deduplicates and pins pending_refs.
    let up = api.send(api.http.put(&upload_url).body(payload.clone())).await.ok().json();
    assert_eq!((&up["blake3"], &up["stored"]), (&json!(digest), &json!(true)));

    let again = api
        .post("/v1/projects/demo/blobs/presign", json!({ "blake3": digest, "size": payload.len() }))
        .await
        .ok()
        .json();
    assert_eq!((&again["exists"], &again["upload_url"]), (&json!(true), &Value::Null));

    // Download returns exact bytes + immutable caching + sandbox/nosniff headers.
    let dl = api.get(&format!("/v1/projects/demo/blobs/{digest}")).await.ok();
    assert_eq!(dl.body.as_ref(), payload.as_slice());
    assert_eq!(dl.header("etag"), format!("\"{digest}\""));
    assert!(dl.header("cache-control").contains("immutable"));
    assert!(dl.header("cache-control").contains("private"));
    assert_eq!(dl.header("x-content-type-options"), "nosniff");
    assert!(dl.header("content-security-policy").contains("sandbox"));

    // Org-scoping: a project in another org cannot download or presign-hit `local`'s blob.
    api.server.store.runs.ensure_project("other-org", "other-proj").await.unwrap();
    api.get(&format!("/v1/projects/other-proj/blobs/{digest}")).await.error(404, "NotFound");
    let other_presign = api
        .post("/v1/projects/other-proj/blobs/presign", json!({ "blake3": digest, "size": payload.len() }))
        .await
        .ok()
        .json();
    assert_eq!(other_presign["exists"], false);

    // Pinned blob is protected from GC (`pending_until_ms` in future -> live_bytes > 0, 0 retired/orphans).
    let gc = api.server.store.garbage(std::time::Duration::ZERO).await.unwrap();
    assert_eq!((gc.retired.len(), gc.orphans.len()), (0, 0));
    assert!(gc.live_bytes >= payload.len() as u64);

    // Referencing an un-uploaded blob fails.
    let missing_blob = "f".repeat(64);
    api.post(
        "/v1/projects/demo/artifacts",
        json!({
            "name": "ckpt",
            "kind": "checkpoint",
            "files": [{ "path": "model.bin", "blake3": missing_blob, "size": 10 }]
        }),
    )
    .await
    .error(404, "NotFound");

    // Reserved version-like aliases and duplicate file paths are rejected.
    api.post(
        "/v1/projects/demo/artifacts",
        json!({
            "name": "ckpt",
            "kind": "checkpoint",
            "files": [{ "path": "weights.bin", "blake3": digest, "size": payload.len() }],
            "aliases": ["v0"]
        }),
    )
    .await
    .error(400, "Invalid");
    api.post(
        "/v1/projects/demo/artifacts",
        json!({
            "name": "ckpt",
            "kind": "checkpoint",
            "files": [
                { "path": "weights.bin", "blake3": digest, "size": payload.len() },
                { "path": "weights.bin", "blake3": digest, "size": payload.len() }
            ]
        }),
    )
    .await
    .error(400, "Invalid");

    // Create v1 with producer run, files, and aliases (`latest` auto-set + `best`).
    let v1 = api
        .post(
            "/v1/projects/demo/artifacts",
            json!({
                "name": "ckpt",
                "kind": "checkpoint",
                "description": "step 100 checkpoint",
                "metadata": { "val_loss": 1.25, "api_key": "secret-123" },
                "files": [{ "path": "weights.bin", "blake3": digest, "size": payload.len() }],
                "producer_run": "r1",
                "producer_step": 100,
                "aliases": ["best"]
            }),
        )
        .await;
    assert_eq!(v1.status, StatusCode::CREATED);
    let v1 = v1.json();
    assert_eq!((&v1["version_label"], &v1["producer_run_name"]), (&json!("v1"), &json!("r1")));
    assert_eq!(v1["version"]["metadata"]["api_key"], "[redacted]");
    let v1_aliases: Vec<&str> = v1["aliases"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    assert!(v1_aliases.contains(&"latest") && v1_aliases.contains(&"best"), "{v1_aliases:?}");

    // Create v2: `latest` moves to v2 while `best` remains on v1.
    let v2 = api
        .post(
            "/v1/projects/demo/artifacts",
            json!({
                "name": "ckpt",
                "kind": "checkpoint",
                "files": [{ "path": "weights.bin", "blake3": digest, "size": payload.len() }],
                "producer_run": "r1",
                "producer_step": 200
            }),
        )
        .await
        .ok()
        .json();
    assert_eq!(v2["version_label"], "v2");
    assert_eq!(api.get("/v1/projects/demo/artifacts/ckpt/latest").await.ok().json()["version_label"], "v2");
    assert_eq!(api.get("/v1/projects/demo/artifacts/ckpt/best").await.ok().json()["version_label"], "v1");

    // Patch v2: move `best` alias, record consumer run DAG edge, verify committed files are immutable.
    let patch_url = "/v1/projects/demo/artifacts/ckpt/v2";
    api.send(api.request(Method::PATCH, patch_url).json(&json!({ "files": [] }))).await.error(409, "Conflict");
    let patched = api
        .send(
            api.request(Method::PATCH, patch_url)
                .json(&json!({ "aliases_add": ["best"], "used_by_runs": ["eval-run"] })),
        )
        .await
        .ok()
        .json();
    assert_eq!(api.get("/v1/projects/demo/artifacts/ckpt/best").await.ok().json()["version_label"], "v2");
    let edges = patched["edges"].as_array().unwrap();
    assert!(edges.iter().any(|e| e["run_name"] == "r1" && e["direction"] == "logged"), "{edges:?}");
    assert!(edges.iter().any(|e| e["run_name"] == "eval-run" && e["direction"] == "used"), "{edges:?}");

    let list = api.get("/v1/projects/demo/artifacts").await.ok().json();
    assert_eq!((&list[0]["artifact"]["name"], &list[0]["version_count"]), (&json!("ckpt"), &json!(2)));

    // Pending -> committed lifecycle via PATCH enforces blob existence/size and updates manifest digest.
    let pending_v =
        api.post("/v1/projects/demo/artifacts", json!({ "name": "staged", "state": "pending" })).await.ok().json();
    let empty_digest = pending_v["version"]["digest_blake3"].as_str().unwrap().to_owned();
    api.send(api.request(Method::PATCH, "/v1/projects/demo/artifacts/staged/v1").json(&json!({
        "files": [{ "path": "missing.bin", "blake3": missing_blob, "size": 10 }],
        "state": "committed"
    })))
    .await
    .error(404, "NotFound");
    api.send(api.request(Method::PATCH, "/v1/projects/demo/artifacts/staged/v1").json(&json!({
        "files": [{ "path": "weights.bin", "blake3": digest, "size": payload.len() + 1 }],
        "state": "committed"
    })))
    .await
    .error(409, "Conflict");
    let committed_v = api
        .send(api.request(Method::PATCH, "/v1/projects/demo/artifacts/staged/v1").json(&json!({
            "files": [{ "path": "weights.bin", "blake3": digest, "size": payload.len() }],
            "state": "committed"
        })))
        .await
        .ok()
        .json();
    assert_eq!(committed_v["version"]["state"], "committed");
    assert_ne!(committed_v["version"]["digest_blake3"], empty_digest);

    // Survives server restart.
    api.server.stop().await.unwrap();
    let api = env.serve(Options::default()).await;
    assert_eq!(api.get(&format!("/v1/projects/demo/blobs/{digest}")).await.ok().body.as_ref(), payload.as_slice());
    let persisted = api.get("/v1/projects/demo/artifacts/ckpt/best").await.ok().json();
    assert_eq!((&persisted["version_label"], persisted["edges"].as_array().unwrap().len()), (&json!("v2"), 2));
    api.server.stop().await.unwrap();
});

#[tokio::test(flavor = "multi_thread")]
async fn signed_blob_upload_works_with_token_auth_enabled() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let token = "a-long-enough-secret";
    let api = env.serve(Options { token: Some(token.into()), ..Options::default() }).await;
    let payload = b"authenticated-blob".to_vec();
    let digest = blake3::hash(&payload).to_hex().to_string();

    // Presign requires bearer auth.
    api.post("/v1/projects/demo/blobs/presign", json!({ "blake3": digest, "size": payload.len() }))
        .await
        .error(401, "Unauthorized");
    let presign = api
        .send(
            api.request(Method::POST, "/v1/projects/demo/blobs/presign")
                .bearer_auth(token)
                .json(&json!({ "blake3": digest, "size": payload.len() })),
        )
        .await
        .ok()
        .json();
    let upload_url = presign["upload_url"].as_str().unwrap();
    // Presigned PUT works using its signed capability token (no Bearer header needed), while forged tokens fail.
    api.send(api.http.put(upload_url).body(payload.clone())).await.ok();
    api.send(api.http.put(format!("{}/v1/blobs/upload/forged.sig", api.base)).body(payload.clone()))
        .await
        .error(403, "Forbidden");

    // Download requires bearer auth.
    api.get(&format!("/v1/projects/demo/blobs/{digest}")).await.error(401, "Unauthorized");
    let dl =
        api.send(api.request(Method::GET, &format!("/v1/projects/demo/blobs/{digest}")).bearer_auth(token)).await.ok();
    assert_eq!(dl.body.as_ref(), payload.as_slice());
    api.server.stop().await.unwrap();
}

both_modes!(general_table_and_trace_query_endpoints, env, {
    let api = env.serve(Options::default()).await;
    api.register(1, &["loss"]).await;

    // Upload a custom typed table via JSON.
    let upload = json!({
        "step": 50,
        "columns": ["id", "prompt", "score", "passed"],
        "rows": [
            [1, "add 2+2", 0.9, true],
            [2, "sort list", 0.2, false],
            [3, "add 3+3", 0.8, true],
            [4, "parse json", 0.5, false]
        ]
    });
    let info = api.post(&format!("{RUN}/tables/evals"), upload).await.ok().json();
    assert_eq!((&info["name"], &info["latest_rows"]), (&json!("evals"), &json!(4)));

    // Duplicate column names and `status` filter on a table without `status` are rejected cleanly.
    api.post(&format!("{RUN}/tables/bad"), json!({ "step": 1, "columns": ["x", "x"], "rows": [[1, 2]] }))
        .await
        .error(400, "Invalid");
    api.post(&format!("{RUN}/tables/evals/query"), json!({ "status": "fail" })).await.error(400, "Invalid");

    // 64-bit integer precision above 2^53 is preserved during filtering & sorting.
    let big_a = i64::MAX - 2;
    let big_b = i64::MAX - 1;
    api.post(&format!("{RUN}/tables/ids64"), json!({ "step": 1, "columns": ["k"], "rows": [[big_b], [big_a]] }))
        .await
        .ok();
    let sorted64 = api.post(&format!("{RUN}/tables/ids64/query"), json!({ "sort": "k:asc" })).await.table();
    assert_eq!(ints::<Int64Type>(&sorted64, "k"), [big_a, big_b]);

    // Upload rollouts too so we can query both `rollouts` and custom tables uniformly.
    let rollouts = json!({
        "step": 50,
        "max_tokens": 64,
        "episodes": [
            { "episode_id": 10, "prompt": "2+2?", "env_id": "math", "completion": "4", "reward": 1.0, "tokens": 4, "verifier": "ok" },
            { "episode_id": 11, "prompt": "3+3?", "env_id": "math", "completion": "5", "reward": 0.0, "tokens": 6, "verifier": "wrong" }
        ]
    });
    api.post(&format!("{RUN}/rollouts"), rollouts).await.ok();

    let listed = api.get(&format!("{RUN}/tables")).await.ok().json();
    let table_names: Vec<&str> = listed.as_array().unwrap().iter().filter_map(|t| t["name"].as_str()).collect();
    assert_eq!(table_names, ["evals", "ids64", "rollouts"]);

    // Filter + sort + project custom table as Arrow IPC.
    let r = api
        .post(
            &format!("{RUN}/tables/evals/query"),
            json!({
                "filters": [
                    { "column": "passed", "op": "eq", "value": true },
                    { "column": "score", "op": "ge", "value": 0.8 }
                ],
                "sort": "score:asc",
                "columns": ["id", "score"]
            }),
        )
        .await;
    let t = r.table();
    assert_eq!((r.number(headers::TOTAL), r.number(headers::MATCHED)), (4, 2));
    assert_eq!(ints::<Int64Type>(&t, "id"), [3, 1]);
    assert_eq!(floats(&t, "score"), [0.8, 0.9]);

    // Random `take_rows` + JSON response via Accept header.
    let r = api
        .send(
            api.request(Method::POST, &format!("{RUN}/tables/evals/query"))
                .header("accept", "application/json")
                .json(&json!({ "sort": "id:asc", "take_rows": [3, 0], "columns": ["id", "prompt"] })),
        )
        .await
        .ok()
        .json();
    assert_eq!(r["rows"], json!([{ "id": 4, "prompt": "parse json" }, { "id": 1, "prompt": "add 2+2" }]));

    // Query `rollouts` through the general table endpoint.
    let r = api
        .post(
            &format!("{RUN}/tables/rollouts/query"),
            json!({ "status": "fail", "columns": ["episode_id", "reward", "verifier"] }),
        )
        .await;
    let t = r.table();
    assert_eq!(ints::<Int64Type>(&t, "episode_id"), [11]);

    // Upload a GPU profile trace and query `flame_graph`, `diff_gpu`, and `timeline` as Arrow IPC.
    let ms = 1_000_000;
    let rank = |rank: i64, comm_ms: i64| {
        json!({
            "rank": rank, "node": "node-00",
            "spans": [
                { "name": "step_40", "category": "ckpt", "start_ns": 0, "dur_ns": (20 + comm_ms) * ms },
                { "name": "gemm", "category": "compute", "start_ns": 0, "dur_ns": 20 * ms, "parent": 0, "track": "stream 7" },
                { "name": "all_to_all", "category": "comm", "start_ns": 20 * ms, "dur_ns": comm_ms * ms, "parent": 0, "track": "stream 13" }
            ]
        })
    };
    api.post(&format!("{RUN}/traces"), json!({ "step": 40, "ranks": [rank(0, 10), rank(1, 30), rank(2, 10)] }))
        .await
        .ok();

    let flame = api
        .post(&format!("{RUN}/traces/40/query"), json!({ "kind": "flame_graph", "target": "1", "ref": "median" }))
        .await
        .table();
    assert_eq!(flame.num_rows(), 3);
    assert_eq!(flame.column_by_name("name").unwrap().as_string::<i32>().value(2), "all_to_all");

    let diff = api
        .post(
            &format!("{RUN}/traces/latest/query"),
            json!({ "kind": "diff_gpu", "target": "slowest", "ref": "median", "changed_only": true }),
        )
        .await
        .table();
    assert_eq!(diff.num_rows(), 1);
    assert_eq!(diff.column_by_name("name").unwrap().as_string::<i32>().value(0), "all_to_all");
    assert_eq!(floats(&diff, "delta_ms"), [20.0]);

    let timeline = api
        .post(
            &format!("{RUN}/traces/40/query"),
            json!({ "kind": "timeline", "rank": "1", "category": "comm", "time_range_ns": [15_000_000, 60_000_000] }),
        )
        .await
        .table();
    assert_eq!(timeline.num_rows(), 1);
    assert_eq!(timeline.column_by_name("name").unwrap().as_string::<i32>().value(0), "all_to_all");
    assert_eq!(ints::<Int64Type>(&timeline, "dur_ns"), [30 * ms]);

    api.server.stop().await.unwrap();
});

both_modes!(mcp_over_http_serves_json_rpc, env, {
    let api = env.serve(Options::default()).await;
    let ids = api.register(1, &["train/loss"]).await;
    let key = Key { attempt: ids.attempt, writer: ids.writers[0], seq: 1 };
    let c = series(ids.metrics[0], 0..100, |s| if s == 50 { f64::NAN } else { 2.0 - s as f64 * 0.01 });
    api.frame(RUN, key, &c, &FixedCountsBatch::default()).await.ok();

    let init = api
        .post(
            "/v1/mcp",
            json!({
                "jsonrpc": "2.0", "id": 1, "method": "initialize",
                "params": { "protocolVersion": "2025-03-26" }
            }),
        )
        .await
        .ok()
        .json();
    assert_eq!(init["result"]["serverInfo"]["name"], "trk");

    // Notification returns 202 Accepted with empty body.
    let notif = api.post("/v1/mcp", json!({ "jsonrpc": "2.0", "method": "notifications/initialized" })).await;
    assert_eq!(notif.status, StatusCode::ACCEPTED);

    // tools/list returns all read-only tools.
    let tools = api.post("/v1/mcp", json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" })).await.ok().json();
    let names: Vec<&str> =
        tools["result"]["tools"].as_array().unwrap().iter().filter_map(|t| t["name"].as_str()).collect();
    assert!(names.contains(&"list_runs") && names.contains(&"run_health") && names.contains(&"query_sql"));

    // tools/call run_health sees the NaN at step 50.
    let health = api
        .post(
            "/v1/mcp",
            json!({
                "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                "params": { "name": "run_health", "arguments": { "project": "demo", "run": "r1" } }
            }),
        )
        .await
        .ok()
        .json();
    assert_eq!(health["result"]["isError"], false);
    let text = health["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("\"ANOMALY\"") && text.contains("\"count\":1"), "{text}");

    // Batch JSON-RPC array works too, while an empty batch `[]` returns Invalid Request (-32600).
    let empty_batch = api.post("/v1/mcp", json!([])).await.ok().json();
    assert_eq!(empty_batch["error"]["code"], -32600);
    let batch = api
        .post(
            "/v1/mcp",
            json!([
                { "jsonrpc": "2.0", "id": "a", "method": "ping" },
                { "jsonrpc": "2.0", "id": "b", "method": "tools/call", "params": { "name": "list_runs", "arguments": { "project": "demo" } } }
            ]),
        )
        .await
        .ok()
        .json();
    assert_eq!(batch.as_array().unwrap().len(), 2);
    api.server.stop().await.unwrap();
});

/// Parses a Prometheus `0.0.4` text payload, validating `# HELP` / `# TYPE` headers and returning
/// `(line_without_value, numeric_value)` pairs for every sample line.
fn parse_prometheus_text(text: &str) -> Vec<(String, f64)> {
    assert!(text.ends_with('\n'), "Prometheus 0.0.4 output must end with LF");
    let mut samples = Vec::new();
    for (idx, line) in text.lines().enumerate() {
        assert!(!line.trim().is_empty(), "unexpected blank line at {}", idx + 1);
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let (name, help) = rest.split_once(' ').expect("valid # HELP line");
            assert!(!name.is_empty() && !help.is_empty(), "malformed # HELP at line {}", idx + 1);
            continue;
        }
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').expect("valid # TYPE line");
            assert!(
                matches!(kind, "counter" | "gauge" | "histogram" | "summary" | "untyped"),
                "invalid metric type '{kind}' for {name}"
            );
            continue;
        }
        assert!(!line.starts_with('#'), "unknown comment directive: {line}");
        let (series, raw_val) = line.rsplit_once(' ').unwrap_or_else(|| panic!("malformed sample line: {line}"));
        let val: f64 = match raw_val {
            "+Inf" => f64::INFINITY,
            "-Inf" => f64::NEG_INFINITY,
            "NaN" => f64::NAN,
            other => other.parse().unwrap_or_else(|e| panic!("bad float '{other}' in '{line}': {e}")),
        };
        samples.push((series.to_owned(), val));
    }
    samples
}

both_modes!(prometheus_dedicated_listener_exports_metrics_without_cardinality_leaks, env, {
    let token = "metrics-test-bearer-secret";
    let api = env
        .serve(Options {
            metrics_listen: Some("127.0.0.1:0".parse().unwrap()),
            token: Some(token.into()),
            ..Options::default()
        })
        .await;
    let m_addr = api.server.metrics_addr().expect("dedicated metrics_listen bound");
    assert_ne!(m_addr, api.server.addr);

    // Main listener does NOT expose /metrics when expose_metrics_on_main == false.
    let auth_main_metrics = api.request(Method::GET, "/metrics").header("authorization", format!("Bearer {token}"));
    api.send(auth_main_metrics).await.error(404, "NotFound");

    // Dedicated listener serves ONLY GET /metrics (no API routes, no POST).
    let m_base = format!("http://{m_addr}");
    let r_other = api.http.get(format!("{m_base}/v1/projects")).send().await.unwrap();
    assert_eq!(r_other.status(), StatusCode::NOT_FOUND);
    let r_livez = api.http.get(format!("{m_base}/livez")).send().await.unwrap();
    assert_eq!(r_livez.status(), StatusCode::NOT_FOUND);
    let r_post = api.http.post(format!("{m_base}/metrics")).send().await.unwrap();
    assert_eq!(r_post.status(), StatusCode::METHOD_NOT_ALLOWED);

    // Drive authenticated traffic with canary project/run slugs + 401/404 paths to test cardinality hygiene.
    let proj = "proj-card-canary-991";
    let run_slug = "run-secret-slug-8842";
    let run_path = format!("/v1/projects/{proj}/runs/{run_slug}");
    let authed =
        |method: Method, path: &str| api.request(method, path).header("authorization", format!("Bearer {token}"));

    // Unauthenticated call hits guard::check (401) on a parameterized route: must still record template, never slug!
    api.get(&run_path).await.error(401, "Unauthorized");
    // Unmatched root 404 and /v1/* catch-all 404 with canary slugs.
    api.send(authed(Method::GET, "/unrouted-404-canary-7731")).await.error(404, "NotFound");
    api.send(authed(Method::GET, "/v1/unknown-api-canary-6620")).await.error(404, "NotFound");

    // Register, ingest 10 scalar points, and run a query twice (1 computed + 1 cached).
    let intern = api
        .send(authed(Method::POST, &format!("/v1/projects/{proj}/metrics:intern")).json(&json!({
            "metrics": [{ "name": "train/loss" }]
        })))
        .await
        .ok()
        .json();
    let loss_id = intern["ids"][0].as_i64().unwrap() as i32;
    assert_eq!(
        api.send(authed(Method::POST, &format!("/v1/projects/{proj}/runs")).json(&json!({ "name": run_slug })))
            .await
            .status,
        StatusCode::CREATED
    );
    let attempt = api
        .send(authed(Method::POST, &format!("{run_path}/attempts")).json(&json!({ "client_attempt_token": "a1" })))
        .await
        .ok()
        .json()["attempt_id"]
        .as_i64()
        .unwrap() as i32;
    let writer = api
        .send(
            authed(Method::POST, &format!("{run_path}/attempts/{attempt}/writers"))
                .json(&json!({ "label": "r0", "rank": 0 })),
        )
        .await
        .ok()
        .json()["writer_id"]
        .as_i64()
        .unwrap() as i32;

    let frame = trk_core::frame::encode(
        Key { attempt, writer, seq: 1 },
        &series(loss_id, 0..10, |s| 1.0 / (s as f64 + 1.0)),
        &FixedCountsBatch::default(),
    )
    .0;
    api.send(
        authed(Method::POST, &format!("{run_path}/batches"))
            .header("content-type", "application/vnd.trk.batch.v1")
            .body(frame),
    )
    .await
    .ok();

    let ask = json!({ "kind": "scan", "metric": "train/loss" });
    for expected_cache in [false, true] {
        let r = api.send(authed(Method::POST, &format!("{run_path}/query")).json(&ask)).await.ok();
        assert_eq!(r.header(headers::PATH) == "cache", expected_cache);
    }

    // Scrape dedicated /metrics without bearer token (internal scrape port).
    let scrape = api.http.get(format!("{m_base}/metrics")).send().await.unwrap();
    assert_eq!(scrape.status(), StatusCode::OK);
    assert_eq!(
        scrape.headers().get("content-type").unwrap().to_str().unwrap(),
        "text/plain; version=0.0.4; charset=utf-8"
    );
    let body = scrape.text().await.unwrap();

    // Cardinality guard: zero raw project slugs, run names, or 404 path segments in /metrics!
    for forbidden in [proj, run_slug, "unrouted-404-canary-7731", "unknown-api-canary-6620"] {
        assert!(!body.contains(forbidden), "raw URI token '{forbidden}' leaked into /metrics:\n{body}");
    }

    let samples = parse_prometheus_text(&body);
    let lookup = |series: &str| -> Option<f64> { samples.iter().find(|(k, _)| k == series).map(|(_, v)| *v) };

    let expected_mode = if env.pg.is_some() { "local" } else { "file" };
    let build_key = format!("trk_build_info{{version=\"{}\",mode=\"{expected_mode}\"}}", env!("CARGO_PKG_VERSION"));
    assert_eq!(lookup(&build_key), Some(1.0), "{body}");
    assert!(lookup("trk_uptime_seconds").unwrap() >= 0.0);

    // Matched route templates recorded exact status codes.
    assert_eq!(
        lookup("trk_http_requests_total{method=\"GET\",route=\"/v1/projects/{project}/runs/{run}\",status=\"401\"}"),
        Some(1.0),
        "{body}"
    );
    assert_eq!(
        lookup("trk_http_requests_total{method=\"GET\",route=\"unmatched\",status=\"404\"}"),
        Some(1.0),
        "{body}"
    );
    assert_eq!(
        lookup("trk_http_requests_total{method=\"GET\",route=\"/v1/{*rest}\",status=\"404\"}"),
        Some(1.0),
        "{body}"
    );
    assert_eq!(
        lookup(
            "trk_http_requests_total{method=\"POST\",route=\"/v1/projects/{project}/runs/{run}/batches\",status=\"200\"}"
        ),
        Some(1.0),
        "{body}"
    );
    assert_eq!(
        lookup(
            "trk_http_requests_total{method=\"POST\",route=\"/v1/projects/{project}/runs/{run}/query\",status=\"200\"}"
        ),
        Some(2.0),
        "{body}"
    );

    // Histogram buckets for /query are monotonic and +Inf equals _count (2).
    let bucket_bounds = ["0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1.0", "2.5", "5.0", "10.0", "+Inf"];
    let mut prev = 0.0;
    for le in bucket_bounds {
        let k = format!(
            "trk_http_request_duration_seconds_bucket{{method=\"POST\",route=\"/v1/projects/{{project}}/runs/{{run}}/query\",le=\"{le}\"}}"
        );
        let v = lookup(&k).unwrap_or_else(|| panic!("missing bucket {k}"));
        assert!(v >= prev, "non-monotonic histogram bucket {le}: {v} < {prev}");
        prev = v;
    }
    assert_eq!(prev, 2.0);
    assert_eq!(
        lookup(
            "trk_http_request_duration_seconds_count{method=\"POST\",route=\"/v1/projects/{project}/runs/{run}/query\"}"
        ),
        Some(2.0)
    );
    assert!(
        lookup(
            "trk_http_request_duration_seconds_sum{method=\"POST\",route=\"/v1/projects/{project}/runs/{run}/query\"}"
        )
        .unwrap()
            >= 0.0
    );

    // Engine, query cache, watch, and permit metrics are all present with expected values.
    assert_eq!(lookup("trk_queries_computed_total"), Some(1.0));
    assert_eq!(lookup("trk_queries_cached_total"), Some(1.0));
    assert_eq!(lookup("trk_queries_joined_total"), Some(0.0));
    assert!(lookup("trk_queries_listed_total").is_some());
    // Moka updates weighted_size() lazily across maintenance batches, so 1 entry may report >= 0.
    assert!(lookup("trk_query_cache_bytes").unwrap() >= 0.0);
    assert_eq!(lookup("trk_engine_batches_total"), Some(1.0));
    assert_eq!(lookup("trk_engine_points_total"), Some(10.0));
    assert!(lookup("trk_engine_group_commits_total").unwrap() >= 1.0);
    assert!(lookup("trk_engine_hot_runs").unwrap() >= 1.0);
    assert!(lookup("trk_engine_live_bytes").unwrap() > 0.0);
    assert!(lookup("trk_engine_live_ring_capacity_bytes").unwrap() > 0.0);
    assert!(lookup("trk_engine_wal_bytes").is_some());
    assert!(lookup("trk_engine_wal_files").is_some());
    assert!(lookup("trk_engine_seals_total").is_some());
    assert!(lookup("trk_engine_compactions_total").is_some());
    assert!(lookup("trk_engine_range_reads_total").is_some());
    assert!(lookup("trk_engine_range_bytes_total").is_some());
    assert!(lookup("trk_engine_tile_cache_bytes").is_some());
    assert_eq!(lookup("trk_watch_active_streams"), Some(0.0));
    assert_eq!(lookup("trk_watch_events_sent_total"), Some(0.0));
    assert_eq!(lookup("trk_watch_ticks_sent_total"), Some(0.0));
    assert_eq!(lookup("trk_watch_fleet_patches_sent_total"), Some(0.0));
    assert_eq!(lookup("trk_watch_lagged_total"), Some(0.0));
    assert_eq!(lookup("trk_ingest_permits_available"), Some(1024.0));
    assert_eq!(lookup("trk_watch_permits_available"), Some(2048.0));

    // Clean graceful shutdown releases both listeners and the store directory lock.
    api.server.stop().await.unwrap();
});

#[tokio::test(flavor = "multi_thread")]
async fn main_listener_metrics_obey_expose_flag_and_bearer_auth() {
    let env = Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let web = env.dir.path().join("web");
    std::fs::create_dir(&web).unwrap();
    std::fs::write(web.join("index.html"), "<p>trk</p>").unwrap();

    // 1. expose_metrics_on_main == false (default): /metrics returns 404 even when web_dir is set.
    let disabled = env.serve(Options { web_dir: Some(web), expose_metrics_on_main: false, ..Options::default() }).await;
    assert_eq!(disabled.server.metrics_addr(), None);
    disabled.get("/metrics").await.error(404, "NotFound");
    disabled.server.stop().await.unwrap();

    // 2. expose_metrics_on_main == true with token: unauthenticated -> 401, authenticated -> 200.
    let token = "main-port-prometheus-secret";
    let guarded =
        env.serve(Options { token: Some(token.into()), expose_metrics_on_main: true, ..Options::default() }).await;
    let unauth = guarded.get("/metrics").await;
    unauth.error(401, "Unauthorized");
    assert_eq!(unauth.header("www-authenticate"), "Bearer");

    let wrong = guarded.request(Method::GET, "/metrics").header("authorization", "Bearer wrong-token");
    guarded.send(wrong).await.error(401, "Unauthorized");

    let ok = guarded
        .send(guarded.request(Method::GET, "/metrics").header("authorization", format!("Bearer {token}")))
        .await
        .ok();
    assert_eq!(ok.header("content-type"), "text/plain; version=0.0.4; charset=utf-8");
    let text = std::str::from_utf8(&ok.body).unwrap();
    let samples = parse_prometheus_text(text);
    assert!(samples.iter().any(|(k, v)| k.starts_with("trk_build_info{") && *v == 1.0));
    // Rejected 401 calls to /metrics itself were recorded under matched route "/metrics".
    assert!(
        samples
            .contains(&("trk_http_requests_total{method=\"GET\",route=\"/metrics\",status=\"401\"}".to_owned(), 2.0)),
        "{text}"
    );
    guarded.server.stop().await.unwrap();

    // 3. Standalone `trk_server::app(store, ...)` reads custom `live_ring_bytes` from `store` directly.
    let custom_dir = tempfile::tempdir().unwrap();
    let mut cfg = trk_store::StoreConfig::new(trk_store::Mode::File, custom_dir.path().join("data"));
    cfg.engine.live_ring_bytes = 32 << 20;
    let store = trk_store::Store::open(cfg).await.unwrap();
    let router = trk_server::app(store.clone(), Options { expose_metrics_on_main: true, ..Options::default() });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let serve_task = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });
    let client =
        trk_core::http::build_client(&format!("http://{addr}"), std::time::Duration::from_secs(5), None).unwrap();
    let resp = client.get(format!("http://{addr}/metrics")).send().await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.text().await.unwrap();
    let custom_samples = parse_prometheus_text(&body);
    assert!(
        custom_samples.contains(&("trk_engine_live_ring_capacity_bytes".to_owned(), (32 << 20) as f64)),
        "expected custom 32 MiB live_ring_capacity_bytes in app():\n{body}"
    );
    let _ = tx.send(());
    serve_task.await.unwrap();
    store.close().await.unwrap();
}

both_modes!(run_media_and_custom_table_sql_endpoints, env, {
    let api = env.serve(Options::default()).await;
    api.post("/v1/projects/demo/runs", json!({ "name": "r1" })).await.ok();

    // 1. Upload a content-addressed blob and attach it via both a media event and an artifact.
    let img = b"\x89PNG\r\n\x1a\nfake-png-bytes";
    let digest = blake3::hash(img).to_hex().to_string();
    let presign = api
        .post(
            "/v1/projects/demo/blobs/presign",
            json!({ "blake3": digest, "size": img.len(), "content_type": "image/png" }),
        )
        .await
        .ok()
        .json();
    let token = presign["token"].as_str().unwrap();
    api.send(api.request(Method::PUT, &format!("/v1/blobs/upload/{token}")).body(img.to_vec())).await.ok();
    api.post(
        "/v1/projects/demo/runs/r1/events",
        json!({
            "kind": "media",
            "step": 42,
            "detail": { "path": "samples/step42.png", "blake3": digest, "bytes": img.len(), "content_type": "image/png", "caption": "sample" }
        }),
    )
    .await
    .ok();
    api.post(
        "/v1/projects/demo/artifacts",
        json!({
            "name": "eval-dump",
            "kind": "dataset",
            "producer_run": "r1",
            "producer_step": 42,
            "files": [{ "path": "preview.png", "blake3": digest, "size": img.len(), "content_type": "image/png" }]
        }),
    )
    .await
    .ok();
    let run_rec = api.server.store.run("demo", "r1").await.unwrap();
    api.server.store.blobs().put(&format!("files/{}/trace.rrd", run_rec.id.0), b"rrd-bytes").unwrap();
    // File with spaces and `#` must be percent-encoded in GET .../media and served as image/png.
    api.server.store.blobs().put(&format!("files/{}/plots/eval #1.png", run_rec.id.0), img).unwrap();

    // Unsafe media event schemes / traversal paths / bogus blake3 must be sanitized out.
    api.post(
        "/v1/projects/demo/runs/r1/events",
        json!({
            "kind": "media",
            "step": 43,
            "detail": { "path": "../../escape.png", "uri": "javascript:alert(1)", "blake3": "not/a/valid/64char/hash/!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!" }
        }),
    )
    .await
    .ok();

    // GET .../runs/r1/media returns event media, disk files, and logged artifact entries.
    let media = api.get("/v1/projects/demo/runs/r1/media").await.ok().json();
    let items = media["items"].as_array().unwrap();
    assert!(
        items.iter().any(|i| i["source"] == "event" && i["path"] == "samples/step42.png" && i["kind"] == "image"),
        "{items:?}"
    );
    assert!(
        items.iter().any(|i| i["source"] == "file" && i["path"] == "trace.rrd" && i["kind"] == "rerun"),
        "{items:?}"
    );
    let encoded_item = items.iter().find(|i| i["path"] == "plots/eval #1.png").expect("percent-encoded png item");
    let encoded_url = encoded_item["url"].as_str().unwrap();
    assert!(encoded_url.ends_with("/files/plots/eval%20%231.png"), "{encoded_url}");
    let fetched_png = api.get(encoded_url).await.ok();
    assert_eq!(fetched_png.headers.get("content-type").and_then(|v| v.to_str().ok()), Some("image/png"));
    assert_eq!(fetched_png.body.as_ref(), img);
    assert!(items.iter().any(|i| i["source"] == "artifact" && i["path"] == "eval-dump:v1/preview.png"), "{items:?}");
    assert!(items.iter().all(|i| !i["url"].as_str().unwrap_or("").contains("javascript:")), "{items:?}");
    assert!(items.iter().all(|i| !i["url"].as_str().unwrap_or("").contains("..")), "{items:?}");

    // Limit cap & truncation metadata on GET .../media?limit=1.
    let media_limited = api.get("/v1/projects/demo/runs/r1/media?limit=1").await.ok().json();
    assert_eq!(media_limited["items"].as_array().unwrap().len(), 1);
    assert_eq!(media_limited["truncated"], true);
    assert!(media_limited["total"].as_u64().unwrap() >= 4);

    // Reserved built-in SQL table names and file-extension suffixes are rejected on upload.
    for bad_name in ["metrics", "runs", "anomalies", "routing", "rollouts", "eval.json", "preds.csv"] {
        api.post(
            &format!("/v1/projects/demo/runs/r1/tables/{bad_name}"),
            json!({ "step": 1, "columns": ["x"], "rows": [[1]] }),
        )
        .await
        .error(400, "Invalid");
    }

    // 2. Log a custom named table and query it via POST /v1/query/sql.
    api.post(
        "/v1/projects/demo/runs/r1/tables/predictions",
        json!({
            "step": 10,
            "columns": ["id", "acc"],
            "rows": [["a", 0.95], ["b", 0.40]]
        }),
    )
    .await
    .ok();
    let sql_batch = api
        .post(
            "/v1/query/sql",
            json!({
                "project": "demo",
                "run": "r1",
                "sql": "SELECT step, id, acc FROM predictions WHERE acc > 0.5"
            }),
        )
        .await
        .table();
    assert_eq!(sql_batch.num_rows(), 1);
    assert_eq!(sql_batch.column_by_name("id").unwrap().as_string::<i32>().value(0), "a");
    assert_eq!(ints::<Int64Type>(&sql_batch, "step"), [10]);

    api.server.stop().await.unwrap();
});
