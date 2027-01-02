// Run with the test filter ownership_ to reuse the same disposable store.
include!("probe.rs");

async fn latest_pair(lab: &Lab) -> (f64, f64) {
    let q = lab.query(QueryKind::Summary, [0, 20]);
    let a = lab.store.query(lab.run, &q).await.unwrap().1;
    (number(&a.batch, "last", 0), number(&lab.sql("SELECT loss FROM runs").await, "loss", 0))
}

#[tokio::test]
async fn ownership_same_step_seq_order() {
    let mut expected = vec![];
    let mut results = vec![];
    for seal in [false, true] {
        let lab = Lab::init().await;
        lab.log(0, 3, [(10, 0.25)]).await;
        if seal {
            lab.store.seal(lab.run).await.unwrap();
        }
        for (seq, v, want) in [(2, 9., 0.25), (4, 1., 1.)] {
            lab.log(0, seq, [(10, v)]).await;
            lab.store.engine().refresh_live().await.unwrap();
            let live = latest_pair(&lab).await;
            lab.store.seal(lab.run).await.unwrap();
            results.push((seal, seq, live, latest_pair(&lab).await));
            expected.push((seal, seq, (want, want), (want, want)));
        }
    }
    assert_eq!(results, expected);
}

#[tokio::test]
async fn ownership_rewind_supersedes_previous_latest_even_for_untouched_metric() {
    let lab = Lab::init().await;
    lab.log(0, 1, [(0, 0.75), (10, 0.25)]).await;
    lab.store.seal(lab.run).await.unwrap();
    let new =
        lab.store.create_attempt(lab.run, AttemptSpec { resume_step: Some(5), ..Default::default() }).await.unwrap();
    let body = serde_json::json!({"attempt":new.attempt_id,"writer":lab.writers[0],"seq":1,"points":[{"metric":"lr","step":5,"value":0.01}]});
    lab.store.append_json(lab.project, lab.run, serde_json::from_value(body).unwrap()).await.unwrap();
    lab.store.seal(lab.run).await.unwrap();
    assert_eq!(latest_pair(&lab).await, (0.75, 0.75));
}

#[tokio::test]
async fn ownership_ui_prefers_routing_schema() {
    let lab = Lab::init().await;
    let hist = lab
        .store
        .runs
        .register_schema(lab.run, &SchemaOrPlacementSpec::Histogram { edges: vec![0., 1., 2.] })
        .await
        .unwrap();
    let route = lab.store.runs.register_schema(lab.run, &SchemaOrPlacementSpec::Routing { experts: 2 }).await.unwrap();
    let expected = "moe/0/counts";
    lab.counts(0, 1, vec![counts(expected, 0, route, 0, [3, 7]), counts("expert_weight_bins", 0, hist, 0, [15, 75])])
        .await;
    let mut results = vec![];
    for sealed in [false, true] {
        if sealed {
            lab.store.seal(lab.run).await.unwrap();
        }
        let q = QueryRequest {
            metrics: vec![MetricRef::Name(expected.into())],
            ..QueryRequest::new(QueryKind::RoutingSum)
        };
        let a = lab.store.query(lab.run, &q).await.unwrap().1;
        assert_eq!(a.batch.column_by_name("count").unwrap().as_primitive::<UInt64Type>().values().as_ref(), [3, 7]);
        let detail = lab.store.run_detail(lab.run).await.unwrap();
        let picked = trk_viz_scene::session::counts_group(&detail).unwrap().1;
        results.push(detail.metrics.iter().find(|m| m.id.0 == picked).unwrap().name.clone());
    }
    assert_eq!(results, [expected, expected]);
}
