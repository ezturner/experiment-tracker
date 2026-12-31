//! Every tool gives the same answer whichever way a store keeps its data.

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use trk_store::{
    Mode, Store, StoreConfig,
    seed::{self, SeedConfig},
    testing::PgSchema,
};

const HERO: &str = "marin-535b-hero";

/// Seeds the store and asks everything.
async fn answers(cfg: StoreConfig) -> Vec<String> {
    let store = Store::open(StoreConfig { background: false, ..cfg.clone() }).await.unwrap();
    seed::marin(&store, SeedConfig { runs: 6, steps: 32_768 }).await.unwrap();
    store.close().await.unwrap();
    drop(store);

    let (client, server) = tokio::io::duplex(1 << 20);
    let (input, output) = tokio::io::split(server);
    let served = tokio::spawn(trk_mcp::serve(cfg, None, input, output));
    let (output, mut input) = tokio::io::split(client);
    let mut lines = BufReader::new(output).lines();
    let calls = [
        ("list_runs", json!({ "filter": "marin", "sort": "name:asc" })),
        ("run_health", json!({ "run": HERO })),
        ("find_anomalies", json!({ "run": HERO })),
        ("compare_runs", json!({ "run_a": HERO, "run_b": "marin-535b-fork-lr2e4" })),
        ("straggler_summary", json!({ "run": HERO })),
        ("rollout_failures", json!({ "run": "prime-rl-grpo-32b", "step": 12_400 })),
        ("query_sql", json!({ "run": HERO, "sql": "SELECT * FROM anomalies ORDER BY step, metric LIMIT 5" })),
    ];
    let mut out = vec![];
    for (id, (name, args)) in calls.into_iter().enumerate() {
        let call = json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call", "params": { "name": name, "arguments": args } });
        input.write_all(format!("{call}\n").as_bytes()).await.unwrap();
        let r: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!((&r["id"], &r["result"]["isError"]), (&json!(id), &json!(false)), "{r}");
        let text = r["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.len() < trk_mcp::BRIEF, "{name}: {} bytes", text.len());
        out.push(text.to_owned());
    }
    // A write is refused by all of them.
    let drop = json!({ "name": "query_sql", "arguments": { "sql": "DROP TABLE runs" } });
    let call = json!({ "jsonrpc": "2.0", "id": "w", "method": "tools/call", "params": drop });
    input.write_all(format!("{call}\n").as_bytes()).await.unwrap();
    out.push(lines.next_line().await.unwrap().unwrap());
    input.shutdown().await.unwrap();
    served.await.unwrap().unwrap();
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_modes_agree() {
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let file = answers(StoreConfig::new(Mode::File, dirs[0].path())).await;
    assert!(file[7].contains(r#""code":403"#), "{}", file[7]);
    if let Some(pg) = PgSchema::new("mcp_local").await {
        let cfg = StoreConfig {
            database_url: pg.url.clone(),
            database_schema: Some(pg.schema.clone()),
            ..StoreConfig::new(Mode::Local, dirs[1].path())
        };
        assert_eq!(answers(cfg).await, file);
        pg.close().await;
    }
    if let Some(pg) = PgSchema::cluster("mcp_cluster").await {
        assert_eq!(answers(pg.node(dirs[2].path())).await, file);
        pg.close_cluster(dirs[2].path()).await;
    }
}
