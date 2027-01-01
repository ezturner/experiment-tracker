// Reuses the same isolated store fixture. Run only ready_reply_before_switch_back.
include!("probe.rs");

#[test]
fn ready_reply_before_switch_back() {
    use trk_core::api::ViewName;
    let (before, on_switch, settled) = example(|lab| {
        lab.attempt(0, 100);
        lab.attempt(60, 120);
        let (tx, rx) = std::sync::mpsc::channel();
        let wake = move || { let _ = tx.send(()); };
        let mut tab = Tab::start(Client::http(&lab.addr, None, wake), "lineage");
        // Projects, table, detail, hits and bands.
        for _ in 0..5 { rx.recv_timeout(Duration::from_secs(3)).unwrap(); }
        let before = tab.curve();
        tab.1.view = ViewName::Execution;
        tab.0.update(&mut tab.1, 0.1);
        // Queue successful Exec hits and bands, without drawing the next frame.
        for _ in 0..2 { rx.recv_timeout(Duration::from_secs(3)).unwrap(); }
        tab.1.view = ViewName::Lineage;
        tab.0.update(&mut tab.1, 0.2);
        let on_switch = tab.curve();
        tab.drive(0.3, |_|true);
        (before,on_switch,tab.curve())
    });
    assert_eq!(before, settled, "ordinary success recovers on the next round trip");
    assert_eq!(before, on_switch, "cached Lineage should survive an already queued Exec answer");
}
