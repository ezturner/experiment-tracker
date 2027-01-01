# Client data consistency

The isolated `probe.rs` exercises the release libraries at `0af86bf` using disposable file stores, loopback HTTP and a simulated UI clock. Eight expected-behavior assertions failed and one control passed. The probe uses the same visible row selection as `crates/trk-ui/src/plot.rs:340,374`. It does not render pixels or run a browser.

## P1 · Live restart can show the wrong history

A live session and a fresh load disagreed at the same snapshot after a restart.

- **Lineage.** An attempt logged loss and learning rate at steps 0–99. A session polled after the next attempt started without a declared resume step. That attempt then logged only learning rate at 60–119. After refreshing detail, the old session still displayed 100 loss rows. A fresh session displayed 60. The first sample establishes the cut, but the attempt creation revision now equals the poll cursor. The condition in `crates/trk-store/src/lineage.rs:33-40,57-60` misses it.
- **Exec.** With an explicit restart at 60 and no new samples yet, 60 rows remained visible after metadata refresh. A clean load had zero. The store supplies the full new execution when it signals a cut (`crates/trk-store/src/store.rs:630-632`). The client nevertheless retains earlier buckets and advances its cache revision (`crates/trk-viz-scene/src/session.rs:480-496`, `crates/trk-viz-data/src/series.rs:114-139`). In a separate test where steps 60–119 arrived immediately, the next detail refresh hid the old prefix by moving the axis (`crates/trk-viz-scene/src/scene.rs:633-640`).

Record when a previously unknown boundary becomes effective and return a complete replacement on scope changes. Publish that replacement with matching detail. Compare live and clean loads before and after the first new batch. Keep the passing explicit Lineage control.

## P1 · Reopening a pinned link reclassifies active samples

In HTTP and direct directory mode, the same `view=all&snap=2` link went from 100 active rows to 60 active rows and a ghost after a later rewind. The footer still reported 2, while detail came from revision 4. `docs/guide.md:153` promises reproducibility. The query honors the pin but the detail request omits it (`crates/trk-viz-scene/src/session.rs:552-560,611-612,871-879`). The newer attempt's cut determines which points become ghosts (`crates/trk-viz-scene/src/panels.rs:130-149`).

Carry the pin through the detail key and both transports to `run_detail_at` (`crates/trk-server/src/routes.rs:228-230`, `crates/trk-viz-data/src/local.rs:100-103`). The historical store call returned the expected single attempt. It still includes live watermarks (`crates/trk-store/src/store.rs:809-813`), so test step bounds separately.

## P1 · A late response can replace the selected view

The probe switched Lineage → Exec → Lineage before the Exec reply arrived. That reply displaced the cached 120-row Lineage result. A simulated 503 on the redundant Lineage fetch left 60 Exec rows under Lineage until retry. Manual retry recovered. The cache-hit path leaves the intervening request eligible to publish (`crates/trk-viz-scene/src/session.rs:125-133,162-173`). Record the desired key on every change and reject stale completions, including errors. Test this sequence with both successful and failed refetches.

## P2 · A run opened before training can stay empty

After the first attempt logged data, 60 simulated one-second updates still showed Created. A fresh session and an explicit refresh both showed Running. Only cached Running state enables polling (`crates/trk-viz-scene/src/session.rs:552-570`), although starting an attempt changes state (`crates/trk-store/src/catalog/state.rs:670-675`). Revalidate unpinned detail on a slower schedule independently of live curve polling. Test creation and resumption while the page stays open.

## P2 · Fast responses defeat routing throttling

Four brush positions over 48 simulated milliseconds produced four matrix versions with replies between frames. The intended interval is 60 ms. Receiving a reply clears the only send timestamp (`crates/trk-viz-scene/src/session.rs:41-42,154,168,696-697`). Retain the last dispatch time independently and send the latest pending window at the deadline. Exercise both fast and delayed replies.

This matters because `crates/trk-viz-data/src/client.rs:257-283` dispatches each request and decodes before checking scene relevance. The locked ehttp 0.8.0 uses a thread per native fetch and a browser-local future on WASM. Directory mode spawns tasks on four workers (`crates/trk-viz-data/src/local.rs:45-50,66-69`). Additional work is a risk. The probe measured request behavior, without measuring memory or frame times.
