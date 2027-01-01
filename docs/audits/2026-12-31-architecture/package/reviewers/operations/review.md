# Operations and deployment review

The local probes in `probe.rs` exercise the release libraries and CLI with temporary file stores. Two healthy controls passed and three assertions of desired behavior failed ([`operations.log`](../../evidence/operations.log)). The separate two-node PostgreSQL and object storage probes are in `../store/probe.rs`, with results in [`store.log`](../../evidence/store.log). No live Kubernetes rollout or OS signal timing was measured.

## High — Clean shutdown can publish the same rows twice

SIGTERM calls `Running::stop` (`crates/trk-server/src/lib.rs:143–150,207–221`). Store close aborts maintenance then retries pending seals (`crates/trk-store/src/store.rs:353–365`). A detached catalog commit can finish after cancellation (`crates/trk-store/src/catalog/mod.rs:116–149`). Until the caller resumes, the frozen table remains pending. Its retry creates fresh paths and the catalog accepts both sets of parts (`crates/trk-store/src/engine/mod.rs:683–699,713–729,970–978`, `crates/trk-store/src/catalog/state.rs:826–836`).

Blocking catalog I/O during the real worker's seal and invoking stop returned success. After reopening, a scan yielded two rows but run detail and SQL each counted four. Explicit compaction raised the snapshot floor to 3 and expired snapshot 2. The uninterrupted control kept two samples and the older snapshot (`result.log:9,25`, `crates/trk-store/src/engine/compact.rs:173–178`). Drain publication through the in-memory update and reconcile retries with the committed revision range. Retain this shutdown, reopen and compact test.

## High — Cluster reads can keep unrelated writes blocked

GET and SQL can hit peers (`charts/experiment-tracker/templates/haproxy.yaml:32–39`). Run detail reads the metric head (`crates/trk-store/src/store.rs:738–748`). Replayed peer rows charge the same bytes as local writes. Pressure sealing selects only owners, ordinary eviction skips pending tails and append rejects before refreshing them (`crates/trk-store/src/engine/mod.rs:366–409,542–552,617–644,806–809,956–965`).

With a 16 KiB test budget, node B retained 196,608 bytes after A sealed and B synchronized. Repeated unrelated writes returned Busy until another read of the original run released the bytes ([`store.log`](../../evidence/store.log)). The chart defaults to 128 MiB, so reaching pressure may require multiple reads (`charts/experiment-tracker/values.yaml:19`). Give replayable follower data a bounded eviction policy separate from dirty owner buffers. Require recovery without a second read.

## High — Polling can prevent lease handoff on resize

Healthy owners should release after roughly a minute (`docs/deployment.md:186–192`). A new attempt bumps the revision without adding rows. Repeated run detail reads refresh the timestamp used to seal this empty tail. The owner renews its lease but skips release while the tail is pending (`crates/trk-store/src/store.rs:498–501`, `crates/trk-store/src/engine/mod.rs:199–203,366–375,471–481,625–630,1065–1068`). Nonempty tables have an independent age check.

With 15-second leases and seal age shortened to two seconds, after 72 seconds B accepted the idle control's first batch but rejected the run polled on A every 500 ms ([`store.log`](../../evidence/store.log)). Track pending revision age independently of reads. Seal on write inactivity and serialize release with a last-write recheck. Test both poll traffic and a concurrent append.

## High — Trace-only stores can pass with the wrong bucket or missing files

Cluster open checks metric parts alone before creating an absent marker, even during read-only open (`crates/trk-store/src/store.rs:269–289`). Traces and rollouts live in a separate manifest (`crates/trk-store/src/catalog/state.rs:460–474`). Both read-only and writable opens accepted wrong buckets for a trace-only catalog. The raw trace failed there and remained readable in the original bucket ([`store.log`](../../evidence/store.log)). Subsequent writes could split data across buckets.

Locally, removing the only active trace broke reads but `trk store check --rounds 0` exited successfully. Its integrity loop only verifies metric segments ([`operations.log`](../../evidence/operations.log), `crates/trk-store/src/check.rs:41–58`, `crates/trk-cli/src/main.rs:241–250`). Restrict provisioning to initial writable setup, verify the binding on later opens, and cover active table files in restore checks. Test separate fresh buckets and a missing trace.

## Medium — The release smoke test can pass with broken segment writes

CI and the deployment guide run an example that finishes a run and checks SQL metadata (`.github/workflows/ci.yml:124–135`, `docs/deployment.md:155–169`, `examples/log_metrics.py:41–54`). Archiving runs asynchronously and readiness checks the catalog (`crates/trk-store/src/store.rs:450–475`, `crates/trk-server/src/routes.rs:169–187,370–372`). Blocking segment creation while preserving WAL writes yielded ten samples, exit zero and readiness 200. Explicit seal returned 503. The healthy control sealed successfully (`result.log:16,23`). This demonstrates a verification gap. Acknowledged WAL loss was not observed. Require an explicit seal before finishing, then verify the actual rows through a cold reader. Keep the broken-segment fixture as a negative control.
