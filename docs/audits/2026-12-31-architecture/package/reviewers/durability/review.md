# Restart and durability

I ran eleven regression checks against the release artifacts for `0af86bf` in disposable file stores. Six exposed defects and five controls passed. `probe.rs` includes `http.rs`. The original observations are in [`durability.log`](../../evidence/durability.log). I disabled background maintenance and dropped handles to exercise restart before a graceful seal. Other storage modes were outside this test.

## High · A normal JSON upload can block startup

Through the public Axum routes, a 9,492,963-byte batch of 11,000 routing samples across 384 experts received HTTP 200 with durable step 10,999. Both `trk store check` and writable restart failed to decode the WAL. A 10,591-sample batch reopened, as did the larger batch after explicit sealing. The bytes remain on disk.

The server bounds the request, while the encoder can expand each row to 1,584 bytes. Replay checks the 16 MiB frame body limit only for uncovered revisions. Validate encoded size and total sample count before commit, and support recovery of already acknowledged frames. See `crates/trk-server/src/routes.rs:324-338`, `crates/trk-core/src/frame.rs:156-171,273-292` and `crates/trk-store/src/engine/mod.rs:282-290,579-594`.

## High · A missing catalog pointer can mix unrelated runs

I removed only `catalog/CURRENT` after sealing one run. `store check` warned about an unknown run but reported success on zero segments. Writable startup truncated the 3,285-byte journal to zero. An unrelated run in another project reused ID 1. It had zero samples until restart, then showed the original values 1, 2 and 3. This requires retained WAL data and matching identifiers. Malformed pointer JSON was rejected safely.

Require evidence of a new directory before initialization. If an existing catalog lacks its pointer, stop both opens and preserve the files. See `crates/trk-store/src/store.rs:189-208`, `crates/trk-store/src/catalog/file.rs:62-78,84-95` and `crates/trk-store/src/engine/mod.rs:282-314`.

## High · Interior damage discards later intact records

A one-byte change to the second of three acknowledged records made startup cut the journal from 305 bytes to 101. The third project vanished. The same test on the newest metric WAL retained one of three rows and saved the other 272 bytes in a separate `.torn` file. Damage in an older WAL correctly stopped startup.

Distinguish incomplete final writes from corruption followed by complete records. Reject ambiguous damage before mutating files, and keep the passing short-tail test. See `crates/trk-store/src/log.rs:45-64,73-84` and `crates/trk-store/src/engine/wal.rs:138-150,156-180`.

## Medium · Two rotation errors can hide a committed project

Blocking creation of the second journal advanced `CURRENT` while writes continued to generation one. Retrying the snapshot preserved the next project. Blocking that snapshot rewrite as well hid the following acknowledged project on restart. These were injected path failures. The first error alone did not lose a commit in this test.

Prepare and sync the new journal before publishing the pointer. Stop further writes on uncertain publication. Test both failure points at the small rotation threshold already available in unit tests. See `crates/trk-store/src/catalog/file.rs:100-111,129-145` and `crates/trk-store/src/catalog/mod.rs:136-150`.

## Medium · Writable handles outlive the exclusive lock

Cloning `store.runs` and dropping the store allowed another writer to open. Both handles assigned project ID 1, then both names resolved to the second record after restart. This affects embedding code retaining a writable handle. I found no such use by the CLI.

Keep the lock alive through the last writable handle and pending commit. Test reopening with a retained catalog, then after its release. See `crates/trk-store/src/store.rs:110-128,149-157,312-330` and `crates/trk-store/src/catalog/state.rs:240-249,489-497`.

The existing CLI test kills a process after scalar acknowledgments (`crates/trk-cli/tests/cli.rs:116-149`). The randomized suite calls integrity on the same store after closing it (`crates/trk-store/tests/conformance.rs:13-20`). A fresh open and independent expected rows would exercise recovery across the richer histories too.
