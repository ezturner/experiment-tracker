# Client compatibility

The `compat` Cargo feature adds a scalar logging adapter to `trk serve`.
Use it when a training script already has a client that speaks this protocol.
The [native HTTP API](api.md), storage engine, SQL reader, and UI work independently.

## Run the adapter

From the repository root, start a file-backed server on loopback.

```sh
cargo run --release --locked -p trk-cli --features compat -- serve --mode file
```

In the training process, set the client's `base_url` to `http://127.0.0.1:8080`.
Use a local test key that passes the client's format check. If you start the server
with `--token`, use that same value as the client key. Keep credentials for other
services out of this setup.

For example, these settings can be passed to the client’s existing `init` call
when using the default loopback listener without a token.

```python
settings = {"base_url": "http://127.0.0.1:8080", "api_key": "local-" + "a" * 40}
```

A project called `demo` under the local entity stays `demo`. Other entities
become part of the project slug, such as `team--demo`.

## Interoperability contract

The [adapter](../compat/src/lib.rs) translates HTTP requests to the same store
operations used by the native API. [Wire names](../compat/src/wire.rs) include
the persisted writer labels needed to resume runs from earlier builds.

| Operation | Behavior |
| --- | --- |
| Start or update | Accept run identity, display name, group, tags, notes and configuration |
| Log | Flatten nested scalar keys with dots and preserve non-finite values |
| Retry | Assign a sequence number per line so an overlapping retry can append new records without duplicating the earlier ones |
| Monitor | Record hardware samples on a separate writer and accept heartbeats and alerts |
| Finish and resume | Store the summary and exit state, then resume at the recorded history offset in a new attempt |
| Upload | Save run files on the tracker server |

The adapter skips unsupported values such as images, tables and histograms in the
scalar stream and reports a warning. Artifact creation, sweeps and concurrent
writers sharing one history stream are outside its scope. Use native attempts
and writers for explicit rewind and multi-rank control.

## Verification

The [integration tests](../crates/trk-server/tests/compat.rs) run a local server
and exercise ingestion, retries after restart, uploads and unsupported requests.

```sh
cargo test --release --locked -p trk-server --features compat --test compat
cargo test --release --locked -p trk-compat
```

A local check with Python client 0.32.0 logged five points, finished, resumed
and logged another five. The native Arrow scan returned all ten in order with
both automatic and explicit step numbering. Other client versions may differ.
