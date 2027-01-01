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
become part of the project slug, such as `team--demo`. A name that is not a path
segment, such as `my run`, is stored as `my-run-7dcbb3`.

Different names can lead to the same slug, such as the local project `team--demo`
and the project `demo` of `team`. The tracker therefore keeps the exact names
with the project and the run (`external_name` in the run's details), and the slug
belongs to the first of them. Any other name that leads to it is refused with a
`Conflict` before anything is written. The message says which name holds the
slug; the client has to use another one. The native API addresses slugs, so it is
not affected.

Projects and runs without an exact name come from the native API or from a build
before names were kept. They take the name of the first client that starts there.
There is one exception. If such a project has runs from this adapter and belongs
to another entity, they may be somebody else's. The start is then refused, and
the message names the entity and project that continue them.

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
| Finish and resume | Store the summary and exit state, then resume at the newest attempt's history offset in a new attempt |
| Upload | Save run files on the tracker server |

A process that resumes is told how many lines the newest attempt with any has.
An attempt that starts over from line 0 replaces the lines of those before it,
even if it has fewer.

The client sends no id for a process, so a startup that arrives again cannot be
told from a new process. Until the newest attempt has a line of history or a
hardware sample, every startup joins it. This makes a retry harmless, and a
process that dies before its first line leaves no attempt of its own. A startup
that arrives after the first line counts as a restart.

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
