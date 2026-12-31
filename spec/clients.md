# Client design

This proposal describes a Rust logging library with thin language bindings.
Existing clients can send requests to the [compatibility layer](compatibility.md).

## Bindings

| Language | Integration | Priority |
| --- | --- | --- |
| Rust | `trk-client` library | Core |
| Python | Native module using PyO3 | First |
| JavaScript and TypeScript | Native module for Node and Bun, HTTP for browsers | Second |
| C and C++ | C header over the library | Third |
| Go and C# | C interface | On request |

## How logging works

1. `log()` converts the values and appends them to a file on local disk, then returns.
2. A background thread uploads from that file. If the network drops, training doesn't notice.
3. If the process dies, the file still holds every completed `log()` call. `trk sync` or the next run uploads the rest.

I tested step 3's core idea: 50,000 appends of 4 KB, then `kill -9`, three times. Every record survived, at 1.8 µs per append.

## Hard parts

- **Forked processes.** Background threads don't survive a fork, which some data loaders use. The library must detect a fork and restart cleanly.
- **Network drives.** Appends to shared cluster storage can stall. Default to local disk and copy across in the background.
- **Machines that disappear.** On preemptible machines the local disk goes too, so a file alone isn't safe. The uploader sends new data every second or so by default, and disk-only mode warns when it detects one.
- **Never hold up training.** `finish()` has a time limit, and whatever is left uploads later.
- **Power loss** can still lose the last moments, unlike a killed process.
- **Slow hardware readings.** One PCIe reading took 24 ms on an RTX 5070 Ti. Sampling must run on its own thread, outside Python's lock.
- **Partial steps.** Define how nested dictionaries flatten, when steps advance, and when a partial step is complete.

## Out of scope for v1

Step-phase timing. [TraceML](https://github.com/traceopt-ai/traceml) already does it for PyTorch, so we should import its output before writing our own.
