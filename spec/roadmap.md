# Roadmap

Each step ends with something usable and a test that proves it.

| Step | Build | Done when |
| --- | --- | --- |
| **0. Remove the big unknowns** | A test suite that runs existing clients; `trk bench` and the [reference dashboard](architecture.md#reference-dashboard); a small Rune chart, native and WASM; five [user conversations](motivation.md#how-to-find-out) | The suite runs in CI against a stub. The reference sizes come from real users. Rune draws the reference dashboard smoothly on this machine, or we choose the fallback |
| **1. Useful to one person** | Rust server, the [data access layer](data-access.md) with SQLite, Postgres and our metric files, runs table, run page, compare, Docker image | A real training script logs through the adapter, and every stored value matches. SQLite and Postgres pass the same `trk store check`. The reference dashboard meets its targets while data is arriving |
| **2. More data types** | Media, tables, artifacts, resume, shared mode, project reads, trace files opened in Perfetto; the Helm chart | Hugging Face Trainer, Lightning and `prime-rl` examples pass without code changes. The chart installs on a clean k3s in CI |
| **3. Native logging** | Our Python client, every rank, disk-only mode, hardware sampling, restarts and forks shown as one line, a Levanter plugin, flame graphs across GPUs | Speed targets met, including the long run, and nothing lost across repeated `kill -9` tests |
| **4. Native and WASM** | Rune desktop app and the WASM build | The comparison in [front ends](frontends.md#judging-the-wasm-test) is written up |
| **5. Teams** | Accounts, share links, S3 storage, project import, sweeps | A small team moves a real project over |

After that: JavaScript, C and C++ clients, then phone apps.

**Later, on top of the recorded data:** answers to "why was this slow?" and "can I trust this result?"

## Main risks

| Risk | What we do about it |
| --- | --- |
| Protocol drift | Run real client tests after upgrades |
| We build a fast version of the wrong thing | "Clunky" is barely evidenced. Watch real users work before step 1 |
| Fast in a demo, slow in the product | The reference dashboard runs in CI from step 0 |
| "Whole thing" grows without end | The scope table is the limit. Additions replace something |
| Rune changes or stalls | Thin app, pinned version, Tauri fallback |
| Two front ends drift apart | React leads. Rune covers only the three core screens until step 4 is judged |
| Multi-node support is unproven | This machine has one GPU, so ranks can only be simulated. A real cluster run is needed before claiming it |
| Few people adopt trackers | Make trying it take one environment variable, and make leaving easy with plain Parquet files |

## Start here

Step 0's two test suites: one for compatibility, one for speed. They turn "basically drop-in" and "doesn't lock up" into lists of passing and failing checks, and everything after depends on those lists. The user conversations can run alongside.
