# Roadmap

Each step ends with something usable and a test that proves it.

| Step | Build | Done when |
| --- | --- | --- |
| **0. Remove the big unknowns** | A test suite that runs existing clients; a small Rune chart, native and WASM | The suite runs in CI against a stub. Rune draws 100 lines smoothly on this machine, or we choose the fallback |
| **1. Useful to one person** | Rust server, storage, runs table, run page, compare | A real training script logs through the adapter, and every stored value matches |
| **2. More data types** | Media, tables, artifacts, resume, shared mode, project reads | Hugging Face Trainer and Lightning examples pass without code changes |
| **3. Native logging** | Our Python client, every rank, disk-only mode, hardware sampling | Speed targets met, and nothing lost across repeated `kill -9` tests |
| **4. Native and WASM** | Rune desktop app and the WASM build | The comparison in [front ends](frontends.md#judging-the-wasm-test) is written up |
| **5. Teams** | Accounts, share links, S3 storage, project import, sweeps | A small team moves a real project over |

After that: JavaScript, C and C++ clients, then phone apps.

**Later, on top of the recorded data:** answers to "why was this slow?" and "can I trust this result?"

## Main risks

| Risk | What we do about it |
| --- | --- |
| Protocol drift | Run real client tests after upgrades |
| "Whole thing" grows without end | The scope table is the limit. Additions replace something |
| Rune changes or stalls | Thin app, pinned version, Tauri fallback |
| Two front ends drift apart | React leads. Rune covers only the three core screens until step 4 is judged |
| Multi-node support is unproven | This machine has one GPU, so ranks can only be simulated. A real cluster run is needed before claiming it |
| Few people adopt trackers | Make trying it take one environment variable, and make leaving easy with plain Parquet files |

## Start here

Step 0's test suite. It turns "basically drop-in" into a list of passing and failing checks, and everything after it depends on that list.
