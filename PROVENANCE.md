# Project origins and notices

## History

Experiment Tracker began in a broader ML tooling research repository.
This repository carries forward 18 commits covering the design, implementation,
benchmarks and interface tests. It retains the author and committer information,
dates, co-author credits and order of those changes.

The extraction moved the Cargo workspace to the root, grouped related experiments
under `benchmarks/` and `tools/`, and isolated the client interface in `compat/`.
It also edited historical specifications, paths, identifiers and some commit
messages. Commit IDs therefore differ from the source repository. The original
initialization, tooling survey and its merge are outside this history.

The benchmark snapshots retain the original build IDs and branch names.
They describe the source builds at the time of measurement. The sample generator
uses synthetic values and metric templates derived from public
[Marin training runs](spec/motivation.md#what-marins-runs-show). The runtime
counter in those templates uses a generic name here.

## Client interface

The Rust adapter was developed using the MIT-licensed Python client's source and
requests sent to a local test server. Its test cases exercise that request format.
The Python client runs separately and is not bundled. The
[compatibility specification](spec/compatibility.md) records the supported subset.

## Licensing

The project code and documentation are available under the [MIT License](LICENSE).
Dependencies retain their own terms. The files below ship under the SIL Open
Font License 1.1, with the corresponding notices in [the font directory](crates/trk-ui/fonts/).

| Files | Notice |
| --- | --- |
| `Inter-Regular.ttf` | [Inter Project Authors](crates/trk-ui/fonts/Inter-LICENSE.txt) |
| `JetBrainsMono-Regular.ttf` and `JetBrainsMono-Bold.ttf` | [JetBrains Mono Project Authors](crates/trk-ui/fonts/JetBrainsMono-OFL.txt) |
| `Symbols.ttf` | [Noto Emoji](crates/trk-ui/fonts/NotoEmoji-OFL.txt), copyright 2013 Google Inc. All Rights Reserved. |
| `Dingbats.ttf` | [Noto Sans Symbols 2](crates/trk-ui/fonts/NotoSansSymbols2-OFL.txt) |

The SVG icon sets bundled in [the icon directory](crates/trk-ui/icons/) are licensed separately (and embedded in Settings → Environment):

| Directory | Upstream & Version | License |
| --- | --- | --- |
| `crates/trk-ui/icons/lucide/` | [lucide-icons/lucide](https://github.com/lucide-icons/lucide) (`lucide-static` v1.98.0; portions derived from [Feather](https://feathericons.com/) © Cole Bemis, MIT) | [ISC License](crates/trk-ui/icons/lucide/LICENSE-ISC.txt) |
| `crates/trk-ui/icons/tabler/` | [tabler/tabler-icons](https://github.com/tabler/tabler-icons) (v3.x outline set) | [MIT License](crates/trk-ui/icons/tabler/LICENSE-MIT.txt) |
| `crates/trk-ui/icons/phosphor/` | [phosphor-icons/core](https://github.com/phosphor-icons/core) (v2.x regular set) | [MIT License](crates/trk-ui/icons/phosphor/LICENSE-MIT.txt) |
