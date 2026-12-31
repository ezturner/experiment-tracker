# Front ends

Two codebases, three ways to run them. All use the same server API.

| Front end | Built with | Role |
| --- | --- | --- |
| Web | React and TypeScript | The main product |
| Native | Rust and Rune | Desktop first, then phones |
| Web test | The same Rune code, compiled to WASM | An experiment, served at `/wasm` |

## Screens for v1

1. **Runs table:** filter, sort, group and choose columns, smooth at 10,000 runs.
2. **Run page:** charts, config, summary, system metrics, console log and files.
3. **Compare:** overlay runs, show only the settings that differ, find the first step where they diverge.
4. **Tables and media:** browse examples and step through images over time.
5. **Artifacts:** versions and which runs made or used them.

## What makes it feel fast

- **The server does the heavy work.** A chart receives about as many points as it has pixels.
- **Binary data, not JSON,** for metric values.
- **All charts share one WebGL canvas.** Browsers keep only about 16 WebGL contexts alive, so one per chart fails: Plotly's charts went blank in our test. React handles layout only, never individual points.
- **Only visible panels load and draw.** Everything seen once is cached.
- **Without a GPU,** fall back to canvas with fewer lines, and say so on the page.
- **Keyboard first:** a command palette, and shortcuts to move between runs.
- **Every view is a link.** Filters, zoom and selected runs live in the URL.

## Large dashboards

Speed alone doesn't fix "clunky". With 4,000 metrics and 704 GPUs, the default view matters as much as the frame rate.

- **Never one chart per metric.** A new project opens on a short overview: loss, learning rate, gradient norm, throughput and anything alerting. Everything else is one search away.
- **Per-layer metrics fold into groups.** Names like `grad/norm/blocks.12.attn.w_o` differ only by number, so they become one chart with a layer axis. That turns 3,806 of Marin's metrics into 257 groups.
- **Ranks show as a band, not 64 lines.** The default is the median with a minimum-to-maximum band, plus any rank that stands out. The server precomputes the band, so 704 GPUs cost the same as 8. In our test 64 overlapping lines drew quickly but were an unreadable smear.
- **A heatmap over time** works for ranks, layers and histograms. It answers "which node is the odd one out?" in one chart.
- **Events are markers on every chart:** restarts, checkpoints, config changes, alerts and notes. A click opens the details.
- **Zooming fetches finer detail** in the background. The coarse line stays until it arrives, so the chart never blanks.
- **Charts zoom together,** and one pointer position shows on all of them.
- **Views are files.** A team can keep its overview in the repo, as `prime-rl` does today with code.

## Traces and flame graphs

- **Timeline:** open a trace in [Perfetto](https://perfetto.dev/docs), which is Apache 2.0 and can be [self-hosted and embedded](https://perfetto.dev/docs/visualization/embedding-the-ui). It loads the file in the browser, so we open one GPU at a time. We shouldn't write our own timeline.
- **Flame graph across GPUs:** this one is ours to build. It adds up every GPU in the step and can show only what differs between two GPUs, two steps or two runs.
- **From chart to trace:** a trace is a marker on the step it covers.
- **Traces are short and on request.** Recording roughly doubled the step time on our small test model, so it can't stay on.

## Measurements

The [scale benchmark](../benchmarks/scale/README.md) has the drawing measurements, and the [reference dashboard](architecture.md#reference-dashboard) sets the size to test against.

## Rune

What fits:
- One Rust codebase for macOS, Windows, Linux, iOS, Android and the web.
- Apps can run without a screen and save images, which suits automated tests and coding agents.
- `rune-kit` has line and bar charts to start from.

What to plan for:
- **Pre-release.** There are no tagged releases, so we pin a revision and schedule upgrades. It needs Rust 1.99.
- **No outside pull requests.** We can report bugs but not send fixes.
- **Its web version is experimental.** GPU drawing needs HTTPS unless the page is on localhost. A team opening `http://server:8080` would get the slower CPU renderer.
- **React code can't be reused** in it.

Keep Rune code to screens and input, with data fetching and chart math in a separate Rust crate. If Rune doesn't work out, the fallback is the React app in a desktop shell such as Tauri.

## Judging the WASM test

Build the runs table, run page and compare screen in both. Measure on the same data and machine:

| Measure | Why |
| --- | --- |
| Download size and time to first chart, uncached | WASM bundles can be large |
| Frame rate on the [reference dashboard](architecture.md#reference-dashboard), and with 10,000 table rows | Where GPU drawing should win |
| Text selection, find-in-page, screen readers | Usually weaker when a page is one canvas |
| Hours to build each screen | The cost we keep paying |

**Suggested rule:** React stays the main website unless WASM clearly wins on frame rate, stays close on load time, and has no serious accessibility gaps. The work isn't wasted either way, because the native app uses the same code.
