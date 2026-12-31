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
- **Charts draw on canvas or WebGL.** React handles layout only, never individual points.
- **Only visible panels load.** Everything seen once is cached.
- **Keyboard first:** a command palette, and shortcuts to move between runs.
- **Every view is a link.** Filters, zoom and selected runs live in the URL.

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
| Frame rate with 100 lines, and with 10,000 table rows | Where GPU drawing should win |
| Text selection, find-in-page, screen readers | Usually weaker when a page is one canvas |
| Hours to build each screen | The cost we keep paying |

**Suggested rule:** React stays the main website unless WASM clearly wins on frame rate, stays close on load time, and has no serious accessibility gaps. The work isn't wasted either way, because the native app uses the same code.
