# Test interaction before rendering

Keep the shared desktop and browser app introduced in `37618ce`. The device is mandatory in `crates/trk-ui/src/app.rs:232–242`, yet the app retains only capabilities and a meter. Pipelines already live with the renderer (`gpu/mod.rs:29–42,157–173`). Leave installation in `App::new` and extract an initializer accepting the egui context, `Gpu` and `Launch`. Pass optional CPU timing into frame logic (`app.rs:292–294,495–499`). Tests can then run real screens via `Context::run_ui` with a default meter and local data. Keep hardware parity tests for the shaders.

## Dispatch each action once

In `probe.rs`, Tab focused SQL on Runs. Enter opened the first run. Space opened SQL in the `slots.rs` control. The app consumes Enter before its focus guard returns (`app.rs:340–360`, `runs.rs:251–256`). Leave activation to focused buttons and handle list, palette and SQL submission in their owners. Test that Enter and Space open SQL without navigation. On Compare, palette Reset Zoom left `step=5..15` in the generated link while 0 cleared it (`chrome.rs:821,948`, `app.rs:408–409`). Share a screen-aware reset action. Keep browser shortcut suppression in `web.rs:72–79` and native window limits in `main.rs:135–140`.

## Bound renderer state by visible plots

In `slots.rs`, 72 successive Ctrl+K pins produced 73 nonempty callback IDs across two plot positions. Only 64 sources remained live with rendering disabled. The renderer separately retains each ID's source, padded copy and buffers (`gpu/curves.rs:147–187,242–251,445–450`). Memory pressure is inferred. No VRAM was measured.

Start with Run's slot index at `plot.rs:464` (`crates/trk-viz-scene/src/panels.rs:66–74`). Give Compare separate slot, side and difference keys, and Evals a key per column (`compare.rs:545,692`, `evals.rs:950`). Preserve source invalidation, shared compute passes and buffer reuse. Clearing every frame would defeat unchanged-frame upload suppression (`gpu/curves.rs:228–252`, `docs/guide.md:195`). Check that two fixed slots use two keys, a replaced source uploads fresh values and an unchanged frame uploads nothing.

Run `python3 target/architecture-review-0af86bf/run.py --extra slots` from the checkout root. It observes IDs and weak references at callback creation.
