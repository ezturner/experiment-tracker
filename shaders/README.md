# GPU Compute Shaders (`rust-gpu` → SPIR-V → WGSL)

`crates/trk-shaders/generated/*.wgsl` are committed artifacts consumed at runtime by
`trk-ui` (`eframe` / `wgpu 30` / `naga 30`) and validated in workspace CI by `cargo test -p trk-shaders`
against `naga 30` with `Capabilities::empty()`.

## Reproducing `generated/*.wgsl` from a clean checkout

`shaders/build-shaders` is an offline generator workspace (not part of the root Cargo workspace).
It compiles `shaders/trk-gpu-kernels` with a sibling `rust-gpu` checkout:

- **Repository:** `https://github.com/Rust-GPU/rust-gpu` (fork: `git@github.com:ezturner/rust-gpu.git`)
- **Pinned commit:** `251620a2e9ac5c5c9d5470247ca4afedb3192c38`
- **Shader compiler toolchain:** `nightly-2026-09-25` (set in `build-shaders/src/main.rs`)
- **Generator toolchain:** `1.99.0` (set in `build-shaders/rust-toolchain.toml`)

```sh
# From the parent directory of this repository:
git clone https://github.com/Rust-GPU/rust-gpu.git ../rust-gpu
git -C ../rust-gpu checkout 251620a2e9ac5c5c9d5470247ca4afedb3192c38
cargo +nightly-2026-09-25 build --manifest-path ../rust-gpu/Cargo.toml --release -p rustc_codegen_spirv

# Regenerate WGSL + SPIR-V into crates/trk-shaders/generated/:
cargo run --manifest-path shaders/build-shaders/Cargo.toml

# Verify emitted WGSL parses and validates against the workspace's runtime `naga 30`:
cargo test --locked -p trk-shaders
```

> **Note on `naga` versions:** `build-shaders` currently translates SPIR-V → WGSL with `naga 31`
> while `eframe 0.38` / `trk-shaders` validate and run WGSL on `naga 30`. Always run
> `cargo test --locked -p trk-shaders` after regenerating shaders to confirm `naga 30` compatibility.
