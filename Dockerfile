# syntax=docker/dockerfile:1

FROM rust:1.99.0-slim-trixie@sha256:2752b332db73fdbb7dc576f06c82ed1f312005784ef913d7e04a28f5f55dc581 AS build-base
WORKDIR /src
ENV CARGO_INCREMENTAL=0
COPY rust-toolchain.toml ./

# Install pinned cargo-chef once in a dedicated stage cached across all source changes.
FROM build-base AS chef
RUN --mount=type=cache,id=experiment-tracker-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=experiment-tracker-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    cargo install --locked cargo-chef --version 0.1.79

# Compute the workspace dependency recipe; recipe.json only changes when manifests or Cargo.lock change.
FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY compat/ compat/
RUN cargo chef prepare --recipe-path recipe.json

# Pre-compile native server dependencies into a cacheable layer. BuildKit does not export
# --mount=type=cache to remote/GHA caches, so both the Cargo registry and target/ live in this
# layer to keep dependency fingerprints and mtimes intact in `build-server`.
FROM chef AS cook-server
COPY --from=planner /src/recipe.json recipe.json
RUN cargo chef cook --release --locked --package trk-cli --bin trk --features sqlite,cloud-storage --recipe-path recipe.json && \
    rm -rf /usr/local/cargo/registry/cache

# Build the native `trk` server/CLI binary. Clean /src/target at the end so mode=max GHA cache
# does not export ~500 MB of per-commit workspace artifacts on every main push.
FROM cook-server AS build-server
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY compat/ compat/
RUN cargo build --locked --release -p trk-cli --bin trk --features sqlite,cloud-storage && \
    install -s target/release/trk /usr/local/bin/trk && \
    rm -rf /src/target

# Install wasm32 target and pinned trunk in a dedicated layer cached across source changes.
FROM build-base AS web-toolchain
RUN --mount=type=cache,id=experiment-tracker-apt-cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,id=experiment-tracker-apt-lib,target=/var/lib/apt,sharing=locked \
    apt-get update && \
    apt-get install -y --no-install-recommends pkg-config libssl-dev
RUN rustup target add wasm32-unknown-unknown
COPY --from=chef /usr/local/cargo/bin/cargo-chef /usr/local/cargo/bin/cargo-chef
RUN --mount=type=cache,id=experiment-tracker-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=experiment-tracker-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    cargo install --locked trunk --version 0.22.3
# Pre-compile WebAssembly UI dependencies into a cacheable layer.
FROM web-toolchain AS cook-web
COPY --from=planner /src/recipe.json recipe.json
RUN cargo chef cook --profile web-release --locked --target wasm32-unknown-unknown --package trk-ui --bin trk-ui --recipe-path recipe.json && \
    rm -rf /usr/local/cargo/registry/cache

# Build the WebAssembly browser UI bundle with trunk.
FROM cook-web AS build-web
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY compat/ compat/
RUN --mount=type=cache,id=experiment-tracker-trunk,target=/root/.cache/trunk \
    cd crates/trk-ui && trunk build --release --locked --cargo-profile web-release --dist /usr/share/trk/web && \
    rm -rf /src/target

# Minimal API-only runtime image (build with `--target runtime-api`).
FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979 AS runtime-api
COPY --from=build-server /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build-server /usr/local/bin/trk /usr/local/bin/trk
COPY LICENSE /usr/share/doc/experiment-tracker/LICENSE
ENV TRK_MODE=file TRK_LISTEN=0.0.0.0:8080 TRK_DATA=/var/lib/trk
RUN install -d -o 10001 -g 10001 /var/lib/trk
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/trk"]
CMD ["serve"]

# Opt-in operational and disaster-recovery image (build with `--target runtime-ops`).
# Intended for Kubernetes `backup-cronjob.yaml` and disaster recovery jobs needing PostgreSQL 17
# `pg_dump` / `pg_restore` and `sqlite3` alongside `/usr/local/bin/trk` and CA certificates.
# Placed before `runtime` so `docker build .` without `--target` still builds the minimal `runtime` image.
FROM runtime-api AS runtime-ops
USER root
RUN groupadd --gid 10001 trk && \
    useradd --uid 10001 --gid 10001 --home-dir /var/lib/trk --no-create-home --shell /usr/sbin/nologin trk && \
    apt-get update && \
    apt-get install -y --no-install-recommends postgresql-client-17 sqlite3 && \
    rm -rf /var/lib/apt/lists/*
USER 10001:10001

# Default runtime image serving both the API and the built browser UI.
FROM runtime-api AS runtime
COPY --from=build-web /usr/share/trk/web /usr/share/trk/web
COPY crates/trk-ui/fonts/*.txt /usr/share/doc/experiment-tracker/fonts/
COPY crates/trk-ui/icons/lucide/LICENSE-ISC.txt /usr/share/doc/experiment-tracker/icons/lucide-LICENSE-ISC.txt
COPY crates/trk-ui/icons/tabler/LICENSE-MIT.txt /usr/share/doc/experiment-tracker/icons/tabler-LICENSE-MIT.txt
COPY crates/trk-ui/icons/phosphor/LICENSE-MIT.txt /usr/share/doc/experiment-tracker/icons/phosphor-LICENSE-MIT.txt
ENV TRK_WEB_DIR=/usr/share/trk/web
