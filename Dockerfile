# syntax=docker/dockerfile:1

FROM rust:1.99-slim-trixie AS build-base
WORKDIR /src

# Build the native `trk` server/CLI binary.
FROM build-base AS build-server
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY compat/ compat/
RUN --mount=type=cache,id=experiment-tracker-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=experiment-tracker-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=experiment-tracker-target-server,target=/src/target,sharing=locked \
    cargo build --locked --release -p trk-cli --bin trk && \
    install -s target/release/trk /usr/local/bin/trk

# Install wasm32 target and trunk in a dedicated layer cached across source changes.
FROM build-base AS web-toolchain
RUN --mount=type=cache,id=experiment-tracker-apt-cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,id=experiment-tracker-apt-lib,target=/var/lib/apt,sharing=locked \
    apt-get update && \
    apt-get install -y --no-install-recommends pkg-config libssl-dev
RUN rustup target add wasm32-unknown-unknown
RUN --mount=type=cache,id=experiment-tracker-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=experiment-tracker-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    cargo install --locked trunk

# Build the WebAssembly browser UI bundle with trunk.
FROM web-toolchain AS build-web
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY compat/ compat/
RUN --mount=type=cache,id=experiment-tracker-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=experiment-tracker-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=experiment-tracker-target-web,target=/src/target,sharing=locked \
    --mount=type=cache,id=experiment-tracker-trunk,target=/root/.cache/trunk \
    cd crates/trk-ui && trunk build --release --dist /usr/share/trk/web

# Minimal API-only runtime image (build with `--target runtime-api`).
FROM debian:trixie-slim AS runtime-api
COPY --from=build-server /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build-server /usr/local/bin/trk /usr/local/bin/trk
COPY LICENSE /usr/share/doc/experiment-tracker/LICENSE
ENV TRK_MODE=file TRK_LISTEN=0.0.0.0:8080 TRK_DATA=/var/lib/trk
RUN install -d -o 10001 -g 10001 /var/lib/trk
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/trk"]
CMD ["serve"]

# Default runtime image serving both the API and the built browser UI.
FROM runtime-api AS runtime
COPY --from=build-web /usr/share/trk/web /usr/share/trk/web
COPY crates/trk-ui/fonts/*.txt /usr/share/doc/experiment-tracker/fonts/
COPY crates/trk-ui/icons/lucide/LICENSE-ISC.txt /usr/share/doc/experiment-tracker/icons/lucide-LICENSE-ISC.txt
COPY crates/trk-ui/icons/tabler/LICENSE-MIT.txt /usr/share/doc/experiment-tracker/icons/tabler-LICENSE-MIT.txt
COPY crates/trk-ui/icons/phosphor/LICENSE-MIT.txt /usr/share/doc/experiment-tracker/icons/phosphor-LICENSE-MIT.txt
ENV TRK_WEB_DIR=/usr/share/trk/web
