FROM rust:1.99-slim-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY compat/ compat/
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,id=experiment-tracker-target,target=/src/target,sharing=locked \
    cargo build --locked --release -p trk-cli --bin trk && \
    install -s target/release/trk /usr/local/bin/trk

FROM debian:trixie-slim
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /usr/local/bin/trk /usr/local/bin/trk
COPY LICENSE /usr/share/doc/experiment-tracker/LICENSE
ENV TRK_MODE=file TRK_LISTEN=0.0.0.0:8080 TRK_DATA=/var/lib/trk
RUN install -d -o 10001 -g 10001 /var/lib/trk
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/trk"]
CMD ["serve"]
