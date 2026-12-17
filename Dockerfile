# syntax=docker/dockerfile:1

# ------------------------------------------------------------------------------
# Stage 1: Builder (Rust 1.x / Debian Bookworm Slim, supports edition = "2024")
# ------------------------------------------------------------------------------
FROM rust:1-slim-bookworm AS builder

# Native toolchain for `ring`, `zstd-sys`, and `btls-sys` (BoringSSL + bindgen) across amd64 & arm64
# (yellowstone-grpc-proto bundles vendored protoc).
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates build-essential pkg-config cmake git clang libclang-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /usr/src/speedtrench

# Cache third-party dependency compilation layer before copying application source.
COPY Cargo.toml Cargo.lock okx_subscribe.json okx_subscribe_public.json ./
RUN mkdir -p src/bin \
    && printf 'pub fn _dummy() {}\n' > src/lib.rs \
    && printf 'fn main() {}\n' > src/bin/speedtrench.rs \
    && printf 'fn main() {}\n' > src/bin/pump_geyser_parser.rs \
    && printf 'fn main() {}\n' > src/bin/okx_ws_logger.rs \
    && printf 'fn main() {}\n' > src/bin/gmgn_ws_logger.rs \
    && printf 'fn main() {}\n' > src/bin/evm_pending_logger.rs \
    && printf 'fn main() {}\n' > src/bin/evm_logs_logger.rs \
    && cargo build --release --locked --bins \
    && rm -rf src

# Build the real release binaries and verify none of them are dummy stubs.
COPY src ./src
RUN touch src/lib.rs src/bin/*.rs \
    && cargo clean -p speedtrench --release \
    && cargo build --release --locked --bins \
    && target/release/speedtrench sol --help | grep -q -- '--geyser' \
    && target/release/speedtrench sol --help | grep -q -- '--shred' \
    && target/release/speedtrench bsc --help | grep -q -- '--rpc' \
    && target/release/speedtrench shred --help | grep -q -- '--shred' \
    && target/release/pump_geyser_parser --help | grep -q -- '--geyser' \
    && target/release/pump_geyser_parser --help | grep -q -- '--shred' \
    && target/release/okx_ws_logger --help | grep -q -- '--ws-url' \
    && target/release/gmgn_ws_logger --help | grep -q -- '--chain' \
    && target/release/evm_pending_logger --help | grep -q -- '--launchpad' \
    && target/release/evm_logs_logger --help | grep -q -- '--launchpad'

# ------------------------------------------------------------------------------
# Stage 2: Test target (`docker build --target tester .`)
# ------------------------------------------------------------------------------
FROM builder AS tester
COPY geysers.example.json bsc_rpcs.example.json ./
RUN cargo test --release --locked

# ------------------------------------------------------------------------------
# Stage 3: Minimal Runtime
# ------------------------------------------------------------------------------
FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libstdc++6 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /usr/src/speedtrench/target/release/speedtrench /usr/local/bin/speedtrench
COPY --from=builder /usr/src/speedtrench/target/release/pump_geyser_parser /usr/local/bin/pump_geyser_parser
COPY --from=builder /usr/src/speedtrench/target/release/okx_ws_logger /usr/local/bin/okx_ws_logger
COPY --from=builder /usr/src/speedtrench/target/release/gmgn_ws_logger /usr/local/bin/gmgn_ws_logger
COPY --from=builder /usr/src/speedtrench/target/release/evm_pending_logger /usr/local/bin/evm_pending_logger
COPY --from=builder /usr/src/speedtrench/target/release/evm_logs_logger /usr/local/bin/evm_logs_logger

COPY okx_subscribe.json okx_subscribe_public.json geysers.example.json bsc_rpcs.example.json ./

RUN mkdir -p /app/logs

# Optional default ports for raw Solana UDP shreds ingestion (`speedtrench sol --shred`)
# and 2-port head-to-head shred comparison (`speedtrench shred`, e.g. 8001 vs 8002).
# For high-PPS live shreds or multicast, prefer `--network host` over bridged UDP NAT.
EXPOSE 8001/udp 8002/udp

ENTRYPOINT ["speedtrench"]
CMD ["--help"]
