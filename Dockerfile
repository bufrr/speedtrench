# syntax=docker/dockerfile:1

# ------------------------------------------------------------------------------
# Stage 1: Builder (Rust 1.x / Debian Bookworm Slim, supports edition = "2024")
# ------------------------------------------------------------------------------
FROM rust:1-slim-bookworm AS builder

# Minimal native toolchain for `ring` and `zstd-sys` (TLS uses pure rustls; no OpenSSL;
# yellowstone-grpc-proto bundles its own vendored protoc binary).
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates gcc libc6-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /usr/src/speedtrench

# Cache dependency compilation layer before copying application source.
COPY Cargo.toml Cargo.lock okx_subscribe.json okx_subscribe_public.json ./
RUN mkdir -p src/bin \
    && printf 'pub fn _dummy() {}\n' > src/lib.rs \
    && printf 'fn main() {}\n' > src/bin/speedtrench.rs \
    && printf 'fn main() {}\n' > src/bin/pump_geyser_parser.rs \
    && printf 'fn main() {}\n' > src/bin/okx_ws_logger.rs \
    && cargo build --release --locked --bins \
    && rm -rf src \
       target/release/speedtrench \
       target/release/pump_geyser_parser \
       target/release/okx_ws_logger \
       target/release/deps/speedtrench* \
       target/release/deps/libspeedtrench* \
       target/release/deps/pump_geyser_parser* \
       target/release/deps/okx_ws_logger* \
       target/release/.fingerprint/speedtrench*

# Build the real release binaries.
COPY src ./src
RUN cargo build --release --locked --bins

# ------------------------------------------------------------------------------
# Stage 2: Minimal Non-Root Runtime
# ------------------------------------------------------------------------------
FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system speedtrench \
    && useradd --system --gid speedtrench --create-home --home-dir /home/speedtrench speedtrench

WORKDIR /app

COPY --from=builder /usr/src/speedtrench/target/release/speedtrench /usr/local/bin/speedtrench
COPY --from=builder /usr/src/speedtrench/target/release/pump_geyser_parser /usr/local/bin/pump_geyser_parser
COPY --from=builder /usr/src/speedtrench/target/release/okx_ws_logger /usr/local/bin/okx_ws_logger

COPY okx_subscribe.json okx_subscribe_public.json geysers.example.json ./

RUN mkdir -p /app/logs \
    && chown -R speedtrench:speedtrench /app

USER speedtrench

ENTRYPOINT ["speedtrench"]
CMD ["--help"]
