# Use cargo chef for dependency caching
FROM lukemathwalker/cargo-chef:latest-rust-1-trixie AS chef
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends \
    libudev-dev libusb-1.0-0-dev pkg-config libssl-dev clang cmake \
    && rm -rf /var/lib/apt/lists/*
COPY rust-toolchain.toml ./
RUN rustup show

# Public registry dependencies only; no private GitHub deploy key is required.

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
COPY --from=planner /app/recipe.json recipe.json

# Build dependencies - this is the caching Docker layer
RUN cargo chef cook --locked --release --recipe-path recipe.json

# Build application
COPY . .
RUN cargo build --locked --release -p thirdweb-engine --bins

# Runtime stage
FROM debian:trixie-slim AS runtime

# Install required system dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Server and offline administration binaries
COPY --from=builder /app/target/release/thirdweb-engine /app/thirdweb-engine
COPY --from=builder /app/target/release/engine-recovery /app/engine-recovery
COPY --from=builder /app/target/release/engine-pool /app/engine-pool

# Copy configuration files
COPY --from=builder /app/server/configuration /app/configuration

# Named volumes inherit these permissions on creation. Keep the binaries and
# configuration root-owned. Only the state and provisioning mounts need writes.
RUN useradd --system --user-group --shell /usr/sbin/nologin appuser \
    && install -d -m 0700 -o appuser -g appuser /app/data /app/keys
USER appuser

ENV APP_ENVIRONMENT=production
EXPOSE 3069
ENTRYPOINT ["/app/thirdweb-engine"]
