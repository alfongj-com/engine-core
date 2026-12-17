# Use cargo chef for dependency caching
FROM lukemathwalker/cargo-chef:latest-rust-1-trixie@sha256:1bebc79cf26788bd85a5c38e202cd116427ef486257a2d1000c910bec777bcdd AS chef
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config libssl-dev cmake \
    && rm -rf /var/lib/apt/lists/*
COPY rust-toolchain.toml ./
RUN rustup toolchain install --no-self-update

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
FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0 AS runtime

# Install required system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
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

# Disposable demo only. BuildKit skips this stage for a server build.
FROM runtime AS demo
USER root
ARG TARGETARCH
# Keep Redis and its dynamically linked libraries on the same Debian release.
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl python3 redis-server redis-tools \
    && rm -rf /var/lib/apt/lists/*
# Verify the platform-specific Foundry package before extracting its sole tool.
RUN set -eu; \
    case "$TARGETARCH" in \
        amd64) sum=f979928726c46b17c2aebd0e514670604cb63a7619b79a471fd4f306d2efdfe56b2b43bf00db8d49511a86a3612879605fb191279f77f37a1f361c644562184e ;; \
        arm64) sum=ca41c998538674147cfbdb2638a066f596430820a42d072d88738075d2ef998c7d98f7810cc7eaea33f9d61298b0ee4c1bc0a53cb4a559ef89a625cf8e85e005 ;; \
        *) echo "The demo supports Linux amd64 and arm64" >&2; exit 1 ;; \
    esac; \
    curl --fail --silent --show-error --retry 3 \
        "https://registry.npmjs.org/@foundry-rs/anvil-linux-$TARGETARCH/-/anvil-linux-$TARGETARCH-1.7.1.tgz" \
        --output /tmp/anvil.tgz; \
    echo "$sum  /tmp/anvil.tgz" | sha512sum -c -; \
    tar -xOzf /tmp/anvil.tgz package/bin/anvil > /usr/local/bin/anvil; \
    chmod 0755 /usr/local/bin/anvil; \
    rm /tmp/anvil.tgz; \
    mkdir /app/server; \
    ln -s ../configuration /app/server/configuration
COPY scripts/local_journal.py scripts/local_pool.py scripts/pool_fixture.py scripts/local_redis_tests.py scripts/local_solana_recovery.py /app/scripts/
USER appuser
RUN redis-server --version && redis-cli --version && anvil --version && python3 -B scripts/local_pool.py --help
ENTRYPOINT ["python3", "-B", "-u", "/app/scripts/local_pool.py", "--bin-dir", "/app"]

# Production images contain only the runtime stage.
FROM runtime AS production
