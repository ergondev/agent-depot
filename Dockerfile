# syntax=docker/dockerfile:1.7

# Multi-arch BuildKit Dockerfile for agent-depot.
# Supports linux/amd64 and linux/arm64 via native BuildKit builders or cross-compilation.

ARG RUST_IMAGE=rust:1.88-bookworm
ARG RUNTIME_IMAGE=debian:bookworm-slim

FROM ${RUST_IMAGE} AS builder

ARG TARGETARCH
WORKDIR /src

# Install build-time tools needed for protobuf compilation and native builds.
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        pkg-config \
        libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# Copy workspace manifests first to leverage Docker layer caching for dependencies.
COPY Cargo.toml Cargo.lock ./
COPY crates/agent-depot-proto/Cargo.toml crates/agent-depot-proto/Cargo.toml
COPY crates/agent-depot/Cargo.toml crates/agent-depot/Cargo.toml
COPY crates/agent-depot-server/Cargo.toml crates/agent-depot-server/Cargo.toml
COPY crates/agent-depot-cli/Cargo.toml crates/agent-depot-cli/Cargo.toml

# Copy actual sources (including proto definitions and build.rs) and build release binary.
COPY crates ./crates

RUN --mount=type=cache,target=/usr/local/cargo/registry,id=cargo-registry-${TARGETARCH} \
    --mount=type=cache,target=/usr/local/cargo/git,id=cargo-git-${TARGETARCH} \
    --mount=type=cache,target=/src/target,id=cargo-target-${TARGETARCH} \
    cargo build --release --locked --bin agent-depot \
    && cp /src/target/release/agent-depot /usr/local/bin/agent-depot \
    && strip /usr/local/bin/agent-depot

FROM ${RUNTIME_IMAGE} AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        git \
        tini \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 agent-depot \
    && useradd --system --uid 10001 --gid 10001 --home-dir /var/lib/agent-depot --shell /usr/sbin/nologin agent-depot \
    && mkdir -p \
        /var/lib/agent-depot/mirrors \
        /var/lib/agent-depot/worktrees \
        /var/lib/agent-depot/icons \
        /var/lib/agent-depot/cache \
        /var/lib/agent-depot/queue \
        /etc/agent-depot \
    && chown -R 10001:10001 /var/lib/agent-depot /etc/agent-depot

COPY --from=builder --chown=0:0 --chmod=0755 /usr/local/bin/agent-depot /usr/local/bin/agent-depot

ENV AGENT_DEPOT_HTTP_BIND=0.0.0.0:8080 \
    AGENT_DEPOT_GRPC_BIND=0.0.0.0:9090 \
    AGENT_DEPOT_DATA_DIR=/var/lib/agent-depot \
    AGENT_DEPOT_MIRRORS_DIR=/var/lib/agent-depot/mirrors \
    AGENT_DEPOT_WORKTREES_DIR=/var/lib/agent-depot/worktrees \
    AGENT_DEPOT_ICONS_DIR=/var/lib/agent-depot/icons \
    AGENT_DEPOT_CACHE_DIR=/var/lib/agent-depot/cache \
    AGENT_DEPOT_LOG_FORMAT=json \
    AGENT_DEPOT_METRICS_ENABLED=true

VOLUME ["/var/lib/agent-depot"]

# HTTP (API, health probes, /metrics, webhooks, caches, LFS, optional POST /mcp)
EXPOSE 8080
# gRPC (DepotService)
EXPOSE 9090

USER 10001:10001
WORKDIR /var/lib/agent-depot

ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/agent-depot"]
CMD ["serve"]
