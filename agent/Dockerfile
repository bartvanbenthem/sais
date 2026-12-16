# sais-agent, the coding-agent harness of an AIAgentRun. Build from the
# repository root:
#   docker build -f agent/Dockerfile -t sais-agent .
#
# The binary is static (musl, no TLS: it only talks to the stack inside the
# cluster), because the run's pod copies it into the tool image the sandbox
# runs in, whatever its libc. The image itself is the harness and the clone:
# git and CA certificates for https remotes.
FROM docker.io/library/rust:1.93-trixie AS build
ARG TARGETARCH=amd64
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY agent/ agent/
COPY operator/ operator/
COPY mcp/ mcp/
# workspace member: cargo needs its manifest to load the workspace
COPY demo/rag/ demo/rag/
RUN case "$TARGETARCH" in amd64) echo x86_64 ;; arm64) echo aarch64 ;; *) exit 1 ;; esac > /arch \
 && rustup target add "$(cat /arch)-unknown-linux-musl"
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p sais-agent --target "$(cat /arch)-unknown-linux-musl" \
 && cp "target/$(cat /arch)-unknown-linux-musl/release/sais-agent" /sais-agent

FROM docker.io/library/debian:trixie-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends git ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /sais-agent /sais-agent
USER 65532:65532
ENTRYPOINT ["/sais-agent"]
