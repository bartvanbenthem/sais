# sais-mcp, the MCP server of an AIStack. Build from the repository root:
#   docker build -f mcp/Dockerfile -t sais-mcp .
FROM docker.io/library/rust:1.93-trixie AS build
WORKDIR /src
ARG VERSION=dev
COPY Cargo.toml Cargo.lock ./
COPY mcp/ mcp/
COPY operator/ operator/
# workspace members: cargo needs their manifests to load the workspace
COPY agent/ agent/
COPY demo/rag/ demo/rag/
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    VERSION=${VERSION} cargo build --release --locked -p sais-mcp \
 && cp target/release/sais-mcp /sais-mcp

# glibc as the build stage's (Debian 13)
FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /sais-mcp /sais-mcp
EXPOSE 8080 9090
USER nonroot:nonroot
ENTRYPOINT ["/sais-mcp"]
