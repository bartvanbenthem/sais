# sais-operator, with the helm CLI the platform controller installs operators with.
# Build from the repository root:  docker build -t sais-operator .
FROM docker.io/library/rust:1.93-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY operator/ operator/
COPY mcp/ mcp/
# workspace members: cargo needs their manifests to load the workspace
COPY agent/ agent/
COPY demo/rag/ demo/rag/
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p sais-operator \
 && cp target/release/sais-operator /sais-operator

FROM docker.io/library/debian:trixie-slim AS helm
ARG HELM_VERSION=v4.3.3
ARG TARGETARCH=amd64
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \
 && curl -fsSL https://get.helm.sh/helm-${HELM_VERSION}-linux-${TARGETARCH}.tar.gz | tar -xz -C /tmp \
 && mv /tmp/linux-${TARGETARCH}/helm /helm

# glibc as the build stage's (Debian 13); CA certificates for chart repositories
FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /sais-operator /sais-operator
COPY --from=helm /helm /usr/local/bin/helm
ENV SAIS_HELM=/usr/local/bin/helm HOME=/tmp
EXPOSE 8080 9090
USER nonroot:nonroot
ENTRYPOINT ["/sais-operator"]
