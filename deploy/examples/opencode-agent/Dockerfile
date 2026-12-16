# OpenCode (https://opencode.ai) as an AIAgent's own image: `spec.image`
# instead of the built-in harness. Build from this folder:
#   docker build -t ghcr.io/<you>/sais-opencode:dev deploy/examples/opencode-agent
#
# The run's pod starts it in /workspace (the clone) as a non-root user with a
# writable root and HOME=/tmp. entrypoint.sh turns the SAIS_* / OPENAI_* /
# MCP_* environment into an OpenCode config, runs the task, and publishes the
# result.
FROM docker.io/library/node:22-trixie-slim
# Pin a version you have tested; `latest` follows OpenCode's releases.
ARG OPENCODE_VERSION=latest
RUN apt-get update \
 && apt-get install -y --no-install-recommends git ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && npm install --global "opencode-ai@${OPENCODE_VERSION}" \
 && npm cache clean --force
COPY entrypoint.sh /usr/local/bin/sais-opencode
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/sais-opencode"]
