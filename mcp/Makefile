.PHONY: test test-db image push

# sais-mcp, the image every AIStack MCP server runs (DEFAULT_IMAGE in
# operator/src/stack/mcp.rs names this tag).
IMAGE ?= ghcr.io/bartvanbenthem/sais-mcp
VERSION ?= v0.1.0
TEST_DATABASE_URL ?= postgres://app:test@127.0.0.1:55432/app

# Lints and unit tests; the store's tests are skipped without a database
test:
	cargo clippy --all-targets -- -D warnings
	cargo test

# Every test, the store's against PostgreSQL with pgvector in a container
test-db:
	podman rm -f sais-mcp-test-pg >/dev/null 2>&1 || true
	podman run -d --name sais-mcp-test-pg -e POSTGRES_USER=app -e POSTGRES_PASSWORD=test -p 55432:5432 \
	  docker.io/pgvector/pgvector:pg18 >/dev/null
	until podman exec sais-mcp-test-pg pg_isready -U app >/dev/null 2>&1; do sleep 1; done
	podman exec sais-mcp-test-pg psql -U app -c 'CREATE EXTENSION IF NOT EXISTS vector' >/dev/null
	SAIS_MCP_TEST_DATABASE_URL=$(TEST_DATABASE_URL) cargo test; \
	  status=$$?; podman rm -f sais-mcp-test-pg >/dev/null; exit $$status

image:
	docker build --build-arg VERSION=$(VERSION) -f Dockerfile -t $(IMAGE):$(VERSION) ..

# Push the image; the package must be public, or each location needs a pull secret
push: image
	docker push $(IMAGE):$(VERSION)
