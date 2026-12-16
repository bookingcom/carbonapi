GO ?= go

.PHONY: vendor build test
# Apply the compatibility patches in order after resolving dependencies.
vendor:
	$(GO) mod vendor
	@set -e; export GIT_CEILING_DIRECTORIES="$(abspath ..)"; \
		while IFS= read -r patch; do git apply "patches/$$patch"; done < patches/series
	@set -e; backend=$$($(GO) list -mod=mod -m -f '{{.Dir}}' github.com/go-graphite/go-carbon); \
		patch --batch --fuzz=0 -p1 < "$$backend/patches/vellum-builder-reuse.patch"; \
		patch --batch --fuzz=0 -p1 < "$$backend/patches/protobuf-json-stable-spacing.patch"

build:
	$(GO) build -mod=vendor -tags=slicelabels ./promapi/...
	$(GO) build -mod=vendor -tags=promreader -o promreader ./cmd/promreader

test:
	$(GO) test -mod=vendor -tags=slicelabels ./promapi/...
	$(GO) test -mod=vendor -tags=promreader ./cmd/promreader

.PHONY: prom-release-smoke
# Pass the binary directory as a test argument so Go never caches a release run.
prom-release-smoke:
	@set -eu; export GOWORK=off; \
	bins=$${PROM_RELEASE_SMOKE_BIN_DIR:-}; \
	if [ -z "$$bins" ]; then \
		bins=$$(mktemp -d "$${TMPDIR:-/tmp}/promreader-smoke.XXXXXXXX"); \
		trap 'rm -rf -- "$$bins"' EXIT; \
		$(GO) build -mod=vendor -tags=promreader -o "$$bins/promreader" ./cmd/promreader; \
	fi; \
	bins=$$(cd -- "$$bins" && pwd); \
	$(GO) test -mod=vendor -tags=promreader -v -timeout 10s -run '^TestPromReleaseSmoke$$' \
		./cmd/promreader -args -prom-release-smoke-bin-dir "$$bins"
