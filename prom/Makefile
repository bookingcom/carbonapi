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
