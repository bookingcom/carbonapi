GO ?= go

.PHONY: vendor build test
# Apply the compatibility patches in order after resolving dependencies.
vendor:
	$(GO) mod vendor
	@set -e; export GIT_CEILING_DIRECTORIES="$(abspath ..)"; \
		while IFS= read -r patch; do git apply "patches/$$patch"; done < patches/series

build:
	$(GO) build -mod=vendor -tags=slicelabels ./promapi/...

test:
	$(GO) test -mod=vendor -tags=slicelabels ./promapi/...
