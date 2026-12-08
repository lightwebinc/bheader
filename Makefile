# GOWORK=off everywhere on purpose: what is tested is what go.mod says, and
# go.mod says nothing but the standard library.

.PHONY: verify test vet fmt-check deps-check bheaderd

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

verify: fmt-check vet deps-check test

test:
	GOWORK=off go test -race -count=1 ./...

vet:
	GOWORK=off go vet ./...

# The daemon, into bin/: one static binary.
bheaderd:
	GOWORK=off CGO_ENABLED=0 go build -trimpath -ldflags "-X main.version=$(VERSION)" -o bin/bheaderd ./cmd/bheaderd

fmt-check:
	@test -z "$$(gofmt -l .)" || { echo "gofmt:"; gofmt -l .; exit 1; }

# The dependency set, asserted: none. A header tracker that every host runs
# should be something a person can read to the end, and a statically linked
# binary contains whatever it imports.
deps-check:
	@set -eu; \
	if [ -s go.sum ]; then echo "deps-check: go.sum is not empty: bheaderd imports only the standard library"; exit 1; fi; \
	mods=$$(GOWORK=off go list -m all | wc -l); \
	if [ "$$mods" != "1" ]; then echo "deps-check: bheaderd imports only the standard library, found:"; GOWORK=off go list -m all; exit 1; fi
