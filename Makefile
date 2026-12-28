GO ?= go
GOBIN ?= $$($(GO) env GOPATH)/bin
GOLANGCI_LINT ?= $(GOBIN)/golangci-lint
GOLANGCI_LINT_VERSION ?= v2.15.0
GOFUMPT_VERSION ?= v0.11.0
REACHABILITY_OVERRIDE_PUBLIC ?= false
BATCHFACTOR_OVERRIDE_PUBLIC ?= 5
TEST_TIMEOUT ?= 30m

BINARY ?= envelope
BEE_MODULE := github.com/ethersphere/bee/v2

# Source directory of the bee module that is actually compiled in: the local
# checkout when go.mod has a replace directive (../bee), otherwise the module
# cache. The bee version metadata baked into the binary is read from there,
# so the node reports the bee build it was linked against.
BEE_DIR ?= $(shell $(GO) list -m -f '{{.Dir}}' $(BEE_MODULE))

BEE_API_VERSION ?= "$(shell grep '^  version:' $(BEE_DIR)/openapi/Swarm.yaml | awk '{print $$2}')"

# Bee's version: its latest git tag if BEE_DIR is a checkout, else the module
# version from go.mod (e.g. when built from the module cache).
VERSION ?= "$(shell git -C $(BEE_DIR) describe --tags --abbrev=0 2>/dev/null | cut -c2- || true)"
ifeq ($(VERSION),"")
VERSION := "$(shell $(GO) list -m -f '{{.Version}}' $(BEE_MODULE) | cut -c2-)"
endif
COMMIT_HASH ?= "$(shell git -C $(BEE_DIR) describe --long --dirty --always --match "" 2>/dev/null || true)"

LDFLAGS ?= -s -w \
-X $(BEE_MODULE).version="$(VERSION)" \
-X $(BEE_MODULE).commitHash="$(COMMIT_HASH)" \
-X $(BEE_MODULE)/pkg/api.Version="$(BEE_API_VERSION)" \
-X $(BEE_MODULE)/pkg/p2p/libp2p.reachabilityOverridePublic="$(REACHABILITY_OVERRIDE_PUBLIC)" \
-X $(BEE_MODULE)/pkg/postage/listener.batchFactorOverridePublic="$(BATCHFACTOR_OVERRIDE_PUBLIC)"

.PHONY: all
all: build vet lint test-race binary

.PHONY: binary
binary: export CGO_ENABLED=0
binary: dist FORCE
	$(GO) version
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o dist/$(BINARY) ./cmd/envelope

dist:
	mkdir $@

# Release binaries for the platforms bee ships, with a SHA256SUMS file listing
# them, in dist/release. Each one is built like `make binary`.
RELEASE_PLATFORMS ?= linux/amd64 linux/arm64 linux/arm darwin/amd64 darwin/arm64 windows/amd64

.PHONY: release-binaries
release-binaries: export CGO_ENABLED=0
release-binaries: export GOARM=7
release-binaries: dist FORCE
	mkdir -p dist/release
	set -e; files=; for p in $(RELEASE_PLATFORMS); do \
		os=$${p%/*}; arch=$${p#*/}; ext=; [ "$$os" = windows ] && ext=.exe; \
		f=$(BINARY)-$$os-$$arch$$ext; echo "build $$f"; \
		GOOS=$$os GOARCH=$$arch $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o dist/release/$$f ./cmd/envelope; \
		files="$$files $$f"; \
	done; \
	cd dist/release && sha256sum $$files > SHA256SUMS

.PHONY: build
build: export CGO_ENABLED=0
build:
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" ./...

# Compile every package for each release platform, without writing binaries,
# so a change that breaks one platform shows up before a release.
.PHONY: build-cross
build-cross: export CGO_ENABLED=0
build-cross: export GOARM=7
build-cross:
	set -e; for p in $(RELEASE_PLATFORMS); do \
		echo "build $$p"; GOOS=$${p%/*} GOARCH=$${p#*/} $(GO) build ./...; \
	done

# FUZZTIME is the time budget per fuzz target, FUZZMINIMIZETIME caps input
# minimization once a crasher is found. Override on the command line, e.g.
#   make fuzz FUZZTIME=1m FUZZPKG=./internal/envapi/...
FUZZTIME ?= 10s
FUZZMINIMIZETIME ?= 5s
FUZZPKG ?= ./...
FUZZFLAGS ?=

# Run every fuzz target for FUZZTIME each. Go only fuzzes one target per
# invocation, so enumerate the targets and run them sequentially. Failures are
# collected and reported at the end instead of stopping the whole run.
.PHONY: fuzz
fuzz:
	@set -u; \
	failed=""; \
	for pkg in $$($(GO) list $(FUZZPKG)); do \
		targets=$$($(GO) test -list '^Fuzz' $$pkg 2>/dev/null | grep '^Fuzz' || true); \
		for t in $$targets; do \
			echo "==> fuzzing $$t ($$pkg) for $(FUZZTIME)"; \
			$(GO) test $$pkg -run '^$$' -fuzz "^$$t$$" \
				-fuzztime=$(FUZZTIME) -fuzzminimizetime=$(FUZZMINIMIZETIME) $(FUZZFLAGS) \
				|| failed="$$failed $$pkg:$$t"; \
		done; \
	done; \
	if [ -n "$$failed" ]; then \
		echo "fuzz failures:$$failed"; \
		exit 1; \
	fi

# Replay the seed corpus and the regression fixtures committed under
# testdata/fuzz/ without generating new inputs.
.PHONY: fuzz-regression
fuzz-regression:
	$(GO) test -run '^Fuzz' $(FUZZFLAGS) $(FUZZPKG)

.PHONY: vet
vet:
	$(GO) vet ./...
	$(GO) vet -tags conformance ./test/...

.PHONY: format
format: formatter
	$(GOBIN)/gofumpt -l -w .

.PHONY: formatter
formatter:
	$(GOBIN)/gofumpt --version 2>/dev/null | grep -q '^$(GOFUMPT_VERSION) ' || GOBIN=$(GOBIN) $(GO) install mvdan.cc/gofumpt@$(GOFUMPT_VERSION)

.PHONY: lint
lint: linter
	$(GOLANGCI_LINT) run ./...

.PHONY: linter
linter:
	$(GOLANGCI_LINT) version --short 2>/dev/null | grep -qx '$(GOLANGCI_LINT_VERSION:v%=%)' || GOBIN=$(GOBIN) $(GO) install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

.PHONY: test
test:
ifdef cover
	$(GO) test -failfast -coverprofile=cover.out -v ./...
else
	$(GO) test -failfast -v ./...
endif

.PHONY: test-race
test-race:
ifdef cover
	$(GO) test -race -failfast -timeout $(TEST_TIMEOUT) -coverprofile=cover.out -v ./...
else
	$(GO) test -race -failfast -timeout $(TEST_TIMEOUT) -v ./...
endif

.PHONY: test-conformance
test-conformance: ## Run the conformance suite against BEE_API_URL (bee or the envelope).
	@test -n "$(BEE_API_URL)" || { echo "set BEE_API_URL, e.g. BEE_API_URL=http://127.0.0.1:1733 make test-conformance"; exit 1; }
	BEE_API_URL=$(BEE_API_URL) $(GO) test -tags conformance -count=1 -timeout $(TEST_TIMEOUT) -v ./test/conformance/...

.PHONY: test-conformance-node
test-conformance-node: binary ## Start an isolated node and run the suite against TARGET (bee, envelope or envelope-split; the last needs BEE_BIN, default ../bee/dist/bee).
	test/conformance/run.sh $(or $(TARGET),envelope)

BEE_BIN ?= ../bee/dist/bee

.PHONY: test-two-process
test-two-process: binary ## Test the start, stop and crash of bee (BEE_BIN) and the envelope as two processes.
	@test -x "$(BEE_BIN)" || { echo "$(BEE_BIN) not found: run make binary in the bee repository first"; exit 1; }
	BEE_BIN=$(abspath $(BEE_BIN)) ENVELOPE_BIN=$(abspath dist/$(BINARY)) $(GO) test -tags conformance -count=1 -timeout $(TEST_TIMEOUT) -v ./test/twoprocess/...

.PHONY: dev-node
dev-node: binary ## Start the conformance node (with GETH: dev chain, postage contract, funded account) and keep it up for manual tests.
	HOLD=1 test/conformance/run.sh envelope

.PHONY: clean
clean:
	$(GO) clean
	rm -f dist/$(BINARY)

FORCE:
