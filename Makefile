# Minidyn — common test entrypoints from the repository root.

.PHONY: test e2e test-all wasm test-tinygo site

# Unit tests: all packages except parity E2E (same scope as qa-engineer).
test:
	go test $$(go list ./... | grep -v '/e2e$$')

# Parity E2E tests (DynamoDB Local via testcontainers); JSON harness prints failures only.
e2e:
	go run ./tools/run-e2e

# Run unit tests then E2E parity tests.
test-all: test e2e

TINYGO ?= tinygo
WASM_OUT ?= dist

# TinyGo's wasm target runs the program on a fixed-size goroutine stack with no growth: 64 KiB by
# default, which a 150-clause condition or a 300-deep NOT chain overflows in the recursive
# walkers (#406). Each goroutine's stack is allocated whole, so this is the memory a goroutine
# takes in the browser; minidyn starts few.
TINYGO_STACK_SIZE ?= 1MB

# minidyn for JavaScript (see wasm/doc.go): minidyn.wasm and the wasm_exec.js that loads it.
wasm:
	mkdir -p $(WASM_OUT)
	$(TINYGO) build -target wasm -stack-size $(TINYGO_STACK_SIZE) -opt z -no-debug -o $(WASM_OUT)/minidyn.wasm ./wasm
	cp "$$($(TINYGO) env TINYGOROOT)/targets/wasm_exec.js" $(WASM_OUT)/

# Unit tests compiled by TinyGo, whose WebAssembly target has a 32-bit int. server and
# aws-v2/client are left out: their tests need the SDK's HTTP transport, which TinyGo can't build.
test-tinygo:
	$(TINYGO) test -target wasm -stack-size $(TINYGO_STACK_SIZE) ./types ./calculate-size ./capacity ./interpreter/... ./core ./internal/sdkmap ./internal/frontend ./wasm

SITE_OUT ?= site
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

# The browser playground (web/) with the engine, ready for any static file server, for example
# python3 -m http.server -d site. GitHub Pages publishes it (.github/workflows/pages.yml).
site:
	$(MAKE) wasm WASM_OUT=$(SITE_OUT)
	cp web/style.css web/app.js docs/logo.svg $(SITE_OUT)/
	sed 's|__MINIDYN_VERSION__|$(VERSION)|' web/index.html > $(SITE_OUT)/index.html
