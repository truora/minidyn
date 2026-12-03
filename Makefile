# Minidyn — common test entrypoints from the repository root.

.PHONY: test e2e test-all wasm test-tinygo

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

# minidyn for JavaScript (see wasm/doc.go): minidyn.wasm and the wasm_exec.js that loads it.
wasm:
	mkdir -p $(WASM_OUT)
	$(TINYGO) build -target wasm -opt z -no-debug -o $(WASM_OUT)/minidyn.wasm ./wasm
	cp "$$($(TINYGO) env TINYGOROOT)/targets/wasm_exec.js" $(WASM_OUT)/

# Unit tests compiled by TinyGo, whose WebAssembly target has a 32-bit int. server and
# aws-v2/client are left out: their tests need the SDK's HTTP transport, which TinyGo can't build.
test-tinygo:
	$(TINYGO) test -target wasm ./types ./calculate-size ./capacity ./interpreter/... ./core ./wasm
