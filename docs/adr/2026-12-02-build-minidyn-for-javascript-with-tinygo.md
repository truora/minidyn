# Build minidyn for JavaScript with TinyGo, as a thin adapter over the server

**Status:** Accepted

## Context

minidyn runs inside Go processes: users import `aws-v2/client` or `server`. A
browser page or a Node.js program has no way to use it, short of starting a Go
process and talking HTTP to it. A browser playground for minidyn (#358) needs
the engine inside the page, with no server.

Go compiles to WebAssembly in two ways:

- The gc toolchain (`GOOS=js GOARCH=wasm`) builds a module of **9.6 MB**
  (2.5 MB gzipped) for a program that serves the DynamoDB JSON API through the
  `server` package.
- TinyGo 0.45 builds the same program to **2.0 MB** (755 KB gzipped) with
  `-panic trap`, or 2.6 MB (893 KB gzipped) keeping panic messages. It removes
  nearly all of the AWS SDK, which `server` uses only for types.

A prototype ran 13 calls (table creation, writes, reads, a query with a filter,
a conditional update, a cancelled transaction and error cases) through both
builds and got byte-identical responses.

TinyGo differs from gc in two ways that matter here:

- Its WebAssembly target has a 32-bit `int`. Number parsing wrapped there until
  #355 made it compute in 64 bits; CI now runs the unit tests with
  `GOARCH=386` to keep it that way.
- It cannot build the SDK's HTTP transport, so the tests of `server` and
  `aws-v2/client`, which use the SDK client, do not compile under it.

## Decision

A new command package, `wasm/`, built only for `js && wasm`, registers one
global JavaScript function:

```
minidynHandle(target, body) -> {status, body}
```

It turns each call into an HTTP POST with that `X-Amz-Target` and body, runs it
through one `server.Server`, and returns the status and response body that
`ServeHTTP` wrote. DynamoDB JSON goes in and comes out unchanged, and the
answers are the `server` front end's answers: the adapter adds no behavior, so
D2 holds.

The supported build is TinyGo (`make wasm`). The module keeps panic messages:
the 140 KB (gzipped) they cost is worth a readable failure in a page.

CI tests the adapter under both toolchains (`GOOS=js` run in Node, and
`tinygo test`), runs the unit tests of `types`, `calculate-size`, `capacity`,
`interpreter/...` and `core` under TinyGo, and builds the module. TinyGo and Binaryen (whose
`wasm-opt` TinyGo needs) are pinned by version and checksum.

The alternatives were considered and rejected:

- **The gc toolchain.** About four times larger for the same behavior, which
  matters for a page that downloads the engine on every visit.
- **A JavaScript API shaped like the AWS SDK** (`putItem({...})` and so on).
  It would duplicate the request and response mapping that `server` already
  owns and tests. The JSON API is what DynamoDB itself speaks, and a page can
  wrap it in a few lines, or route the AWS SDK for JavaScript to it through a
  custom request handler.
- **A `server.Handle(op, body)` method** so the adapter needs no
  `http.Request`. It would change the supported `server` API to save about 20
  lines of adapter, and the fake request costs nothing measurable.
- **Calling `core` directly from the adapter.** It would bypass the mapping
  and the front-end checks that `server` does (D2), and the answers would drift
  from the HTTP server's.

## Consequences

**Positive.** minidyn runs in any JavaScript runtime with WebAssembly, with
DynamoDB's own request and response format. The playground (#358) and other
tools can embed it. The TinyGo test run catches code that only works with a
64-bit `int` or with gc-only runtime behavior.

**Negative.** A TinyGo release must support the Go version in `go.mod` before
minidyn can move to that Go version and keep the browser build. TinyGo builds
are slower (about 2 minutes for the test run in CI). The tests of `server` and
`aws-v2/client` do not run under TinyGo, so a TinyGo-only bug in the mapping
code would only show in the adapter's tests through the whole stack.

**Neutral.** `wasm/` is a program, not a Go API: no package imports it, and
its contract is the JavaScript function above. The gc toolchain skips the
package (all its files are `js && wasm`), so `go build ./...`, the coverage
gate and golangci-lint do not see it; CI vets it with `GOOS=js`. Allocation
tests are tagged `!tinygo`, because they measure gc's allocator.

## References

- `wasm/main.go` — the adapter
- `wasm/main_test.go` — its tests, run with both toolchains
- `Makefile` — `wasm` and `test-tinygo`
- `.github/workflows/go.yml` — the `wasm` and `test-32bit` jobs
- `docs/architecture.md` — section 1 (layers) and D2
- #355 (32-bit numbers), #357 (this decision), #358 (the playground)
