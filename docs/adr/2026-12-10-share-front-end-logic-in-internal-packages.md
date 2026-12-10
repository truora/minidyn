# Share front-end logic in internal packages and keep DynamoDB behavior in core

**Status:** Proposed

It stays Proposed while the #456 stack lands; the last pull request of the stack
flips it to Accepted.

## Context

Issue #456 asks to unify `server` and `aws-v2/client`. The two front ends are
two copies of one program: for each operation they map a request into `core`
types, call `core`, and map the answer back, each in its own SDK or JSON
shape.

[`2025-12-22-put-shared-behavior-in-core-behind-two-symmetric-front-ends.md`](2025-12-22-put-shared-behavior-in-core-behind-two-symmetric-front-ends.md)
(D2) says anything both front ends need goes in `core`, and that a front end
may only map SDK or JSON shapes. It lists the duplicated orchestration as a gap
(#243, #275) and leaves the two copies in place. Two things that D2 does not
say now matter:

- There is no place for code that both front ends need and that `core` must not
  have. `core` and `interpreter` do not import the AWS SDK
  ([`2022-09-23-keep-core-and-interpreter-free-of-aws-sdk-types.md`](2022-09-23-keep-core-and-interpreter-free-of-aws-sdk-types.md)),
  so a mapper that builds an SDK type, or the engine that holds a front end's
  tables, lock and test knobs, cannot go there. The only place left was a copy
  in each front end.
- Everything but the two front ends is unsupported API
  ([`2026-11-23-treat-core-and-internal-packages-as-unsupported-api.md`](2026-11-23-treat-core-and-internal-packages-as-unsupported-api.md)),
  so a new shared package may be `internal/`.

Measured on `2790309` with `go run ./tools/dupcount`: 1224 identical lines in
the functions that the two `client.go`, `mapper.go` and `capacity.go` files
have in common, after renaming the SDK and JSON types to one name. The same
mappers of table descriptions, items for the SDK and errors, and five generic
helpers (`withTableARN`, `listLengths`, `namesATableARN`, `tableNames`,
`batchTableNames`), are in both files, byte for byte or with a different output
type.

The rule has a limit that comes from the build. `server` must not depend on the
SDK client `github.com/aws/aws-sdk-go-v2/service/dynamodb`, which TinyGo cannot
build and the wasm build (`wasm/main.go`) imports `server` for. Until now only
convention kept it true; `go list -deps ./server` shows it today. A shared
package that `server` imports has the same limit.

The no-JSON-round-trip and no-new-allocation constraints come from #456 and
from D10 of `docs/architecture.md` (a performance argument needs a benchmark).
`aws-v2/client` has no parity run against DynamoDB Local: e2e runs `server`
only. Its safety net is its own unit tests and the differential test of
`server/differential_test.go`, which runs the same requests through both front
ends in process.

## Decision

Front ends map SDK and JSON shapes. Logic that both of them need and that is
not DynamoDB behavior lives in a package under `internal/`, which both import.
`core` still owns DynamoDB behavior.

- **`internal/sdkmap`** (this change): the code that turns minidyn's own types
  into the SDK's element types and back, the SDK errors, the helpers that
  read a table reference out of a request, and the helpers that map consumed
  capacity. From the SDK's `dynamodb` module it
  imports only `service/dynamodb/types` (and `smithy`), never the client package
  `service/dynamodb`, and a Go test under `tools/importguard` keeps `server` and
  `internal/sdkmap` that way. The
  mappers of whole requests (`CreateTable`, `UpdateTable`), which take
  `*dynamodb.X`, stay in `aws-v2/client`.
- **`internal/frontend`** (the next PR of #456): the engine that runs an
  operation over core types, with the state a client holds. It returns finished
  SDK errors by calling `sdkmap`.
- A behavior that DynamoDB defines (a validation, an order of checks, an error
  text, a limit) goes in `core` as before. A package under `internal/` never
  decides what DynamoDB answers.

Where the two front ends showed their callers a different result, the shared
code keeps each one's result at its boundary: `sdkmap` functions that differ
take an `Empty` that says what an empty map of items becomes (`nil` for `server`,
an empty map for `aws-v2/client`), and `aws-v2/client` keeps a thin wrapper
where it shows something `server` does not (an empty, non-nil list of local
secondary indexes, no `ItemCount` for them). Where the difference was only
internal, the shared code uses the form `server` had. The internal-only
differences are:

- An attribute definition without a type becomes a pointer to `""` (`aws-v2`
  mapped it to nil).
- An UpdateTable without index updates carries a nil list (`aws-v2` carried an
  empty one).
- A table description's `TableName` is a pointer to `""` when the name is empty
  (`aws-v2` mapped `""` to nil). It is unreachable: every description comes from
  a table whose name passed `core.ValidateTableName`.
- `IndexArn` and `IndexSizeBytes` of a global secondary index description are
  not mapped by the shared code (`server` never mapped them; `aws-v2` copied
  them from `types`). `core` never sets them, so the answer is the same, and
  mapping a field that nothing sets would hide a gap that the allowlist of
  `tools/parity-surface` records as "not emulated: deployment metadata". The
  four fields of the `types` index descriptions stay (`types/types.go`); whether
  to remove them is a separate decision.

`tools/parity-surface` reads `internal/sdkmap` as well as `server`, so a field
that only `sdkmap` sets counts as set.

The alternatives were considered and rejected:

- **`aws-v2/client` delegates to `server.Client`.** Every call would convert the
  SDK shape to the wire shape and back, a second conversion of every item,
  and `aws-v2` would import `server` and its HTTP code. It contradicts "no
  JSON round-trip overhead" in #456. (Reasoned in the design study of #456,
  not measured.)
- **One `Client[W Wire]` generic over the wire types.** It needs about fifteen
  accessors per operation, as many lines as the mapping it replaces, and a
  generic dictionary call on the hot path. (Reasoned in the design study of
  #456, not measured.)
- **Put the shared mappers in `core`.** `core` must stay free of SDK types.
- **Leave the copies and review them in pairs (D2 as written).** It is the
  state that issue #456 and the history in the 2025-12-22 ADR call a source of
  drift.

## Consequences

**Positive.** A mapper for a table description, an SDK item or an SDK error
exists once. Both front ends get a fix to it. The package has its own unit
tests, which also cover the two shapes of an empty map. The no-SDK-client rule
of `server` is tested instead of kept by habit.

**Negative.** A third place to look when a change touches the SDK shapes, and a
rule to remember: a mapper whose result a caller can see in one front end only
must not be unified without a decision (the differential test and the pin tests
of both front ends fail if it is). Both front ends still carry thin wrappers
(`mapKnownError`, `mapConditionCheckError`) so that their many call sites do not
change; they are removed when the engine takes the calls.

**Neutral.** The public API is unchanged, and so are the allocation counts of
`TestAllocationCounts`. D2's Gap (#243, #275) is not closed by this change: the
engine of the next PR is what removes the duplicated orchestration, and amends
D7, D12 and D13 where it moves the state, the consumed capacity and the test
knobs.

## References

- `internal/sdkmap` — the shared mappers
- `tools/importguard/guard_test.go` — the SDK client is not a dependency
- `tools/parity-surface/surface.go` — `surfacePackages`
- `docs/architecture.md` — D2
- [`2025-12-22-put-shared-behavior-in-core-behind-two-symmetric-front-ends.md`](2025-12-22-put-shared-behavior-in-core-behind-two-symmetric-front-ends.md)
- #456
