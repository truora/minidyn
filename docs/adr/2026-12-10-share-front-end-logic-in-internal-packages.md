# Share front-end logic in internal packages and keep DynamoDB behavior in core

**Status:** Accepted

It stayed Proposed while the #456 stack landed; the last pull request of the
stack flipped it to Accepted.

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
- Two Accepted ADRs put state in each front end's `Client`:
  [`2026-06-18-keep-test-knobs-in-the-front-end-clients.md`](2026-06-18-keep-test-knobs-in-the-front-end-clients.md)
  (the test knobs live in each `Client`) and
  [`2026-11-11-hold-one-client-lock-per-public-operation.md`](2026-11-11-hold-one-client-lock-per-public-operation.md)
  (each `Client` has one lock). This ADR amends where that state lives: the knob
  state and the lock move from each `Client` into the engine that both hold. What
  stands in them is one lock per public operation, held for the whole call; the
  meaning of each knob and the points of a request where it is checked; and that
  `core` never reads client state.
- Everything but the two front ends is unsupported API
  ([`2026-11-23-treat-core-and-internal-packages-as-unsupported-api.md`](2026-11-23-treat-core-and-internal-packages-as-unsupported-api.md)),
  so a new shared package may be `internal/`.

Measured on `2790309` with `go run ./tools/dupcount` (tool removed in #483,
after the measurements of step 1): 1224 identical lines in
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

- **`internal/sdkmap`**: the code that turns minidyn's own types
  into the SDK's element types and back, the SDK errors, the helpers that
  read a table reference out of a request, and the helpers that map consumed
  capacity. From the SDK's `dynamodb` module it
  imports only `service/dynamodb/types` (and `smithy`), never the client package
  `service/dynamodb`, and a Go test under `tools/importguard` keeps `server` and
  `internal/sdkmap` that way. The
  mappers of whole requests (`CreateTable`, `UpdateTable`), which take
  `*dynamodb.X`, stay in `aws-v2/client`.
- **`internal/frontend`**: the engine that runs an operation over core types,
  with the state a client holds. Each front end's `Client` holds one unexported
  `*frontend.Engine` (it does not embed it), and the engine owns what each
  client used to own a copy of: the tables, the client lock (D7), failure
  emulation (global, per table, per index), the storage of the
  `EmulateUnprocessedItems` predicates, the index activation delay,
  the `ClientRequestToken` ledger and its clock, and the language and
  native interpreters (D13). The table operations (`CreateTable`,
  `UpdateTable`, `DeleteTable`, `DescribeTable`, `ListTables`, `ClearTable`,
  `ClearAllTables`, `Reset`), the single-item operations (`PutItem`, `GetItem`,
  `UpdateItem`, `DeleteItem`), the searches (`Query`, `Scan`), the transactions
  (`TransactWriteItems`, `TransactGetItems`) and the batches (`BatchWriteItem`,
  `BatchGetItem`) run in it. No operation of the engine leaves the lock to its
  caller: a batch applies its requests itself.
  It takes and returns `core` and `types` values; each front end maps its
  request into them (`aws-v2/client` keeps the mappers of `CreateTable` and
  `UpdateTable`, which take `*dynamodb.X`) and maps the description, the item or
  the consumed capacity back. It returns finished SDK errors by calling `sdkmap`
  at the points where the front ends mapped them before, with an `Empty` that is
  an option of the engine, and the front ends pass them through. A
  `ResourceInUseException` is built where it was built before, in `CreateTable`.
  A single-item operation takes its request in two parts: a `frontend.Request`
  with what the checks before the table read (the table name, the text of
  `ReturnConsumedCapacity`, whether a names or values map was sent as `{}`,
  whether an expression was sent), and a function that maps the rest. The engine
  calls the function once the table is found, so a request that fails an
  earlier check is not mapped, as before. The function is a parameter, not a
  field of the request, and the engine receives the mapped request by value: the
  inputs of `server` stay on its stack (`go build -gcflags=-m` says so, and
  `TestAllocationCounts` pins the counts). The answer goes the other way
  through a second function, `done`, which the engine calls under the client
  lock with a `frontend.Result` (the item, which can be the stored one, and the
  `*capacity.Consumed`): the front end maps it there and keeps no reference to
  it, so a concurrent writer never races with the mapping. Both functions are
  front-end code that runs under the engine lock, so they must not call the
  engine. The engine sets the `TableName` and the `ReturnConsumedCapacity` of
  the mapped input from the `Request`, so `server`'s functions do not map them.
  What depends on a map sent as `{}` travels in the `Request`, read from the
  SDK's map before it is mapped, so the engine does not depend on the form a
  mapper gives an empty map: `server` keeps `{}`, and `aws-v2/client` still turns
  it into `nil` to execute, as its mapper pins say, with no visible difference
  (its mappers also still map the two fields above, which the engine then
  sets again; both are left for a follow-up after the #456 stack, because
  the pinned mapper tests would need assertion edits).
  An operation over several items (a transaction or a batch) is mapped once.
  The front end has one function that maps the whole
  request into `core` values, in request order: a `[]core.TransactWriteOp`
  for `TransactWriteItems` (each operation carries the `Index` of its item, so
  an item with no operation or with two is kept for the engine to reject), and
  a `[]frontend.TransactGetEntry` for `TransactGetItems`, whose keys are
  mapped by a `key` function, one entry at a time, in the engine's walk. Map
  once means at most once, and never earlier than the old code first mapped
  it. Cheap fields go in `load`; mapped values go behind a hook at the old
  mapping point. Per-entry engine state goes in unexported entry fields. The engine does
  everything else: the request-level checks, the token ledger and its
  fingerprint (computed over the table references as written, with the ARNs
  resolved in place only after it), the walk of the items in Local's order
  (#450, `core.ApplyTransactWrite` with its undo log), the capacity, the
  cancellation reasons, and the finished SDK errors through `sdkmap`. What
  needs no mapping runs first. `TransactWriteItems` has one `load`, which the
  engine calls once, under the lock: the item count, the token length and a
  global emulated failure come before it, and a failure armed for a table
  after it, as it needs the tables of the operations. In `TransactGetItems`
  `load` maps the cheap fields of each entry, right after the count, `key(i)`
  maps a key when the walk reaches its entry, and the errors of an entry
  without a Get come before the emulated failure (#319). The request, which has no members left
  to read, carries only what those checks need (`frontend.TransactWrite`,
  `frontend.TransactGet`: the number of items, whether the list was null, the
  token, the text of `ReturnConsumedCapacity`). A front end does not repeat a
  check or an order of the engine: the two adapters of one operation differ
  only in the mapping of each field (`server` and `aws-v2/client` keep the
  empty maps they sent, `mapValuesKeepEmpty` in `aws-v2/client`) and in the
  mapping of the answer, which `TransactGetItems` does in a `done` function
  that runs under the lock. The batches have the same shape.
  `BatchWriteItem` takes a `frontend.BatchWrite`, which the generic
  `frontend.NewBatchWrite` builds from the request (the tables by name, the
  count, the first malformed request, the error of an empty list, the text of
  `ReturnConsumedCapacity`), and one `load` that maps every request after the
  emulated failure, because the whole batch is validated before any is applied.
  `BatchGetItem` takes a `load` that returns the cheap fields of each entry
  (`core.BatchGetEntry`), a `keys` hook that maps all the keys where the old
  code did, after the emulated failure (`frontend.MapBatchGetKeys`), and a
  `done` that maps the answer under the lock. The engine walks a write by the
  names of the tables, after the merge, and a get by its entries, sorted by the
  reference as written. A map has no order, and sorted is
  minidyn's existing choice: DynamoDB Local goes through the tables in the
  order of the wire, which a Go map cannot carry. Only the apply walk of
  `BatchWriteItem`, and with it the order in which the unprocessed predicate is
  called across tables, went through the map before; the emulated failure,
  `BatchGetItem`, the checks of `core` and the capacity were sorted already, so
  no answer changes. A `BatchGetItem` with an invalid `ReturnConsumedCapacity`
  now fails before the unprocessed predicate is asked, as a `BatchWriteItem`
  did. The engine answers the unprocessed requests and
  keys as indexes
  (`BatchWriteTable.Unprocessed`, `BatchGetEntry.Unprocessed`), and each front
  end builds `UnprocessedItems` and `UnprocessedKeys` from its own request. A
  table named twice, by its name and its ARN, is merged by `NewBatchWrite`
  before the batch write reaches the engine (so the batch write names its
  tables), and stays two entries of a batch read; the reference of an entry of
  a batch read is resolved to the table in the engine after the checks of the
  name and the ARN. The batches bill in the engine too
  (`capacity.WriteTarget`, `capacity.WriteAccumulator`,
  `capacity.ConsumedByTable`). The predicates of `EmulateUnprocessedItems` have
  the wire type of their front end, so the engine stores them as `any` and never
  calls them: a batch gets a `func(table string, i int) bool` from its front
  end, an inline closure that reads the predicate back with
  `Engine.UnprocessedMatcher` and asserts its type, and the engine calls it
  under the lock only when a predicate is armed, so a batch with none armed
  makes no call. `core.BatchGetEntry` gained three exported fields for this
  (`AttributesToGet`, `ConsistentRead` and `Unprocessed`); `core` is public API
  and `tools/apisurface` does not cover it, so the addition is recorded here.
  `Query` and `Scan` take a `frontend.Search` (a `Request` with the index, the
  `Limit` of a Query and `ConsistentRead`), a `load` that returns the
  `core.QueryInput` and a `done` that maps the `frontend.SearchResult`, the
  page and its `*capacity.Consumed`, under the lock. The engine runs the
  emulated failure (the one of the index, for a request that names one), the
  table name, the table and `core.Table.ValidateSearchPresent` (the Limit of a
  Query, the index, the maps sent as `{}`), and only then calls `load`, which
  maps the values and the start key once, where the old code mapped them. It
  sets `TrackRead` of that input, searches, reports an invalid
  `ReturnConsumedCapacity`, the last check, and then bills the items read. A Query writes the default of
  `ScanIndexForward` into the caller's input inside `load`, as it always did
  (#460), and the error that `aws-v2/client` answers for a `ScannedCount` that
  does not fit an int32 stays in its `done` function: the engine does not know
  that limit, and `server` has no such check. Every operation has moved. Four
  exported accessors of the engine (`Unlock`, `TryLock`, `LockedTables`,
  `Tokens`) stayed for a while for the old white-box tests of the front ends;
  step 3 of #456 deleted them with those tests, and the guard test under
  `tools/importguard` that kept production code from calling them. The tests of
  the engine itself use its unexported fields. A front end keeps at its
  boundary what it showed its callers and the
  other did not: the interface-typed native interpreter of `aws-v2/client`
  (`SetInterpreter` and its check for a typed nil), the item collection metrics
  (an `atomic.Pointer` of `aws-v2/client`, which the engine does not know),
  `orEmpty`, the non-nil, empty `BatchWriteItemOutput` that `aws-v2/client`
  returns with an error of the requests (an emulated failure and an invalid
  `ReturnConsumedCapacity` give none; `frontend.BatchWrite.Rejected` tells the
  two apart), the non-nil, empty `PutItemOutput` that `aws-v2/client` returns
  with an error the table found (the engine calls `done` only on success, so
  `aws-v2/client` notes in its `load` function that the engine reached the
  table, and the only error left after it is the table's), the empty item
  map in its outputs, and the name check that takes a `*string` in `server` and
  a `string` in `aws-v2/client`. A test under `tools/importguard` keeps the engine
  from importing the SDK client, and `tools/parity-surface` reads the engine as
  it reads `sdkmap`; the methods of the engine that only `aws-v2/client` calls
  (the interpreter knobs, which set no SDK field) are listed in the test that
  checks it.
- A behavior that DynamoDB defines (a validation, an order of checks, an error
  text, a limit) goes in `core` as before. A package under `internal/` never
  decides what DynamoDB answers.

Where the two front ends showed their callers a different result, the shared
code keeps each one's result at its boundary: `sdkmap` functions that differ
take an `Empty` that says what an empty map of items becomes (`nil` for `server`,
an empty map for `aws-v2/client`), and `aws-v2/client` keeps a thin wrapper
where it shows something `server` does not (until #507 and #510, a local
secondary index without its `ItemCount`, and none as an empty, non-nil list).
Where the difference was only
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

`tools/parity-surface` reads `internal/sdkmap` and `internal/frontend` as well as
`server`, so a field that only one of them sets counts as set. The rule that
makes that sound is that these packages hold only code that `server` uses: a
test fails when `aws-v2/client` calls something of them that `server` does not,
except the interpreter knobs above.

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
of `server` is tested instead of kept by habit. Each operation, the state of a
client and its lock exist once too, in the engine, so a fix to the order of an
operation reaches both front ends. The one state left in a front end is the item
collection metrics of `aws-v2/client` (#481).

**Negative.** A third place to look when a change touches the SDK shapes, and a
rule to remember: a mapper whose result a caller can see in one front end only
must not be unified without a decision (the differential test and the pin tests
of both front ends fail if it is).

**Neutral.** The public API is unchanged, and so are the allocation counts of
`TestAllocationCounts`. The engine removed the duplicated orchestration that D2
listed as a gap, one family of operations per pull request of #456; the issues
named with it (#243, #275) had closed earlier, in `core`. D7 and D13 were
amended as the state, the lock and the test knobs moved into the engine, and
D12 as the consumed capacity did: every operation bills in the engine.

**Negative, of the engine (resolved).** Until the old white-box tests were
gone, they went through four transitional accessors of the engine, which made
the lock, the tables and the token ledger reachable from outside the engine.
Step 3 of #456 removed the accessors with the tests that needed them. A front
end keeps no unexported copy of `failureErrFor`, `getTable` or
`checkTableName`, and no wrapper of the error mappers of `sdkmap`.

**Update 2026-12-14 (#494):** `orEmpty`, listed in the Decision among what
`aws-v2/client` keeps at its boundary, moved to `sdkmap.OrEmpty`. `server`
calls it too, so a Go program that calls `server.Client` with a nil request
gets the answer to the empty request, as from `aws-v2/client` and the client of
the SDK, instead of a panic. Over HTTP the request was always decoded into a
value, so nothing changes there.

## References

- `internal/sdkmap` — the shared mappers
- `internal/frontend` — the engine
- `tools/importguard/guard_test.go` — the SDK client is not a dependency
- `tools/importguard/sharing_test.go` — `aws-v2/client` calls nothing of the shared packages that `server` does not
- `tools/parity-surface/surface.go` — `surfacePackages`
- `docs/architecture.md` — D2, D7, D12, D13
- [`2026-06-18-keep-test-knobs-in-the-front-end-clients.md`](2026-06-18-keep-test-knobs-in-the-front-end-clients.md) — amended: the knob state moves into the engine; the meaning and check points of each knob stand
- [`2026-11-11-hold-one-client-lock-per-public-operation.md`](2026-11-11-hold-one-client-lock-per-public-operation.md) — amended: the lock moves into the engine; one lock per public operation stands
- [`2026-06-19-compute-return-values-in-core-and-consumed-capacity-in-the-front-ends.md`](2026-06-19-compute-return-values-in-core-and-consumed-capacity-in-the-front-ends.md) — amended: consumed capacity is computed in the engine; core still never bills
- [`2025-12-22-put-shared-behavior-in-core-behind-two-symmetric-front-ends.md`](2025-12-22-put-shared-behavior-in-core-behind-two-symmetric-front-ends.md)
- #456
