# Architecture and design decisions

This is the reference for **how minidyn is built and why**. Read it before you
implement a feature or a fix, whether you are a person or a model. It records
the decisions behind the code, so that new work fits the existing design and
does not have to rediscover it.

Other documents cover the rest:

- [`AGENTS.md`](../AGENTS.md) and [`.agents/rules/workflow.mdc`](../.agents/rules/workflow.mdc):
  the **process** (TDD, verification, commits).
- [`docs/interpreter.md`](interpreter.md): the **expression grammar**.
- [`docs/operations.md`](operations.md): **API coverage**.
- [`e2e/README.md`](../e2e/README.md): the **parity tooling** and its commands.
- [`docs/adr/`](adr/README.md): **why** each decision was taken, one record
  per decision, named by creation date.

How to read the entries:

- Each decision describes `main`.
- A sentence starting with **Lands with #N** describes an open pull request.
  Do not rely on it yet, and do not build anything that conflicts with it.
- **Gap (#N)** marks where `main` does not yet follow the decision. New code
  must not widen the gap.
- Each decision ends with a **Check** you can run against a diff.

## 1. Layers and request flow

```
                                        JavaScript call minidynHandle(target, body)
                                                   │
                                        wasm  (js/wasm command: call → HTTP POST, built by TinyGo)
                                                   │
AWS SDK v2 call                         HTTP request (DynamoDB JSON API)
      │                                            │
aws-v2/client  (in-memory client)          server  (httptest-friendly server)
      │  SDK types → types.*                       │  generated requests.go → types.*
      └────────────────────┬───────────────────────┘
                  internal/frontend.Engine  (the tables, the client lock (D7), the test
                           │                 knobs (D13), every operation)
                       core.Table   (storage, keys, indexes, validation, writes)
                           │
                     interpreter    (Language: Match, Update, Project;
                           │         Native: Match, Update; parse cache;
                           │         request-level expression validators)
                interpreter/language (lexer, parser, AST, evaluator, objects)

internal/sdkmap  (types.* ↔ the SDK's element types, SDK errors, table references and the
                  consumed-capacity loop, shared by both front ends and the engine)
capacity  (SDK-free consumed-capacity math, used by the engine and internal/sdkmap; the front ends map its Consumed)
types     (internal item form types.Item, errors, types.WithDetail)
```

| Package | Owns | Must not |
|---|---|---|
| `aws-v2/client`, `server` | <ul><li>Mapping SDK/JSON shapes to `types.*` and back</li><li>The SDK/JSON maps passed to `core`'s placeholder checks, and what a request sent as `{}`, which the engine cannot see after the mapping (`frontend.Request`). No placeholder check is left in a front end: the engine runs the empty-map check (`core.ValidateEmptyAttributeMaps`) of PutItem, DeleteItem and GetItem before the table lookup, with GetItem's `core.ValidateReadNamesNeedProjection`, and the one of each TransactGetItems item after that item's table lookup; PutItem, UpdateItem, DeleteItem and GetItem check the rest of their placeholders in `core`, each item of a TransactGetItems in `core.ValidateReadProjection`, a BatchGetItem in `core.ValidateBatchGetNamesNeedProjection` and `core.ReadBatchGet`, and the items of a TransactWriteItems in `core.ValidateWriteValues`; a Query and a Scan pass the engine the same flags (`frontend.Search`) and it runs the failure, table name, table, Limit, index and empty-map checks (`core.Table.ValidateSearchPresent`) before the front end maps the values and the start key of the request</li><li>The exported test knobs (D13), each a call of the engine (`EmulateUnprocessedItems` too, which hands the engine its predicate as an `any`), except `SetItemCollectionMetrics` of `aws-v2/client`, which stores an `atomic.Pointer` in the adapter</li><li>`ReturnConsumedCapacity`: every operation bills it in the engine (D12) and the front end maps the result</li><li>`ScannedCount` of an aws-v2 `Query` or `Scan` that does not fit an int32, answered with an SDK error (`scannedCountOverflow`); the engine does not know the limit</li></ul> | Hold behavior that the other front end also needs. Put that in `core`, in `internal/sdkmap` when it is mapping code, or in `internal/frontend` when it is state or an operation over the tables. |
| `internal/sdkmap` | Mapping code both front ends share: `types.*` to the SDK's element types and back (table descriptions, items, indexes), `MapKnownError`, `MapConditionCheckError`, the `TransactionCanceledException` builder, the table-reference helpers, the consumed-capacity loop | Decide what DynamoDB answers. Import the SDK client `service/dynamodb` (only `service/dynamodb/types`). See D2. |
| `internal/frontend` | The `Engine` each front end's `Client` holds: the tables, the client lock (D7), failure emulation, the unprocessed-items predicates, the `ClientRequestToken` clock and the index activation delay, the `ClientRequestToken` ledger, the interpreters (D13), the table operations (`CreateTable`, `UpdateTable`, `DeleteTable`, `DescribeTable`, `ListTables`, `ClearTable`, `ClearAllTables`, `Reset`), the single-item operations (`PutItem`, `GetItem`, `UpdateItem`, `DeleteItem`), the searches (`Query`, `Scan`: the checks before the table is read, the page, the capacity), the transactions (`TransactWriteItems`, `TransactGetItems`: the request-level checks, the token ledger, the walk of the items, the capacity and the cancellation reasons) and the batches (`BatchWriteItem`, `BatchGetItem`: the shape and count checks, the validation of the whole batch before any write, the sorted walk of the tables, the unprocessed requests and keys as indexes, the capacity) over `core` and `types` values, returning finished SDK errors through `internal/sdkmap`. Every operation has moved into the engine, and no accessor of its lock, its tables or its token ledger is exported | Decide what DynamoDB answers. Import the SDK client `service/dynamodb` (it imports `service/dynamodb/types` directly, and `internal/sdkmap` does too). Hold a request or a response in a front end's shape. See D2. |
| `wasm` | Registering `minidynHandle` for JavaScript and turning each call into a request to one `server.Server` | Hold any behavior: its answers are the `server` front end's. Build for anything but `js && wasm`. See [`docs/adr/2026-12-02-build-minidyn-for-javascript-with-tinygo.md`](adr/2026-12-02-build-minidyn-for-javascript-with-tinygo.md). |
| `core` | Tables, key schema, indexes, item storage, request validation, conditional writes, `ReturnValues`, transaction undo log | Import an AWS SDK package |
| `interpreter` | The `Language` interpreter and the user-override `Native` one, the condition parse cache, request-level expression validators, key condition analysis | Know about tables or storage. `MatchInput.TableName` and `UpdateInput.TableName` exist only as the lookup key for native matchers. |
| `interpreter/language` | Lexing, parsing, the AST, evaluation, the object model, built-in functions | Return Go `error`s from evaluation. It returns `*language.Error` objects instead. |
| `capacity` | Capacity-unit math from item sizes | Depend on the SDK |
| `types` | `types.Item`, `types.Error`, `types.WithDetail`/`types.Detail`, `types.ValidateItemMap` | — |

**Supported API.** The supported public API is the two front ends: users import
`aws-v2/client` or `server`. `core`, `interpreter`, `capacity`, `types`,
`calculate-size` and every other package that is not a front end are not a
supported public API: their exported identifiers exist so the front ends can use
them, and they may change without notice, in any release. A change to them is
not a breaking change in the sense of the ADR rule. See
[`docs/adr/2026-11-23-treat-core-and-internal-packages-as-unsupported-api.md`](adr/2026-11-23-treat-core-and-internal-packages-as-unsupported-api.md).

`core` uses the interpreter through two methods:

- **`Table.InterpreterMatch`:** with `UseNativeInterpreter`, it tries the
  registered native matcher first. It falls back to `Language` when none is
  registered.
- **`Table.interpreterUpdate`:** it does **not** fall back. With
  `UseNativeInterpreter`, every update expression needs a registered updater.

`Native` is a hook for users to override evaluation. minidyn's own behavior
never goes through it.

The grammar accepts only an integer literal as a list index, as DynamoDB does
(D1): [`2026-11-22-reject-placeholder-list-indexes-like-dynamodb.md`](adr/2026-11-22-reject-placeholder-list-indexes-like-dynamodb.md).

ADRs for the layers:

- [`2021-08-02-interpret-dynamodb-expressions-with-a-hand-written-lexer-parser-and-evaluator.md`](adr/2021-08-02-interpret-dynamodb-expressions-with-a-hand-written-lexer-parser-and-evaluator.md)
- [`2022-09-23-keep-core-and-interpreter-free-of-aws-sdk-types.md`](adr/2022-09-23-keep-core-and-interpreter-free-of-aws-sdk-types.md)
- [`2025-12-22-expose-minidyn-as-an-http-server-for-the-dynamodb-json-api.md`](adr/2025-12-22-expose-minidyn-as-an-http-server-for-the-dynamodb-json-api.md)
- [`2026-05-06-support-only-aws-sdk-go-v2.md`](adr/2026-05-06-support-only-aws-sdk-go-v2.md)
- [`2026-12-10-share-front-end-logic-in-internal-packages.md`](adr/2026-12-10-share-front-end-logic-in-internal-packages.md)

## 2. Decisions

### D1. DynamoDB's behavior is the reference: recorded, then documented

- **Decision:** minidyn copies DynamoDB, using this order of authority:
  0. **Behavior recorded on real DynamoDB**: a `tools/probe-real` case whose
     requests, responses and date are kept under `docs/verification/`. Each
     claim is repeated, and a control fails alone. One request is not a record.
  1. The **AWS documentation** (API reference and developer guide), where no
     record exists.
  2. **DynamoDB Local**, where the docs are silent. This is what the e2e suite
     compares against.
  3. minidyn's own choice, only when none of these decides, or when real
     DynamoDB gives no fixed answer. Where one of its answers is always legal,
     choose that one. Comment the choice at the site and cover it with a unit
     test.

  When the reference minidyn follows and Local disagree:
  - Write a parity test that asserts each engine's behavior separately, so
    the harness checks the divergence on every run. Such a test needs no
    `knownIssue` marker. No entry needs one since #466 (#153, the `ExclusiveStartKey` at the bound, was the last).
  - Record it under "Intentional divergences" in `e2e/README.md`, citing the
    record or, when there is none, the doc.
- **Why:** users test code that will run against real DynamoDB. Local has
  quirks that real DynamoDB does not have, and the documentation is not always
  what the service does: on real DynamoDB the 1 MiB expression limit (#386, fixed
  in #468) is enforced and `CONVERT` (#338, fixed in #467) is not reserved, both
  as on Local, and #153 has no fixed answer (minidyn follows Local's
  `LastEvaluatedKey` rule, #466)
  ([`docs/verification/real-dynamodb-2026-12-10.md`](verification/real-dynamodb-2026-12-10.md)).
- **Check:** does any behavior that differs from Local cite a record or a doc
  and appear under "Intentional divergences"? Does it contradict a record?
- **ADR:** [`2026-12-10-follow-verified-dynamodb-behavior-before-the-docs.md`](adr/2026-12-10-follow-verified-dynamodb-behavior-before-the-docs.md),
  which supersedes [`2026-11-07-follow-the-aws-docs-before-dynamodb-local.md`](adr/2026-11-07-follow-the-aws-docs-before-dynamodb-local.md)

### D2. Behavior lives in `core`; front ends map shapes; shared front-end logic lives in `internal/`

- **Decision:** `core` (and `capacity`) owns DynamoDB behavior. The front ends
  map SDK and JSON shapes. Logic that both front ends need and that is not
  DynamoDB behavior lives in a package under `internal/` that both import.
  - Anything both front ends need that DynamoDB defines (a validation, an
    order of checks, an error text, a limit) goes in `core` (or `capacity`).
  - Shared front-end logic is `internal/sdkmap`: the mappers between
    minidyn's types and the SDK's element types, the SDK errors
    (`MapKnownError`, `MapConditionCheckError`, the
    `TransactionCanceledException` builder), the table-reference helpers and the
    consumed-capacity loop. The engine that runs an operation, `internal/frontend`,
    holds the state of a `Client` and every operation: the table,
    single-item, transaction, batch and search operations (#456). The
    engine takes a request in two parts, so that a request that fails an early
    check is not mapped (D13's order) and the request stays on the front end's
    stack: a `frontend.Request` with what the checks before the table read, and a
    function that maps the rest once the table is found; the answer is mapped by
    a second function that the engine calls under the client lock. An operation
    over several items (a transaction or a batch) is mapped at most once: the
    front end passes functions that map it into the engine's values (a
    `[]core.TransactWriteOp`, a `[]frontend.TransactGetEntry`, a
    `[]frontend.BatchWriteTable`, a `[]core.BatchGetEntry`), and the engine
    calls them in D13's order and does everything else. A BatchWriteItem has
    one `load`, after the emulated failure; a BatchGetItem has a `load` of the
    cheap fields of each entry, a `keys` hook that maps all the keys after the
    emulated failure, and a `done`; a batch also takes an `unprocessed`
    predicate that the front end builds, which the engine calls under the lock
    only when one is armed. A TransactWriteItems has one `load`: the item count,
    the token length and a global emulated failure come before it, and a failure
    armed for a table after it. In a TransactGetItems `load` maps the cheap
    fields of each entry, `key(i)` maps a key when the walk reaches its entry,
    and the errors of an entry without a Get come before the failure (#319).
    A package under `internal/` never decides
    what DynamoDB answers, and `server`, `internal/sdkmap` and `internal/frontend` never import the
    SDK client package `service/dynamodb` (from that module they import only
    `service/dynamodb/types`); a test in
    `tools/importguard` checks it.
  - A front-end-only change is allowed only for SDK or JSON mapping: the
    mapping of a whole request (`*dynamodb.CreateTableInput`, a JSON body)
    stays in its front end. Where the two front ends show their callers a
    different result, each keeps its own at its boundary, and a pin test says
    so. No placeholder check is left in a front end: the engine runs the
    empty-map check of each TransactGetItems item after that item's table
    lookup, and those of a GetItem, a PutItem and a DeleteItem before the
    table lookup, and GetItem's call of
    `core.ValidateReadNamesNeedProjection`. PutItem, UpdateItem, DeleteItem and GetItem check the rest
    of their placeholders in `core`, a TransactGetItems item in
    `core.ValidateReadProjection`, and a BatchGetItem in
    `core.ValidateBatchGetNamesNeedProjection` and `core.ReadBatchGet` (#446), and a
    TransactWriteItems checks the keys, the expressions and the unused names
    and values of each item in `core.ValidateWriteValues` (#243).
  - A change in one front end needs the same change, and the same test, in the
    other, unless it moved into a shared package, where one change and one
    test serve both.
  - A new request-level check belongs in `core`, unless it is about the shape
    of the SDK or JSON request.
- **Why:** `server` and `aws-v2/client` each kept their own request
  validation and error mapping, and they drifted apart before. `core` cannot
  hold the mapping code that both need, because it must stay free of SDK
  types, so that code needs a shared place of its own.
- **Check:** does the diff touch `server/client.go` or `aws-v2/client/client.go`
  without touching both, or without moving the code into `internal/`? Is a
  mapper of an SDK element type, an SDK error or a table reference written in a
  front end instead of `internal/sdkmap`? Does a package under `internal/` decide
  something DynamoDB defines, or import `service/dynamodb`? Does an operation
  that has moved into `internal/frontend` still have a copy in a front end?
  Are there tests in both `server` and `aws-v2/client`, and in `internal/sdkmap`
  and `internal/frontend` for what moved?
- **ADR:** [`2026-12-10-share-front-end-logic-in-internal-packages.md`](adr/2026-12-10-share-front-end-logic-in-internal-packages.md),
  which updates
  [`2025-12-22-put-shared-behavior-in-core-behind-two-symmetric-front-ends.md`](adr/2025-12-22-put-shared-behavior-in-core-behind-two-symmetric-front-ends.md)

### D3. Validate the request up front, once, in DynamoDB's order

- **Decision:** whatever DynamoDB can reject without reading an item is
  rejected before the first item is read. These checks fail even on an empty
  table, or when a condition would never be evaluated. They run once per
  request, not once per item. Per-item evaluation produces only errors that
  depend on the item, such as an update operand of the wrong type read from
  the item.

  On `main` these checks are up front:
  - an `ExpressionAttributeNames` or `ExpressionAttributeValues` sent as `{}`
    next to an expression, whatever its text (#336,
    `core.ValidateEmptyAttributeMaps`): names first, right after the table name
    for a Get, Put and Delete; for an UpdateItem Local looks at the table,
    ReturnValues, the legacy parameters and the key first, so `core.Table.Update`
    checks it after the key (#243); for a BatchGet entry by entry, after the
    tables and the keys of every entry, in `core.ReadBatchGet` (#446); after
    the table lookup, the Limit (Query) and the index
    for a Query or Scan (`Table.ValidateSearchPresent`); per item for a
    transaction, in `ValidateWriteValues`;
  - an expression sent as `""` is not up front: Local reads it at the syntax
    step of that expression, after the key, the placeholder keys, the numbers
    and the limits, and in order with the syntax of the others (#336). Core's
    string fields cannot tell it from an expression not sent, so the request
    carries it in two shapes: a `*string` where the value is a parameter or
    already a pointer (the conditions of a write, the projection of
    `GetItem`, `BatchGetItem` and `ValidateReadProjection`), and a bit set,
    `types.ExpressionSet`, in `EmptyExpressions` of the input structs with
    string expressions (`QueryInput`, `UpdateItemInput`), which a front end
    fills with `types.EmptyOf`. The zero value is "none", so a caller that
    sets neither keeps the old behavior. One `interpreter.EmptyExpressionError`
    is returned at the entry of `ValidateExpressionsInOrder` (through
    `LabeledExpression.Empty`), of the search expression and of the projection
    check, before their size. The checks of the keys of the placeholders that
    take the texts (`validateExpressionKeys`) get the set, and `ValidateReadProjection` the
    projection's `*string`, so that a sent `""` counts as an expression and
    defers, like a text of whitespace, to the core. A valid request allocates nothing for any of it
    (D6). See
    [`2026-12-07-carry-sent-but-empty-expressions-into-core-with-pointers-and-a-bit-set.md`](adr/2026-12-07-carry-sent-but-empty-expressions-into-core-with-pointers-and-a-bit-set.md);
  - the `IndexName` of a Query or Scan (#241): after the table itself and
    before the placeholders, the key condition, `Select` and
    `ConsistentRead` (`Table.ValidateSearchIndex`). Local checks the Query
    `Limit` (#242) before the index, and a Scan's after it;
  - `ConsistentRead: true` on a GSI of a Query or Scan (#247), which Local
    rejects: a Scan right after the unknown index, ahead of its placeholders;
    a Query after its unused names and values and a missing key condition,
    and before the key condition's shape, `Select` and start key
    (`Table.ValidateConsistentRead`);
  - the whole request of a Query or Scan (#242, `Table.validateSearchRequest`,
    `core/search_request.go`), in Local's order, on an empty table as on a full
    one. A Query: `Limit` (below 1, a `Limit` of 0 included: `QueryInput.LimitSet`
    tells it from none), the index, names and values with no expression to
    use them (names first; the values error lists `FilterExpression and
    KeyConditionExpression are null` for a Query), the key of each name and
    then of each value (empty, over 255 bytes, then `#` or `:` and letters,
    digits, `_`), the number values, the 2 MiB of the names and of the values,
    then each expression in full, one at a time: the `FilterExpression`, the
    `ProjectionExpression`, the `KeyConditionExpression`. Each is checked in
    this order: its size (over 4096 bytes), syntax (a list index that is not a literal comes with it), the
    static errors (a literal list index above the range, a function that is not one
    or is used where it is not allowed, a reserved word in a path: below), then
    the operands in one walk, from left to right and a call after its operands:
    the first placeholder the request does not declare (an undeclared `#name` or
    an undefined `:value`), operand count, document path or operand type
    (`language.CheckConditionOperands`, #368),
    whichever comes first in the text
    (`interpreter.ValidateSearchExpression`). The same walk enforces the limits
    of 300 operators per expression and 100 operands per `IN` (#387):
    comparators, `AND`, `OR`, `NOT`, `BETWEEN`, `IN` and functions count, and in
    an update every `+` and `-`; an `IN` is judged right after its operands, a
    condition is counted after the whole walk and an update action by action,
    last to first. Local words the count as 301 however many there are. They are followed by the unused
    names and then the unused values (a placeholder is a token of an
    expression, not a substring), a missing `KeyConditionExpression`
    (`Either the KeyConditions or KeyConditionExpression parameter must be
    specified in the request.`), ConsistentRead on a GSI, and then the checks
    that follow below. A Scan: the index, ConsistentRead on a GSI, names and
    values with no expression, `Limit`, then the same as a Query without the
    key condition. An expression that a native matcher handles (D6) is not parsed;
    only its placeholders are checked. An expression sent as `""` is read at its
    step, in the order filter, projection, key condition (#336);
  - an item over 400 KB (#320, `validateItemSize`, `docsize.ItemSize`): a put (a
    PutItem, each request of a BatchWriteItem, the Put of a TransactWriteItems)
    is sized right after the numbers and sets of the item and before everything
    else: the key, the index keys, the placeholders and the condition. A batch
    sizes each request, in order, in the same pass as the numbers, and a
    transaction each item, in order, in the one pass of `ValidateWriteValues`;
    both fail the whole request. An update is sized twice, with one text. First,
    before it looks at the item (#343, `validateUpdateOperandsSize`), by the bytes
    of the target names and the values of its SET and ADD actions: after its
    numbers, its names and its own expression (syntax, undeclared names, undefined
    values, operators), and ahead of the unused names and values, the condition,
    `ReturnValuesOnConditionCheckFailure` and the key attributes it may not target;
    in a transaction it fails the whole request, in the order of the items.
    Then on the item it would store (`validateUpdatedItemSize`), after its
    condition passed and the update ran and before the index keys of the result,
    and inside a transaction it is the `ValidationError` reason of its item. A
    top-level list or map in
    `ExpressionAttributeValues` over 400 KB is rejected
    (`validateExpressionValuesSize`), after the numbers and sets of the values.
    [`docs/adr/2026-12-01-reject-items-over-400-kb.md`](adr/2026-12-01-reject-items-over-400-kb.md);
  - the limits of the expression parameters (#140, #362): an expression over 4096
    bytes (`interpreter.CheckExpressionSize`) is the first check of that
    expression, before its syntax and before the unused names and values, with
    DynamoDB's text per label (a condition, a filter and a key condition add
    `expression size: N`, an update and a projection do not). A placeholder
    key is rejected when empty (`The expression attribute map contains an empty
    key;`), over 255 bytes or not `#`/`:` and letters, digits and `_`
    (`interpreter.PlaceholderKeyProblem`), by `core` for every operation (for
    the items of a transaction write, in `core.ValidateWriteValues`).
    `ExpressionAttributeNames`, then `ExpressionAttributeValues`,
    over 2 MiB each, a key counted with its value
    (`core.validateExpressionAttributesSize`), come after the keys and the
    numbers and before every expression. A string counts by its bytes and a number
    by DynamoDB's encoded size (`core.numberBytes`: one byte per pair of digits
    from the first to the last that is not zero, paired from the decimal point,
    plus one, and one more if negative, up to 21; zero is one byte), as Local does, a
    number set by the sum of its members
    (`TestE2E_ExpressionValuesNumberSetSize`). An UpdateItem checks its keys
    (`validatePlaceholderKeys`, in `core.Table.Update`) before `validateUpdateLimits`,
    and `ValidateWriteValues` checks those of each transaction item right after
    its operation count and before its numbers. A GetItem checks them and its
    projection before its key, a BatchGetItem after its keys, and a
    TransactWriteItems the expressions of each item (`WriteValues.Sized`) after the
    numbers of its expression values, its name entries and the 2 MiB, and before its
    item. An UpdateItem checks its update expression after those and before the
    operands (#343). An expression over 1 MiB, its text plus the
    names and values it names each time (no keys), is rejected as Local does
    (#468, `interpreter.CheckExpressionTotalSize`, after the expression's operands),
    and names and values over 2 MiB together as real DynamoDB does
    (`core.validateExpressionAttributesSize`).
    [`docs/adr/2026-12-04-reject-oversized-expressions-and-placeholders-and-follow-the-docs-for-substitution-variables.md`](adr/2026-12-04-reject-oversized-expressions-and-placeholders-and-follow-the-docs-for-substitution-variables.md);
  - the legacy, non-expression parameters (#156, `core.ValidateLegacyParameters`):
    `Expected`, `ConditionalOperator`, `AttributeUpdates`, `KeyConditions`,
    `QueryFilter`, `ScanFilter` and `AttributesToGet` are rejected, where Local reports
    the mixed-parameter error ("Can not use both expression and non-expression
    parameters in the same request") and so where it first looks at them: right after
    `ReturnValues` in a `PutItem`, `UpdateItem` and `DeleteItem` (after the table
    lookup, and ahead of the placeholders), after the format of the table name in a `GetItem`,
    in a `BatchGetItem` right after the names sent with no projection, which come first
    (#446; the emulated failure comes after, as D13
    puts it after the validation of the input), after the index in a `Query` (`Limit` is first) and after the
    index and `ConsistentRead` on a GSI in a `Scan`. A front end sets
    `types.LegacyParameters` from the request (a parameter that is empty is absent) and
    core, or the front end where it works before core, reports the first one present. An
    invalid enum of the request is reported instead (#463). The
    message names the replacement per operation: `ConditionExpression` for the
    `ConditionalOperator` of a `PutItem`, `UpdateItem` and `DeleteItem`, `FilterExpression`
    for that of a `Query` and `Scan`. An `UpdateItem`, `PutItem` and `DeleteItem` are answered as
    Local does (#243, #447): the names or values sent with no expression come first (Local
    accepts a legacy parameter that has no expression next to it), and `Expected`,
    `ConditionalOperator` or `AttributeUpdates` next to a non-empty `UpdateExpression` or
    `ConditionExpression` is Local's own mixed-parameter text, listing the legacy parameters
    (`AttributeUpdates`, `Expected`, `ConditionalOperator`) and then the expressions
    (`validateWriteLegacyParameters`). minidyn's rejection of a legacy parameter alone stands.
    The `Put` and `Delete` of a `TransactWriteItems` have no such members; Local ignores one
    sent in raw JSON and runs the transaction, and so does minidyn
    (`TestE2E_RawTransactWriteLegacyMembers`).
    An `UpdateItem` or a transaction `Update` with a key and no `UpdateExpression` is valid
    (#438): `core.Table.Update` does not run the interpreter, so it creates the item with only
    its key or leaves the stored one, and ReturnValues, the condition and the capacity work as
    for any update. An expression sent as `""` is still the empty-expression error.
    [`docs/adr/2026-12-05-reject-legacy-request-parameters.md`](adr/2026-12-05-reject-legacy-request-parameters.md);
  - the name of a table (#356, #342, `core.ValidateTableName` and
    `ValidateTableReference`): 3 to 255 letters, digits, `_`, `-` and `.`, the
    rule of an index name. It is the first check of `CreateTable`, of
    `ListTables` (the `ExclusiveStartTableName`, after `Limit`, and an empty one
    is invalid) and of every operation that takes a table, ahead of the
    placeholders and after an emulated failure (D13). A batch checks the names of all its tables after the shape of the
    request, the numbers and the keys, and before it looks for any table; a
    `TransactWriteItems` checks each item where it looks the table up, in
    request order; a `TransactGetItems` does not check the format: Local answers
    a missing table. A table ARN (#348) is a table name in every operation but
    `CreateTable` and `ListTables`, as the API reference says of every
    `TableName`: a front end turns `arn:aws:dynamodb:<region>:<account>:table/<name>`
    into `<name>` once, at the top of each table, single-item, `Query` and
    `Scan` operation, with `sdkmap.WithTableARN` (a valid ARN only: the
    engine's `checkTableName` rejects a malformed one); the engine resolves
    each table reference of the batches and of the transactions with
    `core.TableNameOf` (in place, for the transactions), and the front ends use
    it only to name the tables of a batch answer;
    everything
    after it (the failures armed for the table, the lookup, the capacity and the
    names in the answer) goes by the plain name, as Local answers. minidyn has no
    region or account, so it accepts any region and any non-empty account, and
    refuses what real DynamoDB refuses whoever calls (#470,
    [ADR](adr/2026-12-29-follow-real-dynamodb-for-table-arns-and-token-parameters.md)):
    the `aws-cn` and `aws-us-gov` partitions, an empty region or account, and the
    ARN of an index or a stream. `ResolveTableReference` answers those with real
    DynamoDB's text at `tableName`, and `core.ValidateTransactTableARN` at the
    path of a transaction's member (in a `TransactGetItems` too). Anything else
    that starts with `arn:` is checked as Local does: the ARN format error when
    it is not the ARN of a table, the name error when the name inside is not
    valid. Local reads an ARN in every operation but the two
    transactions, which answer a missing table (awslabs/amazon-dynamodb-local-samples#34);
    minidyn follows the API reference there. A batch that names one table twice,
    by its name and by an ARN, is one table: each entry is checked and read with its
    own options, the keys of both are compared for duplicates, and the answer is
    one list under the name. Local also rejects a null name differently ("Value null at
    'tableName'..."), which the front ends can't tell from an empty one;
    [`docs/adr/2026-12-03-reject-invalid-table-names-and-too-many-indexes.md`](adr/2026-12-03-reject-invalid-table-names-and-too-many-indexes.md);
  - the length of an attribute name (#344, `core/attribute_name.go`): at least 1
    and at most 64 KB (Local rejects 65536 bytes and more). An empty name of an
    item, a key, a start key or a map nested in a value is "Empty attribute name",
    read first (against a bad number or the size of the same item Local's order
    follows the order of the request, #341; minidyn reports the name); a name of 65536 bytes or more is
    rejected after the size of the item (Local cannot be probed above 50000 bytes:
    its JSON parser answers a 500). An `ExpressionAttributeNames` value empty or
    65536 bytes or more is rejected in every operation (`ValidateExpressionNames`),
    whether or not an expression uses it, ahead of the unused names; where it falls
    depends on the operation (after the item and key of a put, after the numbers of
    an update or a search, before the key of a get). The names of the attribute
    definitions of a CreateTable or of an UpdateTable that creates an index, and the
    attributes an index projects, are 1 to 255 bytes; the key schemas are not
    looked at;
  - the N values DynamoDB cannot store (#226, #273): not a number, out of range, or
    over 38 digits, in any item, key, set member or expression value
    (`types.ValidateItemMap`, `types.ValidateExpressionAttributeValues`, which
    use `types.ParseNumber`). They come before the other problems of the item or
    key. For UpdateItem and DeleteItem the shape and type of the key come before
    the numbers of the expression values. A transaction checks every operation
    first (`core.ValidateWriteValues`), and a batch write every request
    (`core.ValidateBatchWrite`). See
    [`docs/adr/2026-11-22-validate-number-values-on-every-write.md`](adr/2026-11-22-validate-number-values-on-every-write.md);
  - an empty String, Number or Binary Set (#294), in any item, key or
    expression value, nested ones included: Local words it per set type ("An
    string set  may not be empty", with its double space; "Binary sets should
    not be empty"). The walk meets it in value order, like the numbers and
    the duplicate members (`types.ValidateItemMap`). A set is empty when its
    slice is non-nil, so the aws-v2 mapper keeps a nil BS empty, not nil;
  - a duplicate member of a String, Number or Binary Set (#283, #284), worded as
    Local words it for each type: an SS lists its members as sent (a null one
    as `null`) in "One or more parameter values were invalid: Input collection
    [a, b, a] contains duplicates", an NS has no members ("Input collection
    contains duplicates") and a BS names its type ("... Input collection of type
    BS contains duplicates."). A Number Set compares its members by value, so
    `1`, `1.0`, `01`, `1E0` are one member, and so are `0` and `-0`. The
    attribute path is minidyn's detail after ` | `;
  - a null or empty member that only raw JSON can send (#417): a null `TableName`,
    a null `NonKeyAttributes` entry, a key schema element with `KeyType` or
    `AttributeName` left out or empty. The SDK types the server decodes into
    cannot tell them apart, so CreateTable and UpdateTable decode their JSON
    again into pointer shapes (`server/raw_shape.go`) and set
    `AttributeNameEmpty`/`KeyTypeEmpty` on core's key schema elements (the SDK
    client never does, so empty means left out there); core owns the checks and
    texts (D2, D4);
  - `server/wire_integers.go` decodes `Limit`, `Segment` and `TotalSegments` as real
    DynamoDB reads them (#466): a number is truncated and held to 32 bits, any
    other value is a `SerializationException`.
  - a null entry of `TransactItems` (#472): it decodes to the same value as
    `{}`, so `server/null_entries.go` keeps what the decoder reads of a
    transaction and reads it again only when an entry sets no operation;
  - a null member of a String, Number or Binary Set (#281), which only raw JSON
    can send: Local words the SS one ("An string set may not have a null string
    as a member") and the NS one (a member that is not a number); minidyn
    gives real DynamoDB's texts for the NS and BS ones (#472). A String
    Set is checked for duplicates as a whole first, a Number Set member by
    member. Local answers a BS one with an `InternalFailure` before any other
    check, so minidyn (D1, level 3) rejects it with a `ValidationException`
    ahead of every other problem of the value (`types.nilBinaryMember`); the
    aws-v2 mapper gives a nil `[]byte` member as an empty one, as it goes over
    the wire;
  - a syntax error in any expression (#188): found by `language.CheckSyntax`, which
    reads Local's grammar before the parser runs, and worded for every operation as
    `Invalid <X>Expression: Syntax error; token: "<token>", near: "<context>"`. It
    comes before the undeclared names and the undefined values, and before the range
    error, for every kind of expression. A parenthesized expression that holds only
    another one (`((a = :v))`) is `Invalid <X>Expression: The expression has redundant
    parentheses;`, found by the same pass (#164): after an earlier syntax error and
    ahead of whatever follows in the text, a function that is not one or a
    placeholder included. A group around a bare operand is redundant only when a
    comparison follows it, and one inside a function call is reported when the call
    closes. See
    [`docs/adr/2026-11-29-check-the-syntax-of-an-expression-before-parsing-it.md`](adr/2026-11-29-check-the-syntax-of-an-expression-before-parsing-it.md);
  - a list index that is not a literal, such as `l[:i]`, one with a leading
    zero, or one above 2147483647 (#164): DynamoDB reports it while it checks
    the expression, before any placeholder, so it comes ahead of the
    undeclared names, the undefined values and the check of unused names and
    values (a read's projection runs it in `core.ValidateReadProjection`, after
    the projection's own errors, the list index included). A syntax error
    elsewhere in the same text comes before the range error. See
    [`docs/adr/2026-11-22-reject-placeholder-list-indexes-like-dynamodb.md`](adr/2026-11-22-reject-placeholder-list-indexes-like-dynamodb.md);
  - undeclared `#names`, then undefined `:values` (#190). A Query or Scan
    checks its expressions one at a time instead (see the request of a Query or
    Scan above). A write validates its UpdateExpression in full before it looks
    at the ConditionExpression (`interpreter.ValidateExpressionsInOrder`, #296,
    used by `Table.Update`, `Put` and `Delete`, and so by a `TransactWriteItems`
    item): its syntax (the list index rules above, a bare `SET`), its static
    errors (a list index range among them, below; a clause used twice is
    reported when that clause ends, so the static errors of the text up to there
    come before it and those after it do not: #407), the targets of its actions from
    the last to the first (an undeclared `#name` in a target, of which the first
    of the text is reported: #473; and two paths where
    one is the other or lies inside it, `Two document paths overlap with each
    other`, or one steps into a map and the other into a list at the first step
    where they differ, `Two document paths conflict with each other`: #164,
    #435, `language.CheckUpdateTargets`, which shares its walk with a
    projection's paths, `language.CheckDocumentPaths`: #435), then the operands of its
    actions from the last to the first (undeclared names and undefined values in
    one walk, of which the first of the text is reported, as on real DynamoDB and
    unlike Local: #473; each action from left to right, function operand counts, document
    paths and operand types: #368, #407, `language.CheckUpdateOperands`), then the condition in the same order, its
    operands in one walk from left to right (`language.CheckConditionOperands`), so
    they come before the key paths below, whatever the write. So an undefined value in the update beats a
    syntax error, a range error or an undeclared name in the condition, and the
    update's syntax error is reported before the condition is evaluated against
    the item. An undeclared name or an undefined value comes before an unused
    name or value, which `core` reports after the expression's own problem;
  - the static errors of an expression (#338, `language.StaticError`): a function
    that is not one of DynamoDB's (`Invalid function name`), a function used where
    it is not allowed (`size` as a condition, a condition function as an operand,
    an update function in a condition, a condition function in an update,
    `list_append` inside a sum or another function) and a reserved word at any step
    of a path (`a.name`). Local walks the expression once, from left to right, a
    call before its operands, and reports the first problem; a literal list index
    above the range is one more of them. The walk is the first check after the
    syntax of each expression, ahead of its placeholders and operand counts, for
    every kind (condition, filter, key condition, update, projection) and every
    operation, on an empty table as on a full one. It reads the parsed tree once
    per text, with the parse (D6). The `ConditionCheck` of a transaction is
    checked too (`Match`);
  - the operands of an expression (#368, `language.CheckConditionOperands` and
    `CheckUpdateOperands`), after the static walk: a function with the wrong number
    of operands; a function that needs a document path and gets a value or the
    result of a function (`attribute_exists(size(a))`, a nested `if_not_exists`);
    an operand of a type the function takes no more, when the type is known without
    an item: the value of a placeholder, or the number `size` returns
    (`size(size(a))`, `begins_with` with a number, `attribute_type` with anything
    but a type name, a path included, which is not read: #473, an ordering comparison or a `BETWEEN` of a list, a `BETWEEN`
    with bounds of two types, `ADD` of a string, `DELETE` of anything but a set,
    `+` and `-` of anything but numbers, `list_append` of anything but lists); the
    bounds of a `BETWEEN` that are values of one type and out of order (numbers by
    value, strings and binary by their bytes: #164); and a comparison, `BETWEEN`,
    `IN`, `begins_with`, `contains`, `attribute_type` or `if_not_exists` whose first
    operand is a document path that another operand repeats, `#names` resolved
    (`The first operand must be distinct from the remaining operands`: #401).
    Local reads a condition once, from left to right, a call after its operands, so
    a placeholder, a count, a document path and a type are one walk and the first
    in the text wins. It reads the `#names` of an update's targets first and then
    its actions from the last to the first, whatever the clause, each from left to
    right, the `#names` and `:values` of the operands among the rest. All of it
    comes before the early size check of the SET and ADD operands (#343), which an
    update with such an error is not given. The actions apply in text order
    (`language.EvalUpdate`); when that fails with a missing operand or an invalid
    document path, `language.UpdateErrorInWalkOrder` re-reads the stored item and
    reports the first such problem walking the actions from the last to the first,
    the target of each before its operand (#215). The pairs Local decides by a hash
    order (#341) are listed in `e2e/README.md`;
  - a map lookup or list index on a key attribute of the table or of any index in
    a write (#322): the ConditionExpression of a Put, Update or Delete (and the
    Put, Update and Delete members of a `TransactWriteItems`, not its
    `ConditionCheck`, which evaluates the condition), then a target of the
    UpdateExpression on the table's own key (`Cannot update attribute pk. This
    attribute is part of the key`, the `ValidationError` cancellation reason of a
    transaction item), then the UpdateExpression's targets and operands on an
    index key (`SET zz = pk.x` on a table key too). The text and the key named
    are those of #316 (`Table.firstNestedKeyError`); in an update the first key
    in key order wins wherever it sits, and a condition is checked before the
    update. All of it comes after the placeholders, syntax and operands
    above. The types of the operands of ADD, DELETE, `+`, `-` and `list_append` come
    before these paths when the operand is a value of the request (above); the
    type of an operand read from the item is checked while evaluating;
  - the `ProjectionExpression` of a `GetItem` (its syntax, then undeclared
    `#names`), before the key (`Table.GetItem`); a `BatchGetItem` is the
    opposite, in passes over its entries (#446): the names sent with no
    projection, of every entry, come first of all, even before the legacy
    parameters and the keys (`core.ValidateBatchGetNamesNeedProjection`);
    then the keys of the request (below); then, in `core.ReadBatchGet`, the
    table and every key of each entry; and only then, per entry, the names
    sent as `{}`, the keys of the names, the projection and its unused names
    (the checks of `core.ValidateReadProjection`). A name is used when it is a
    token of the projection, so `#a` is not used by `#ab`.
    A missing table or a bad key in any entry is reported ahead of the
    projection of an earlier one (`TestE2E_BatchGetUnusedNames`);
  - the keys of a `BatchGetItem` (#246), before the tables, the keys' values
    or any projection (`core.ValidateBatchGetKeys`): no tables, a table with
    no keys, then each key's numbers (an invalid one is reported before the
    key is compared) and the key against the keys before it, as the request
    spells them (so `1` and `1.0` differ; `rawKeyID` builds a length-prefixed
    identity of the key map, so the scan is linear), then the 100 key count.
    The engine runs it as a `BatchWriteItem` does (D13): the emulated
    failure, then these checks, except that the legacy parameters of an entry
    (`AttributesToGet`, #156) are part of the input shape and come before the
    emulated failure: Local reports the mixed-parameter error ahead of the
    keys and ignores an invalid `ReturnConsumedCapacity` there. Only the
    names sent with no projection come before the legacy parameters (#446). A `BatchGetItem`
    with an invalid `ReturnConsumedCapacity` (which Local never checks)
    answers that instead of either, and ahead of its keys and tables, but
    after the lengths of its lists (#463). The
    count stays with the duplicate check rather than with the shape checks
    of `frontend.NewBatchWrite`, because Local reports a duplicate ahead of the limit. An
    error names the table and the position of the repeated key (`index: 3`),
    never its value. Local goes through the tables in the order of the wire
    request, which the SDK marshals from a map, so it is random; minidyn goes
    by table name, in the duplicate scan and in the per-table reads, so the
    error is the same on every run (D1 level 3). The parity cases that mix
    failing tables compare only that the batch is rejected;
  - the requests of a `BatchWriteItem` (`core.ValidateBatchWrite`): no
    tables, a table with no requests, then, per table in request order, each
    request validated and compared by its stored key with the requests
    before it (#235, a put and a delete included). The error names the table
    and the position of the repeated request (`request: 3`);
  - the operands of a key condition (#367, checked by the operand walk of
    #368, `language.CheckConditionOperands`, above): a comparison, BETWEEN or
    begins_with whose operand is of a type it does not take (a set, a list, a
    map, a boolean or a null; a number for begins_with, a `size()` included) is
    `Invalid KeyConditionExpression: Incorrect operand type for operator or
    function`, naming the first such operand of the text. Local reads the whole
    expression for it, an OR or a NOT included, before the shape of the
    condition, the key schema, the types of the key and the placeholders no
    expression uses, and after the values and the placeholders with no value;
    an equality takes any type;
  - the shape and types of a key condition. BETWEEN bounds of two types, or out of
    order, are not here: Local reports them in the operand walk of the text (#368,
    #164), ahead of what follows them in the text and of every check of the key
    condition, ConsistentRead on a GSI included, and after what precedes them;
  - the `ExclusiveStartKey` of a Query or Scan (`Table.validateStartKey`, #171,
    [ADR](adr/2026-11-21-reject-invalid-exclusive-start-keys.md)), right after the
    key condition and before the index checks below and `Select`: a number it
    cannot store, then its size, each key attribute (present and of the declared
    type, the table's first), empty values and, for a Query, the key condition.
    It need not name an existing item (#258). On a table it must not sit on the
    inclusive bound the walk ends at (`endsOnBound`): Local and real DynamoDB reject it
    with the predicate text, and no page hands it out (#153, #466); an index accepts it
    and returns an empty page. An empty map
    is not none: Local rejects it as invalid, so both front ends hand it to core (#277);
  - the `ProjectionExpression` of a Query or Scan (its syntax, then undeclared
    `#names`), before the key condition, then a map lookup or list index on a
    key attribute (`pk.x`, `pk[0]`) of the table or of any of its indexes, read
    or not, in the filter, the projection and a Query's key condition, in that
    order (#316, `Table.validateNestedKeyPaths`), after the syntax error of any
    of the expressions (a key condition that does not parse wins over a nested
    key path in the filter, a filter that does not parse over one in the
    projection): for a Query ahead of `ConsistentRead` on a GSI and of the key
    condition's key schema, for a Scan after its
    `Select`, start key and segment. The key named is the first of the table's
    hash and range key, the local indexes' keys, then the global ones', each kind
    by index name ascending, a hash key before its range key. Local walks a Java
    `HashMap` of the index names within a kind, so with several nested keys on
    indexes of one kind it can name another first: an intentional divergence
    (D1 level 3, `e2e/README.md`, #224). A nested path on an attribute that is
    not a key, in a Query's key condition, is `KeyConditionExpressions cannot
    have conditions on nested attributes`; the key condition's operators,
    operands and conditions per key are checked ahead of `ConsistentRead` on a
    GSI and its key schema after it. Then a Query's `FilterExpression`,
    which cannot name a key attribute of the table or index it reads (#255:
    the first in key schema order, hash then range; on a GSI the table's keys
    are plain attributes; a Scan has no such rule;
    `Table.validateFilterKeyAttributes`), after the start key and before
    everything below, and then the attributes of an index Query's
    `FilterExpression`, which must all be projected by the index
    (`Table.validateFilterProjected`), after the key condition and before
    `Select`; then a GSI Query or Scan's `ProjectionExpression`, which must
    only name attributes the GSI projects (`Table.validateIndexProjection`);
  - the key attributes of an item or a key (#163, #213, #274), as Local walks
    them: the table's hash key, then its range key, each missing (which ends
    the walk and is reported where `GetKey` reports it), of another type than
    declared, empty, then over its size limit (`keySchema.firstPrimaryKeyViolation`).
    A scalar (S, N, B) of another type than declared is "Type mismatch for key"
    (the `ValidationError` reason of its item in a transaction); any other
    type (a set, a list, a map, a boolean, a null) is "Invalid attribute value
    type" (#315), as it is for an index key. A set in a key that has duplicate
    members or is empty is reported by the value checks above, which come
    first;
    then the index keys, where one pass over the indexes (LSIs before GSIs, a
    hash key before its range key) reports an empty value, a value of another
    type than the index declares or one over its size limit
    (`Table.firstIndexKeyViolation`). A partition key is at most 2048 bytes and
    a sort key at most 1024, for the table and every index: S counts UTF-8
    bytes, B raw bytes (an N cannot reach either). A table key over the limit
    is "Hash primary key values must be under 2048 bytes, and range primary key
    values must be under 1024 bytes", an index key "Size limit exceeded for Index
    Key ..." (#472). Inside
    a `TransactWriteItems` the first is the `ValidationError` reason of its item
    (as a key type mismatch is) and the second an error of the whole request.
    A Query reads the size of a range key operand before its type and its empty
    value, after the partition key's checks and the BETWEEN bounds: "Aggregated
    size of all range keys has exceeded the size limit of 1024 bytes"; the
    partition key of a Query and an `ExclusiveStartKey` have no size check. See
    the divergences of #274 in `e2e/README.md` (a local index key in an
    `UpdateItem`, and the backfill of `UpdateTable`);
  - `ReturnValues` and `ReturnValuesOnConditionCheckFailure`, including the
    nested shapes of `TransactWriteItems`;
  - `Select`;
  - the `Segment` and `TotalSegments` of a parallel Scan (#155; a Query ignores
    them): after the start key's own checks and `Select`, but before the projection of a GSI. Each needs the other, then `Segment` must lie in
    `[0, TotalSegments-1]`, then `TotalSegments` is at most 1000000
    (`Table.validateSegment`, `core/segment.go`). An item's segment is a hash of
    the table's encoded partition key, so a partition never splits and an
    `ExclusiveStartKey` of another segment is rejected. Local's assignment is not
    reproducible (D1, level 3): the parity cases compare the union of the segments.

  The code is at `core/table.go`, in `validateSearch`, `validateWriteExpressions`,
  `core/search_request.go` (`validateSearchRequest` and its steps),
  `validateKeyCondition*` and `ValidateNoneOrAllOldReturnValues`, and in
  `core/select.go` and `core/segment.go`. A write's expressions are checked through
  `interpreter.ValidateExpressionsInOrder` (#296), and the check of
  unused names and values (`interpreter.UnusedPlaceholders`, in `core`) runs
  after the expression's own checks, so an undeclared name wins; a read's
  projection does the same in `core.ValidateReadProjection`. A Query or Scan checks its
  expressions through `interpreter.ValidateSearchExpression` (#242).

  For a request with several problems, the order is pinned by
  `e2e/parity_validation_order_test.go` against DynamoDB Local. For example,
  `PutItem`, `UpdateItem` and `DeleteItem` report key problems before
  placeholder problems.
- **Table and index definitions** (#200, #212) follow Local's order too:
  - `UpdateTable` (#199) first checks that there is something to update, then
    the billing mode enum, then the GSI updates (null action, name, one update
    per index, the online-index limit, exists or missing, the capacity of an
    index update). Then, when the request changes an index, the attribute
    definitions (each entry, then that no attribute the table lists changes
    type, then that every type is `B`, `N` or `S`, then, for a create, that
    there is at least one: Local ignores the
    definitions of a request that changes no index, with no check, and keeps
    none, so a later create defines its attributes again). The table lists the
    attributes its key and its indexes use, plus the ones the last request that
    changed an index declared; once such a request commits Local forgets the
    others, so a later request can define them again with another type, and
    can't rely on them (`Table.listedAttributes`). A name a request repeats is
    accepted, and the last entry wins. Then, when it creates an index, the
    number of global indexes (#342): a table that has 20 can't take another
    (`LimitExceededException`, "Number of global secondary indexes exceeds
    per-table limit"; the one-index-per-request check came before). Then, when
    the table goes back to provisioned and the request changes indexes, the
    indexes it keeps without capacity (#434, `validateKeptIndexes`: "No
    provisioned throughput specified for the global secondary index"); with no
    index changes Local goes straight to the table, and a kept index with a
    fine table capacity is a Local 500, so minidyn's own check stays last
    there. Then each index to create: its capacity (on a provisioned table), name (3 to 255
    letters, digits, `_`, `-`, `.`), projection (as below), key schema shape and
    key attributes. Then the settings of the table (capacity, then the
    on-demand limits). A problem with an index change is reported ahead of one
    with the table settings, as Local does. Last, minidyn's own checks, which
    Local does not make, so that a request Local rejects gets Local's error:
    (#388) a capacity for an index created on an on-demand table, which
    Local accepts (`validateCreatedCapacity`);
  - `CreateTable` (#272, #212; the two caller-breaking checks, definitions in an
    `UpdateTable` that creates an index and no local index on a hash-only table,
    are in
    [the ADR](adr/2026-12-01-require-attribute-definitions-when-creating-an-index-and-a-range-key-for-local-indexes.md))
    reads the shape of the key schema first
    (`Table.ValidateCreateKeySchema`: empty, more than two elements, then each
    element in order, its type, its name, a name that repeats, a hash key after
    a range one; then no hash key, two hash keys), then the
    `AttributeDefinitions` (none at all, then each entry's name, whether a name
    repeats, its type, then that the type is `B`, `N` or `S`:
    `Table.SetCreateAttributeDefinitions`), then the key attributes of the table
    (`Table.CreatePrimaryIndex`), then the indexes (`Table.AddIndexes`). A local
    index on a table with no sort key comes first. Then the number of local
    indexes (#342): more than 5 fail with "Cannot have more than 5 local
    secondary indexes per table", before any of them is read. Then each LSI in
    order completely: its name (3 to 255 letters, digits, `_`, `-`, `.`), whether the
    name came before, projection (see below), key schema shape, a range key, the table's
    hash key, the definition of its range key. Then the number of global
    indexes: more than 20 fail with "GlobalSecondaryIndex count exceeds the
    per-table limit" (a `ValidationException`, unlike `UpdateTable`'s), before
    any of them is read. Then an empty list of GSIs, an
    error as Local has it (an empty LSI list is fine), then each GSI: its
    capacity first on a provisioned table (an on-demand table takes none, see the
    end of this item), then the same name checks (also against the LSIs),
    projection, key schema shape, then that each key attribute is defined, the
    first one that is not in schema order being the one named. The key schema of
    an index is read as the table's, except that a global index takes up to
    four hash and four range attributes, eight in all (#239): more than eight
    elements come first (`Key Schema too big`), before the elements are read;
    more than four hash (`Too many partition keys`) or four range ones (`Too
    many sort keys`) come after them. Local reads each element in order, so a
    problem of one comes before any problem of the next, whatever its kind.
    The projection of an index (#369, `validateProjection`) is read right after
    its name and before its key schema, in the same order for both kinds of index
    and for `UpdateTable`: the type must be `INCLUDE`, `ALL` or `KEYS_ONLY`;
    `NonKeyAttributes` only with `INCLUDE`, and then at least one; each name in
    order must be present, 1 to 255 bytes and not one listed before (so a repeat
    ahead of an empty name is the repeat that is reported); and the names listed
    by all the indexes read so far, this one included, are at most 100. Local
    counts what each index lists (a name two indexes list counts twice, a key
    attribute counts, an `ALL` index counts none) and words the error as "No
    more than 20 attributes per table can be projected into Local Secondary
    Indices", a text that fits neither the limit nor the kinds of index.
    Because the count runs index by index, an earlier index's count is reported
    before a later index's own problems, and a later index's name before its count.
    Then, in `Table.ValidateCreate`, that every definition is a key of the
    table or of an index, then the capacity and the on-demand limits of the
    table, and last minidyn's own rejection of a capacity for a global index of
    an on-demand table (#388): Local accepts it, so the error comes only once
    every check above has passed (the first such index in the request is
    named). Local words an unused definition as a mismatch of counts that names
    no attribute; minidyn adds the unused names, sorted, as detail. A GSI takes
    up to four attributes in each part of its key, in Local and in minidyn
    (#239, see D9);
  - `DescribeTable` lists the attribute definitions of a new table in the order
    of the request. After an `UpdateTable` that changes an index Local lists
    them in the order of its own hash map and keeps the ones the request
    declared even if no key uses them; minidyn lists those, sorted by name.
  - The description (`DescribeTable`, and the one `CreateTable`, `UpdateTable`
    and `DeleteTable` return) lists the global indexes and then the local ones,
    each kind sorted by index name (#454, `listedIndexes` in
    `core/index_order.go`). Local lists each kind in the iteration order of its
    own Java `HashMap` of the index names (the hash of the name, then the order
    the indexes were added), which is neither the request order nor name
    order, and no documentation describes it: an intentional divergence (D1
    level 3, `e2e/README.md`), as for the attribute definitions above (#341,
    still open). An `UpdateTable` that deletes an index lists it in its
    place, sorted by name among the others, as `DELETING`, as Local lists it in
    its own place. No state is kept for the order, so no read or write path
    allocates for it. `TestE2E_IndexOrder` asserts each engine's order.
- **Moved to `core` in three steps (#243):** the front ends used to run their
  own pre-check of unused names and values, ReturnValuesOnConditionCheckFailure
  and ReturnConsumedCapacity before `core`, in an order Local does not use.
  Query and Scan have no pre-check any more (#242): `SearchData` orders every
  check. Step 1 moved PutItem, DeleteItem and GetItem, and step 2 UpdateItem:
  the checks live in `core.Table.Put`, `Delete`, `GetItem` and `Update`
  (`validateMapsNeedExpression`, `validatePlaceholderKeys`,
  `validateUnusedPlaceholders`), shared by both front ends, in the order Local
  answers them:
  - PutItem: the enums (#463), the table, names or values sent with no condition,
    the item's numbers and size, its key values and missing key, the
    keys of the placeholders, the numbers of the condition values, the
    condition's own problems, then the names and values it does not use.
  - DeleteItem: the enums, the table, names or values sent with no
    condition, the key, the keys of the placeholders, the numbers, the
    condition's own problems, then the unused names and values.
  - UpdateItem: the enums, the table, the legacy parameters, names or
    values sent with no expression (before the key), the key, the keys of the
    placeholders, the numbers, sizes and name entries (`validateUpdateLimits`),
    the update expression's own problems (syntax, static errors, operands,
    overlapping paths, redundant parentheses, a clause used twice), then the
    condition's, the names and values it and the update do not use, a nested
    key path of the condition, a target on the table's key and a
    nested key path of the update.
  - GetItem: names sent with no projection (before the table; a front end
    calls `core.ValidateReadNamesNeedProjection`), the table, the keys of the
    names, the projection's own problems, the unused names, then the key. The
    projection's problems are its size, syntax, reserved words, then its paths
    from the last to the first, as the targets of an update are
    (`language.CheckDocumentPaths`, #435): an undeclared name in a path, two
    paths where one is the other or lies inside it (`a, a`, `a.b, a`, `#a, a`
    with `#a` = `a`), `Two document paths overlap with each other`, and two
    paths that at the first step where they differ step into a map once and a
    list once (`a[0], a.b`), `Two document paths conflict with each other`.
    It is one check, in `interpreter.CheckProjection`, for GetItem, Query, Scan,
    BatchGetItem and TransactGetItems, followed by the unused names in the
    same call (`core.ValidateReadProjection`). With more than two paths Local names a pair of its own (#341),
    so the parity cases compare those texts up to `path one`; minidyn names
    the first pair from the first path to the last, as real DynamoDB does
    (#473), and for an update the first of its walk, from the last, which real
    DynamoDB does too.

  A placeholder is unused when no expression has it as a token
  (`interpreter.UnusedPlaceholders`): `#aa` does not use `#a`. GetItem,
  BatchGetItem and TransactGetItems check it in
  `core.ValidateReadProjection`; Query and Scan run the same check in
  `core/search_request.go` (`validateSearchUnusedPlaceholders`).

  Step 3 (#243) moved the rest:
  - `ReturnConsumedCapacity`: Local ignores an invalid value on every
    operation (reads, writes, batches and transactions) and does the work.
    minidyn rejects it, first only when nothing else would fail (#243, #448),
    and since #463 ahead of the rest of the request, as real DynamoDB does.
  - UpdateItem, PutItem and DeleteItem: the names or values sent with no
    expression come before the legacy parameters, and a legacy parameter next
    to an expression is Local's own error (D3).
  - UpdateItem: the names or values sent as `{}`
    (`core.ValidateEmptyAttributeMaps`) come after the key; no front end
    checks them. PutItem, DeleteItem and GetItem check names or values sent
    as `{}` in the engine (`core.ValidateEmptyAttributeMaps`, read from the
    request as the front end sent it), before the table lookup; each
    TransactGetItems item runs it in the engine, after its table lookup.
  - TransactWriteItems: an item's own expressions (syntax, static checks,
    undefined placeholders, update targets that overlap or conflict), then
    its unused names and values, are checked in `core.ValidateWriteValues`,
    in the item's turn, so they come before the shape of the items after it
    and before the tables, after the item's
    `ReturnValuesOnConditionCheckFailure` (#463). A
    native matcher or updater has no DynamoDB syntax to check
    (`core.LabeledWriteExpressionsFor`). The walk stops there and the engine
    reports an error of an expression (`inItemTurn`, `core.IsInItemTurn`)
    after the `ClientRequestToken` lookup: a repeated token with other
    parameters is an `IdempotentParameterMismatchException` first, as the API
    reference says (D1). An unused name or value comes before the lookup, as on
    real DynamoDB for a name and on Local for both (#470;
    `TestE2E_TransactWriteClientRequestTokenMismatchVersusUnusedName`).
  - UpdateItem, PutItem and DeleteItem: an expression sent as `""` is that
    expression's error and comes before a legacy parameter
    (`AttributeUpdates`, `Expected`, `ConditionalOperator`).
  - BatchGetItem (#446, fixed): the names sent with no projection are
    checked first of all, in any entry
    (`core.ValidateBatchGetNamesNeedProjection`, ahead of the legacy
    parameters and `core.ValidateBatchGetKeys`). The keys of the names, the
    projection and the unused names of an entry are checked in
    `core.ReadBatchGet`, after the tables and keys of every entry, as Local
    does, and no front end checks them. The names sent as `{}` are checked
    there too, entry by entry, before the projection of that entry.

  The overlap or conflict of an update's targets (#435) is reported ahead of
  an unused name or value, and, in a transaction, ahead of the table and the
  key of that item (#444, fixed).
- **Why:** with per-item checks, the same bad request passes on an empty table
  and fails on a full one, and the error depends on the data.
- **Check:** is a new validation reachable on an empty table? Does a unit test
  pin the error order when a request has several problems?
- **ADRs:** [`2026-06-22-validate-a-request-once-before-reading-any-item.md`](adr/2026-06-22-validate-a-request-once-before-reading-any-item.md),
  [`2026-12-09-validate-the-last-front-end-checks-in-core-in-locals-order.md`](adr/2026-12-09-validate-the-last-front-end-checks-in-core-in-locals-order.md)

### D4. Errors: DynamoDB's exact text, then minidyn detail after ` | `

- **Decision:**
  - The message starts with DynamoDB's exact text, including any `;` part
    DynamoDB returns.
  - Whatever minidyn knows that DynamoDB's text does not say goes after
    ` | ` as `key: value` pairs. Build it with `types.WithDetail(msg, k, v, ...)`,
    or `types.Detail(...)` when wrapping an error. Examples of such context: the
    attribute or path, the index, the table, the operator or function, the
    operand position, the actual type.
  - Reuse the existing keys: `index`, `table`, `attribute`, `field`, `path`,
    `operand`, `operator`, `function`, `operand type`, `target type`, `reason`,
    `key`, `condition`, `count`, `limit`, `request`, `expression`,
    `operand types`.
  - When you change a minidyn-only message to DynamoDB's text, **keep the old
    context** by moving it into the detail. Never drop it.
  - Do not reuse a DynamoDB message for a condition it was not written for. If
    you must (for example, Local answers with a 500), add a `reason:` detail.
- **Standalone writes (#472):** real DynamoDB words some errors of a `PutItem`
  or an `UpdateItem` differently from the same error in a batch, a transaction or
  a read: it adds `1 validation error detected: `, and drops the
  `ExpressionAttributeNames contains invalid value: ` wrapper of a name that is
  too long. `core` returns the error of the other operations with the standalone
  text beside it, and the engine picks it with `core.PutItemError` or
  `core.UpdateItemError`. Only what is recorded is worded so.
- **Mechanics on `main`:**
  - `core` returns `types.NewError(code, message, nil)`. It also wraps
    interpreter errors from conditions, updates and `SearchData` into
    `ValidationException`.
  - Front ends must not check `errors.Is(err, interpreter.ErrSyntaxError)`
    on errors from `core`: `types.Error` does not unwrap, so such a check
    never matches. The last ones were removed in #233, and
    `core/update_errors_test.go` pins that `Update` errors arrive as
    `ValidationException`.
  - `GetItem` goes through `core` too (`Table.GetItem`): it checks the
    projection, then the key, and returns the error as a `types.Error`.
    `BatchGetItem` goes through `core.ReadBatchGet`, which checks every table
    and key of the batch, then the projection of each entry. The front ends have no conversion
    of their own left. A transactional `ConditionCheck` reads its item with
    `Table.GetItem`, and the keys of a `TransactGetItems` go through
    `Table.CheckedKeyOf`, so they use the same key check.
  - `ResourceNotFoundException` comes from `core` for a missing index and for
    a missing table (`core.TableNotFoundError`); the engine maps it with
    `sdkmap.MapKnownError`.
  - `ErrUnsupportedFeature` is what `Native` returns when nothing is
    registered, which drives the `Match` fallback. `Language` returns it for an
    attribute type it cannot evaluate.
  - The engine turns a `types.Error` into the SDK error with
    `sdkmap.MapKnownError`, the same for both front ends; the front ends have
    no mapping of errors of their own left.
  - Build a failed condition with `core.ConditionalCheckFailed`. With
    `ReturnValuesOnConditionCheckFailure=ALL_OLD` it attaches a copy of the
    existing item, and nothing when the item is missing. `Put`, `Update`,
    `Delete` and transactional `ConditionCheck` all use it (#157).
  - The parity normalizer strips everything from the last ` | `, so detail
    never affects parity.
  - The errors whose DynamoDB text names nothing carry the context in scope
    (#192): a missing table (`table`), `CreateTable` of an existing table
    (`table`), a second operation on one item in a transaction (`table`,
    `key`), a failed condition on `Put`, `Update` and `Delete` (`table`,
    `condition`), a batch over its limit (`count`, `limit`), a write request
    without exactly one operation (`table`, `request`), a `ListTables` limit
    out of range (`limit`), a `BETWEEN` of two types (`operand types`) and a
    malformed expression node (`expression`). The front ends and the engine
    build the table, transaction, batch and write-request errors through the
    `core` helpers (`TableNotFoundError`, `TableInUseMessage`,
    `BatchWriteShapeError`, `TooManyItemsError`); the engine builds those of
    the transactions (`Table.DuplicateTransactItemError`). The per-item reasons of a
    transaction stay DynamoDB's own text, with no detail.
- **Why:** the parity tests can compare messages exactly, and people still
  get a useful message when debugging their tests.
- **Check:** is any new or changed error a bare DynamoDB message where the code
  at that site knows the path, index, attribute or type?
- **ADR:** [`2026-11-06-append-minidyn-detail-to-dynamodb-errors-after-a-pipe.md`](adr/2026-11-06-append-minidyn-detail-to-dynamodb-errors-after-a-pipe.md)

### D5. Interpreter objects: capabilities through interfaces, missing values are `UNDEFINED`

- **Decision:**
  - Values are `language.Object`s.
  - What an object can do is expressed as an interface it implements (in
    `interpreter/language/object.go`):
    - `ContainerObject` (`contains`)
    - `SizableObject` (`size`)
    - `PrefixObject` (`begins_with`)
    - `AppendableObject` (`ADD`)
    - `DetachableObject` (`DELETE`)
  - A new built-in or operator dispatches through such an interface. Add a new
    interface when none fits; do not use a type switch on `*String`, `*Binary`
    and so on.
  - A path that does not resolve evaluates to `UNDEFINED`.
  - In conditions, functions and comparisons return `false` (or no size) when
    they receive a missing value, or a value of the wrong type read from the
    item. They return an error only when the type is known from the expression
    alone, such as a `:value` of the wrong type (#143, since #221).
  - Evaluation returns `*language.Error` objects, never panics, and never uses
    Go errors.
- **Why:** an interface keeps each type's behavior next to the type, and adding
  a type stays a local change. The `UNDEFINED` and `false` rules are how
  DynamoDB behaves on real data. The interface call costs nothing measurable
  next to the rest of an evaluation, so speed is not a reason to skip it.
- **Note:** a concrete assertion is fine where that type is the only one
  possible, such as arithmetic on `*Number`, `list_append` on `*List`, or
  `indexAccessor.Get`/`Set` on `*Map`/`*List`.
- **Numbers are decimal text, never `float64`:** `*Number` holds the N text in
  the form DynamoDB stores (`types.NormalizeNumber`: no leading or trailing
  zeros, no exponent), and `*NumberSet` keys its members the same way. Equality
  is text equality; ordering and arithmetic go through `types.Decimal`, which
  is exact up to 38 significant digits and fails with DynamoDB's "only supports
  precision up to 38 digits" beyond. Every item read into the interpreter is
  written back (an update rewrites the whole item), so a `float64` anywhere on
  that path rounds values it never meant to change (#259).
- **Check:** does the diff add a new `switch x.(type)` over value types, or an
  `x.(*String)` assertion, where an interface fits? Does a number go through
  `float64`?
- **ADR:** [`2026-11-07-dispatch-interpreter-values-through-capability-interfaces.md`](adr/2026-11-07-dispatch-interpreter-values-through-capability-interfaces.md)

### D6. Parse and scan each expression text once

- **Decision:**
  - Anything derived only from the expression text belongs in the bounded,
    process-wide cache keyed by that text: the parse, placeholder lists,
    operand-count errors, key condition analysis. It does not belong in a fresh
    lexer pass per request or per item.
  - The AST is never changed by evaluation, so cached entries are shared.
  - Do not lex the same expression twice in one request. Do not repeat in an
    inner layer a check an outer layer has already made.
- **On `main`:**
  - `parseCondition` and `maxParsedExpressions` in
    `interpreter/language_cache.go` cache condition, filter and key-condition
    texts. `Match`, `ValidateFunctionOperandCounts` and the key condition code
    use them.
  - `exprPlaceholders` caches the `#names` and `:values` of any expression
    text, update and projection expressions included, scanned in one lexer
    pass. Every placeholder validator reads it (#207).
  - `parseUpdate` caches update expressions (#165). `Language.Update`, the
    primary-key target check and the `UPDATED_*` target paths
    (`interpreter.UpdateTargetPaths`) all read the same parse.
  - `parseProjection` caches projection expressions. `interpreter.CheckProjection`
    validates one and returns the parse, which `Language.ProjectChecked` uses,
    so `Table.GetItem` and `core.ReadBatchGet` check a projection once.
- **Why:** tests repeat the same expressions constantly, and repeated lexing
  was the largest avoidable cost in `UpdateItem`.
- **Check:** does the diff call `language.NewLexer` or `NewParser` on a request
  path for a text the cache could hold?
- **ADR:** [`2026-11-02-parse-each-expression-text-once-in-a-shared-cache.md`](adr/2026-11-02-parse-each-expression-text-once-in-a-shared-cache.md)

### D7. One lock per client; `core` is not safe for concurrent use

- **Decision:**
  - Each front end's `Client` holds one `internal/frontend.Engine`, and the
    engine has one `sync.Mutex`, the client lock. A public operation takes it
    once at the top and calls `core` directly. It does not call other locked
    public methods. Every operation lives in the engine and takes the lock
    itself; no test of a front end takes it from outside, and the engine's own
    tests probe it through its unexported field.
  - `core.Table` and the interpreter do no locking. The exceptions are
    `interpreter/language_cache.go`, whose four expression caches
    (placeholders, conditions, updates, projections) each have their own
    mutex, and `interpreter.Native`, whose matcher and updater maps are
    guarded by its own `RWMutex` (#250). Every table of a client holds the
    engine's `interpreter.Interpreter` (the `*Native` when native is used,
    see [`2026-12-02-drop-native-registrations-with-their-table.md`](adr/2026-12-02-drop-native-registrations-with-their-table.md))
    and its `*Language`, shared by pointer, so `AddMatcher`,
    `AddUpdater` (callable on the object `GetNativeInterpreter` returns) and
    `ActivateDebug` reach existing and later tables, and registration is safe
    while operations run (an operation may still see the old or the new
    matcher). Matchers and updaters run outside that mutex, under the client
    lock. See [`2026-11-22-share-interpreter-settings-by-pointer-and-lock-native-registration.md`](adr/2026-11-22-share-interpreter-settings-by-pointer-and-lock-native-registration.md).
- **On `main`:**
  - Every public operation of both front ends takes the lock once at the top
    and holds it for the whole call: the table operations (`CreateTable`,
    `UpdateTable`, `DeleteTable`, `DescribeTable`, `ListTables`), the item
    operations, the batches (`BatchWriteItem`, `BatchGetItem`), the
    transactions, `ClearTable`, `ClearAllTables`, `Reset` and the test knobs
    (failure emulation, the interpreter and index-activation settings). In
    `aws-v2` the knobs also include `SetInterpreter` and `GetNativeInterpreter`;
    `server` has no such methods. The table operations, `ClearTable`,
    `ClearAllTables`, `Reset`, the single-item operations (`PutItem`,
    `GetItem`, `UpdateItem`, `DeleteItem`), the transactions
    (`TransactWriteItems`, `TransactGetItems`) and the knobs are methods of the
    engine, which takes the lock itself, as do the batches (`BatchWriteItem`,
    `BatchGetItem`) and the searches (`Query`, `Scan`).
  - The functions that a front end hands to an operation of the
    engine (`load`, `key` and `keys`, which map the request, `done`, which
    maps the answer, and a batch's `unprocessed`) are front-end code that the
    engine runs under its lock. They must not call the engine, whose
    operations would wait for the lock they run under; only `unprocessed`
    reads `UnprocessedMatcher`, which assumes the lock is held. `done` maps the item the engine answers, which can be the stored
    one, and keeps no reference to it, so a concurrent writer never races with
    the mapping.
  - A batch or transaction does not call another public method, and none is
    left in a front end: they run in the engine, whose `load` functions map
    the request under the lock, once, and no variant of an engine operation
    leaves the lock to its caller. A TransactWriteItems has one `load`: the
    item count, the token length and a global emulated failure come before it,
    and a failure armed for a table after it. A TransactGetItems has `load`,
    `key` and `done`: `load` maps the cheap fields of each entry, right after
    the count, `key(i)` maps a key when the walk reaches its entry, and the
    errors of an entry without a Get come before the emulated failure (#319).
    A BatchWriteItem has `load`, which runs after the emulated
    failure and maps every request, because the whole batch is validated
    before any is applied (D8). A BatchGetItem has `load`, which returns the
    cheap fields of each entry and runs first, `keys`, which maps all the keys
    where the old code did, after the emulated failure, and `done`, which maps
    the answer. A helper that a front end writes for a hook says in its comment
    that the engine runs it under the lock.
  - So a batch or transaction is not interleaved with any other call, and its
    unprocessed-item matchers run with the lock held (a matcher must not call
    the client). The engine holds the matchers as `any`, and a front end hands
    a batch a `func(table string, i int) bool` that reads one back with
    `UnprocessedMatcher` and asserts its type; the engine calls it under the
    lock, and only when one is armed. The same holds for native-interpreter matchers and updaters
    (`AddMatcher`, `AddUpdater`) and for a custom interpreter set with
    `SetInterpreter`: they run under the lock too, so they must not call the
    client either.
  - The `ClientRequestToken` ledger of `TransactWriteItems` (`core.TransactTokens`,
    #345) is a field of each client's engine, used under the lock; `Reset`
    clears it.
  - The engine exports no accessor of its lock, its tables or its token
    ledger: step 3 of #456 removed the four transitional ones (`Unlock`,
    `TryLock`, `LockedTables`, `Tokens`) with the white-box tests of the front
    ends that needed them. The engine's own tests use its unexported fields.
    `UnprocessedMatcher` stays, for the closures a front end hands a batch.
    The front ends keep no unexported copy of `failureErrFor`, `getTable` or
    `checkTableName` either.
  - An exception to "the engine owns the state": aws-v2's
    `itemCollectionMetrics` is adapter state, not engine state. It stays in the
    aws-v2 `Client`, as an `atomic.Pointer` that `SetItemCollectionMetrics`
    stores and every `BatchWriteItem` that applied reads, with no lock. It is
    the one knob that is not a call of the engine. It is deprecated, and its
    removal ends the exception (#481).
- **Why:** a single lock is simple to reason about. minidyn's goal is
  correctness, not throughput.
- **Check:** does a new public method take the lock (the engine's) before it
  touches the tables, and avoid calling another locked method? Does a new
  method of the engine take the lock, or say that its caller must?
- **ADRs:** [`2026-11-11-hold-one-client-lock-per-public-operation.md`](adr/2026-11-11-hold-one-client-lock-per-public-operation.md),
  [`2026-12-10-share-front-end-logic-in-internal-packages.md`](adr/2026-12-10-share-front-end-logic-in-internal-packages.md)

### D8. A request applies completely or not at all

- **Decision:**
  - Validate everything before changing anything.
  - Where a failure can only be found mid-write, for example an index
    rejecting the item after the item was stored, restore the previous state so
    the table and every index match their state before the request.
- **On `main`, item writes:** `Put` and `Update` compute every index key
  (`indexKeysOf`) before storing anything, so an index that rejects the item
  leaves the table and its indexes untouched. `Update` restores the item it
  changed in place when evaluation or index validation fails (#163).
- **On `main`, table definitions:**
  - `Table.UpdateTable` validates every GSI change, the attribute definitions
    and the table settings (billing mode, capacity, on-demand limits, deletion
    protection) and builds any created index before it changes anything, and
    restores the attribute definitions and the settings if filling a created
    index fails.
  - `CreateTable` registers the table only after `Table.AddIndexes` has built
    every index and `Table.ValidateCreate` has succeeded, so a rejected request
    leaves no table behind.
- **On `main`, transactions:**
  - `core.ApplyTransactWrite` watches each table a `TransactWriteItems` reaches
    with a `core.Undo` (#158), in the item's turn, so a table no item reached
    is not watched (#450). While a table is watched, the first write to each
    key records the item as it was (or that it was absent) and the index
    entries it held; `Rewind` puts those keys back,
    last to first. The cost depends on the items written, not on the table
    size, and a transaction that applies copies nothing else.
  - The items are applied in order by `core.ApplyTransactWrite` (#181), which
    the engine drives through `core.TransactWrite`. It judges every item,
    as Local does: each failed condition and each validation error that
    carries a cancellation code (`core.TransactItemReason`) is the reason at
    its position, `None` for the others. An error of the whole request, and a
    second operation on one item, win over the reasons wherever they are. An
    item is judged before its target is looked up and a failed item does not
    take its target, so a failed condition on an item an earlier one took is
    its reason, not a duplicate. An item is judged against the state the
    earlier items left, also when it repeats their target (#425): a Put or
    an Update has created the item, a Delete has removed it. The duplicate
    error comes only when the repeated item's condition passes. The tables
    are never rewound in the middle of a transaction.
  - A transaction that does not apply rewinds its undo log, which puts back
    only the keys it wrote.
  - Isolation is the client mutex, not item locks (see `docs/operations.md`).
  - The cost of a rollback depends on the items written, not on the table
    size (see `benchmarks/README.md`).
- **On `main`, batches:**
  - `BatchWriteItem` validates every request (key shape and values, index
    keys, table existence) before it applies any, so an invalid request
    rejects the whole batch. The orchestration is `core.ValidateBatchWrite`,
    built on `Table.CheckedKeyOf` and the put check that returns the storage
    key (`validatedPutKey`), the same steps Put and Delete run. The front
    ends only map shapes. minidyn reports a missing table only when every
    request of the existing tables is valid, and between two invalid tables
    the first by name, because the request is a map and has no order. Both
    are minidyn's choices (D1 level 3): DynamoDB Local's order between a
    missing table and an invalid request depends on the wire order and the
    table schema, so the parity test compares only that the batch is
    rejected and nothing is written.
  - The validation and the writes run under one lock acquisition (D7), so
    the guarantee also holds against another call that changes a table while
    the batch runs.
  - A request with an empty Item or Key is validated like any other: the
    front ends keep an empty map non-nil, and core rejects it up front (#309).
    A request that sets neither Put nor Delete, which is an Item or Key left
    out of the wire request, is rejected in the pass that checks numbers.
  - The requests are then applied one at a time. DynamoDB does not make a
    batch atomic either.
- **Why:** a half-applied write leaves the base table and its indexes out of
  step. Such bugs appear later as wrong query results.
- **Check:** can any new error path return after a mutation without restoring
  it? Does a test assert the table **and its indexes** after a failure?
- **ADR:** [`2026-11-07-apply-a-write-completely-or-not-at-all.md`](adr/2026-11-07-apply-a-write-completely-or-not-at-all.md)

### D9. Storage and keys

- **Decision:**
  - Items live in `Table.Data` under an encoded primary key, and
    `Table.SortedKeys` orders them.
  - Each index keeps references (`refs`, `sortedRefs`) from its own key to
    primary keys, and applies its projection when read (`index.ProjectItem`).
  - Stored keys are **opaque**: compare and build them only through the key
    schema (`keySchema.GetKey`), never by parsing or formatting strings.
  - A key schema is two **ordered lists** of attributes, hash and range, in the
    order of the request, never a single hash and a single range name
    ([ADR](adr/2026-11-21-key-schemas-hold-ordered-attribute-lists.md), #239).
    Code that reads every key attribute loops over the lists
    (`keySchema.attrs`, `keySchema.parts`); `hashName` and `rangeName` read the
    one attribute of each part that the primary key and a local index have.
- **On `main`:** keys use a typed, order-preserving encoding
  (`core/key_encoding.go`, #147, #148, #149), and two different keys never
  encode to the same value:
  - N sorts numerically. Equal spellings (`1`, `1.0`, `01`, `1e0`) encode to
    the same key.
  - B and S sort by their bytes.
  - A partition's prefix never matches another partition.
  - Range queries, `begins_with` and `ExclusiveStartKey` paging work on the
    encoding.
  - An N value DynamoDB cannot store fails with DynamoDB's own text.
- **Multi-attribute keys (#239):** the table's primary key and a local index
  have one hash and at most one range attribute. A global index has 1 to 4
  hash and 0 to 4 range attributes, 8 at most, and `DescribeTable` lists every
  one in the order of the request.
  - The stored key of an index entry is the encoding of each attribute in
    schema order, hash attributes first. Each encoded part is prefix-free (S
    and B end with `0x00 0x01`, an N ends with its terminator), so the keys
    that start with the encoding of a leading run of attributes are one run of
    the sorted keys, and the order of two keys is the order of the tuples.
  - A Query seeks the hash attributes plus the leading range attributes that
    have an equality (`keyPrefix`); the condition on the next range attribute
    is evaluated on each key of the run. The key condition rules (equality on
    every hash attribute, equalities on a leading run of range attributes and
    one condition on the next) and their error texts are
    `interpreter.ValidateKeyCondition`, which words a schema with one
    attribute per part as before.
  - An item that lacks any key attribute is not in the index. A write checks
    every attribute in schema order (type, empty value, size), then the
    attributes of a part together: Local limits the hash attributes of an
    index to 2048 bytes together and the range attributes to 1024
    (`aggregateKeySize`). An S and a B count their bytes and an N counts its
    DynamoDB size (`numberBytes`), and the error names only the attributes
    the item has. Only a put (also in a batch or a transaction) checks the
    sum: an `UpdateItem` or a transaction `Update` that pushes a part over the
    limit succeeds and the item stays in the index, and so does a backfill by
    `UpdateTable`, as on Local. The error is an `*indexKeyError`
    (Local's text plus detail), and `errors.Is(err, ErrIndexKeySize)` holds.
  - `LastEvaluatedKey` holds every attribute of the index key and of the
    table key.
  - A page of a Query or Scan stops at `Limit` or after the item that brings
    what it read to 1 MiB (`core/page_size.go`, #466,
    [ADR](adr/2026-12-28-stop-a-page-at-1-mib.md)), before the filter. An index
    weighs its entries, as it is billed.
- **Why:** keys must sort the way DynamoDB sorts them, and two different keys
  must never collide.
- **Check:** does new code split, parse or concatenate key strings instead of
  going through the key schema? Does it assume one hash and one range
  attribute where an index can have several?
- **ADRs:** [`2026-11-07-encode-stored-keys-by-type-as-opaque-strings.md`](adr/2026-11-07-encode-stored-keys-by-type-as-opaque-strings.md),
  [`2026-11-21-key-schemas-hold-ordered-attribute-lists.md`](adr/2026-11-21-key-schemas-hold-ordered-attribute-lists.md)

### D10. Reuse before adding; measure before optimizing

- **Decision:**
  - Before writing a helper, look for an existing one. Examples:
    - `ExtractPath` for document paths;
    - `types.WithDetail` for error detail;
    - `types.ValidateItemMap` for items;
    - `keySchema.validatePrimaryKeyMap` for key maps;
    - `index.ProjectItem` for projections;
    - the `capacity` functions.
  - Do not duplicate a loop or a validator with only its message changed.
    Share the logic and let each caller build its own message.
  - Prefer a plain predicate to a callback. A validator that takes its error
    text as a function reads across two functions (#252).
  - Prefer separate entry points to a flag parameter that changes the order of
    checks: `Table.GetItem` and `core.ReadBatchGet` each have a fixed order
    (#245).
  - Put code in the file that owns its concept, not in a new file per issue
    or fix. Key validation belongs in `core/key_schema.go`, table and index
    checks in `core/table.go` or `core/index.go`, and expression behavior in
    the interpreter file it extends. Create a file only for a new concept
    that stands on its own, such as `core/select.go` for the `Select`
    parameter or `core/key_encoding.go` for the key encoding. Test files can
    be grouped by behavior.
  - A performance argument needs a benchmark in `benchmarks/`, with ns/op,
    B/op and allocs/op taken before and after on an otherwise idle machine.
- **Check:** before adding a helper, grep for the DynamoDB message and for the
  path or key operation. If one exists, call it. Does the diff add a
  non-test file named after a fix instead of a concept?
- **ADR:** [`2026-11-08-reuse-existing-code-and-put-it-in-the-file-that-owns-the-concept.md`](adr/2026-11-08-reuse-existing-code-and-put-it-in-the-file-that-owns-the-concept.md)

### D11. Tests are the specification

- **Decision:**
  - Every behavior change starts with a failing test, in the package that owns
    the behavior (D2). A change to front-end code needs tests in both front
    ends. New DynamoDB behavior gets a parity case in `e2e/`.
  - Parity tests are never weakened. When an issue is fixed, remove its
    `knownIssue` markers, fuzzer restrictions (`e2e/fuzz_gen_test.go`) and
    `parity-surface` allowlist entries. The exception is an intentional
    divergence (D1): its test asserts each engine. A Query's `LastEvaluatedKey`
    and the `ExclusiveStartKey` at the bound follow Local (#466), except
    the `LastEvaluatedKey` on an index over the table's sort key.
  - Run the differential fuzzer (see `e2e/README.md`) when request handling,
    key encoding or validation order changes. Skip it after a rebase with no
    conflicts.
- The commands and the coverage gate are in `.agents/agents/qa-engineer.md`
  and `e2e/README.md`.
- **Check:** is there a test that failed before the change? Was any `e2e/`
  assertion edited?
- **ADR:** [`2026-11-02-make-parity-tests-the-specification-with-known-issue-markers.md`](adr/2026-11-02-make-parity-tests-the-specification-with-known-issue-markers.md)

### D12. `ReturnValues` in `core`, consumed capacity in the front ends

- **Decision:**
  - `core` validates the `ReturnValues` enums and computes the attributes to
    return: `ALL_OLD` for `Put`/`Delete`, `*_OLD`/`*_NEW` for `Update`, and the
    failed-condition item. `UPDATED_OLD` and `UPDATED_NEW` hold only the written
    paths, in the shape of a projection, as real DynamoDB returns them (#465).
  - Consumed capacity is a front-end concern:
    - every operation parses the mode (`capacity.ParseMode`) before it
      calls `core`, and an invalid one, which Local ignores, is rejected ahead
      of the rest of the request, as real DynamoDB does (#463, see "Request
      enums" below).
      The two transactions and the two batches bill in the engine (#479
      and #480): the front end passes the text of the mode and maps the
      `[]*capacity.Consumed` back. A BatchWriteItem sizes each request before
      it applies it (`capacity.WriteTarget` and `capacity.WriteAccumulator`),
      and a BatchGetItem bills the stored item of each key it did not leave
      unprocessed (`capacity.ConsumedByTable`);
    - the front ends map the wire shape of it (`server/capacity.go`,
      `aws-v2/client/capacity.go`). A `Query` or `Scan` bills in the engine
      too (#482), from the items `SearchData` read
      (`SearchResult.ReadItems` and `FetchedItems`, asked for with
      `QueryInput.TrackRead`, which the engine sets) through
      `capacity.ForSearch`, and hands the front end the
      `*capacity.Consumed` with the page;
    - it never changes what `core` returns.
- **Check:** does capacity logic appear in `core`? Does a `ReturnValues` rule
  appear in a front end?
- **ADRs:** [`2026-06-19-compute-return-values-in-core-and-consumed-capacity-in-the-front-ends.md`](adr/2026-06-19-compute-return-values-in-core-and-consumed-capacity-in-the-front-ends.md),
  [`2026-12-09-validate-the-last-front-end-checks-in-core-in-locals-order.md`](adr/2026-12-09-validate-the-last-front-end-checks-in-core-in-locals-order.md),
  [`2026-12-10-share-front-end-logic-in-internal-packages.md`](adr/2026-12-10-share-front-end-logic-in-internal-packages.md)

### D13. Test knobs are front-end state

- **Decision:** the state of these knobs (all but `SetItemCollectionMetrics` of
  `aws-v2/client`, which stores its metrics in the adapter, D7) lives in the
  `internal/frontend.Engine` that each front-end `Client` holds, so there is one copy of it, and the knobs
  have the same meaning in both front ends:
  - failure emulation (`EmulateFailure`, `EmulateFailureForTable`, the
    unprocessed-items emulation);
  - the index activation delay;
  - the `ClientRequestToken` clock;
  - the native interpreter.

  The exported knobs (`EmulateFailure` and the rest) stay in each front end,
  which maps its own arguments (a `FailureCondition`, a predicate over its wire
  type) and calls the engine. The engine stores a predicate of
  `EmulateUnprocessedItems` without knowing its type, and never calls it
  itself: the batch operations call the `func(table string, i int) bool` that
  the front end builds, which reads the predicate back and asserts its type.
  `core` carries no
  failure-injection logic. Two knobs are stored on
  `core.Table` because the table needs them: `UseNativeInterpreter` (matching
  and updating) and `IndexActivationDelay` (`Description`). The engine sets
  both; `core` never reads client state.
- **Native interpreter (#297, #298):** `core.Table.NativeInterpreter` is an
  `interpreter.Interpreter`, so `SetInterpreter` accepts any implementation.
  `core` asks for the optional `MatcherLookup`, `UpdaterLookup` and
  `TableForgetter` interfaces instead of casting to `*Native`. A registration
  lives as long as its table: `DeleteTable` and `Reset` drop it
  (`Table.ForgetNativeRegistrations`), `ClearTable` and `ClearAllTables` keep it
  because the table stays.
  [ADR](adr/2026-12-02-drop-native-registrations-with-their-table.md).
- **Order:** in the single-item operations, which run in the engine
  (`frontend.Engine.PutItem` and the others), an emulated failure is checked
  before the name of the table, the empty maps, expression validation and the
  table lookup, and before an invalid enum of the request (#463). The engine
  maps the rest of the request only after the table is found.
- **Request enums (#463):** real DynamoDB validates them ahead of everything
  else, so an invalid `ReturnConsumedCapacity`, `ReturnValues` or
  `ReturnValuesOnConditionCheckFailure` is the answer whatever else is wrong
  with the table, the items, the keys, the expressions or the legacy
  parameters (records R2OrderConsumedCapacityFOO and R4RequestEnumOrder of
  `docs/verification`). minidyn checks them after the emulated failure, in one step:
  `core.ValidateRequestEnums` for the single-item operations (the engine
  calls it before the table lookup, and `core.Table.Put`, `Update` and
  `Delete` first thing, for a caller of `core`), `capacity.ParseMode` for the
  others.
  - A `PutItem` or `DeleteItem` answers every invalid enum in one `validation
    errors detected` message: `ReturnConsumedCapacity`, `ReturnValues`, then
    `ReturnValuesOnConditionCheckFailure`.
  - An `UpdateItem` reports its `ReturnValues`, then its
    `ReturnValuesOnConditionCheckFailure`, alone and ahead of
    `ReturnConsumedCapacity`. Its two capacity and failure-mode texts have no
    `1 validation error detected: ` prefix.
  - A `TableName` that is missing or 1 or 2 characters long joins the message
    (`core.TableNameAndEnumsError`): a short name first, then the enums; a
    missing name last, but for `GetItem`, which names it first, and
    `UpdateItem`, which names it after `ReturnConsumedCapacity` and reports a
    short one alone. A name sent as `""` is reported alone.
  - The lengths of lists, `Limit` and a `TotalSegments` out of range are
    reported alone, ahead of `ReturnConsumedCapacity`; a `Segment` that is not
    under `TotalSegments`, or has none, comes after it, and so does a
    `TotalSegments` without a `Segment` (not recorded).
  - In a `TransactWriteItems`, an item's numbers and attribute names come
    before its `ReturnValuesOnConditionCheckFailure`; its expressions, key and
    table, and the token lookup, after it; and an item over the size limit
    after that of every item.
  - `""` is rejected too. Only raw JSON can tell it from a parameter left out:
    the server marks it (`core.SentEmptyEnum`) for
    `ReturnConsumedCapacity` and `ReturnValuesOnConditionCheckFailure`. In the
    Go types of both front ends `""` is the SDK's "not sent" and stays
    accepted.
- **Table operations (#300):** `CreateTable`, `UpdateTable`, `DeleteTable`
  and `DescribeTable` fail only with `EmulateFailureForTable` on the whole
  table (an index-scoped one does not apply), never with the global
  `EmulateFailure`: callers arm a global failure before creating tables. They
  check it first, before their own validation, the preexisting-table check and
  the table lookup. `ListTables` names no table, so it fails under the global
  failure only. A failed call changes nothing. This is a minidyn-only feature: DynamoDB Local cannot be made to
  fail, so there is no parity case.
  [ADR](adr/2026-11-28-check-emulated-failures-first-in-table-operations.md).
- **Batches and transactions (#275):** these check, in order, the input shape,
  the emulated failure, an invalid `ReturnConsumedCapacity` (#463, which Local
  never checks), then each request or item.
  A `BatchGetItem`'s legacy parameters (#156) are part of its input shape, so
  they are checked before the emulated failure:
  Local reports the mixed-parameter error before everything and ignores an
  invalid `ReturnConsumedCapacity` there. Real DynamoDB reports the invalid
  value instead, so minidyn does too, ahead of the failure (#463).
  For `TransactWriteItems` the input shape is the item count (#291): null,
  empty, or over 100 (`core.ValidateTransactWriteCount`). That an item sets
  exactly one operation is checked with the numbers, item by item in request
  order (`core.ValidateWriteValues`), after the emulated failure, because
  Local reports an invalid number in an earlier item before the shape of a
  later one. Both come before the table lookup and before the
  `ClientRequestToken` lookup (#345), as do an item's unused names and values
  (#470), except an error of an item's own expressions (`core.IsInItemTurn`, #243):
  Local reports it in the walk too, but the engine reports it after the
  `ClientRequestToken` lookup, so a repeated token with other parameters is an
  `IdempotentParameterMismatchException` first. After that the items are
  handled one at a time, in request order, as Local does (#450): for each, the
  table name and the table (looked up and watched for rollback by
  `core.ApplyTransactWrite`, through `TransactWrite.Table`), the key, the
  missing `ConditionExpression` of a `ConditionCheck`
  (`core.RequireConditionCheckExpression`), the condition and the write, then a
  second operation on its target. The first error of the whole request ends it
  there, so a later item's missing table or invalid table name does not come
  before an earlier item's error; a cancellation reason does not stop it.
  [ADR](adr/2026-12-09-check-each-transaction-item-in-its-turn.md). A
  `ClientRequestToken` that is set and empty or over 36 UTF-16 code units (#319) is rejected right after
  the count, before the emulated failure
  (`core.ValidateClientRequestToken`; the empty one is a divergence from
  Local, which accepts it: the API reference gives a length of 1 to 36). For
  `TransactGetItems` the input shape is the count (`core.ValidateTransactGetCount`:
  Local words an empty list as a null one). Then the entries are walked in
  request order: an entry without a Get (a null one,
  `core.TransactNullEntryError`, or one that sets no `Get`,
  `core.TransactGetNoGetError`) answers before the emulated failure. The first
  other problem (a missing table, an empty table name included, an invalid
  key, a duplicate) answers after it, as in the batches, and after an invalid
  `ReturnConsumedCapacity` (#463); the walk
  stops at the first error of either kind. A key with a
  String, a Number or a Binary of another type than the key attribute's (#367)
  is one of those: Local cancels the transaction with that text as the message
  of the exception and no cancellation reasons
  (`core.TransactGetKeyCancellation`; the server leaves the field out of the
  response). So is a key with more or fewer attributes than the table's, or
  without a key attribute (#181); the rest of the key problems (a set, an empty
  value, a number that does not parse) are a ValidationException. The syntax of
  an item's ProjectionExpression is checked before its key, once: the reads use
  the projections the walk parsed (`core.Table.ReadChecked`). It is an item
  error because the table is looked up to know it, so it answers after the
  emulated failure and the mode. DynamoDB Local ignores an
  invalid `ReturnConsumedCapacity` on every operation (see `e2e/README.md`), so
  the order of the mode against the items of a batch or a transaction is
  pinned by parity cases that pair it with another error, which assert each
  engine (`TestE2E_BatchTransactWriteCapacityModeIsCheckedLast`), and by unit
  tests.
  A transaction checks the `ReturnValuesOnConditionCheckFailure` of an item in
  that item's turn of the walk, ahead of its expressions and the
  `ClientRequestToken` lookup (#463), so it comes after the failure, as in the
  single-item operations. A table-scoped failure
  fails the whole call when any table it touches is the scoped one.
  Unprocessed-items emulation is the only partial path.
- **Idempotency (#345):** a `TransactWriteItems` with a `ClientRequestToken`
  looks the token up after the emulated failure and the per-item validation that needs no
  table (`core.ValidateWriteValues`), and before the other item checks:
  the same parameters replay the call without applying it (consumed capacity is
  then two reads of each target, D12), other parameters fail with
  `IdempotentParameterMismatchException`, and only a call that applied its
  writes is remembered, for 10 minutes. The tests' clock is
  `SetClientRequestTokenClock`, one per front end. The fingerprint is taken over
  the items with their tables by name, so a name and an ARN of one table are the
  same parameter; `ReturnConsumedCapacity` is compared beside it (#470). The
  replay's consumed capacity goes by the plain table name (#348).
  [ADR](adr/2026-12-04-emulate-transact-write-idempotency-with-a-token-ledger-in-core.md),
  [ADR](adr/2026-12-29-follow-real-dynamodb-for-table-arns-and-token-parameters.md).
- **Indexes:** GSIs are written synchronously and are strongly consistent. The
  only emulated delay is `Table.IndexActivationDelay`:
  - `Description` reports a new index as `CREATING` until the delay has
    passed;
  - its data can be queried immediately.
- **Check:** is a new knob's state stored once, in the engine, and offered by
  both front ends, at the same point in the request? Is a table operation's
  order of checks (failure, name, lookup) the engine's, not a copy in a front
  end?
- **ADRs:** [`2026-06-18-keep-test-knobs-in-the-front-end-clients.md`](adr/2026-06-18-keep-test-knobs-in-the-front-end-clients.md),
  [`2026-12-09-validate-the-last-front-end-checks-in-core-in-locals-order.md`](adr/2026-12-09-validate-the-last-front-end-checks-in-core-in-locals-order.md),
  [`2026-12-10-share-front-end-logic-in-internal-packages.md`](adr/2026-12-10-share-front-end-logic-in-internal-packages.md)

### D14. Generated files

- `server/requests.go` is generated by `go run ./tools/generate_requests`. Do
  not edit it by hand. Regenerate it when DynamoDB input shapes change.
- CI runs the generator and fails when `git diff --exit-code server/requests.go`
  shows a change (#254), so a stale file cannot merge.
- **ADR:** [`2025-12-22-generate-the-server-request-types-from-the-sdk.md`](adr/2025-12-22-generate-the-server-request-types-from-the-sdk.md)

## 3. Checklist for a fix or feature

1. Find the behavior in the AWS docs, then in DynamoDB Local (D1). If they
   differ, plan the divergence entry.
2. Decide the layer (section 1, D2, D12, D13).
3. Decide which checks belong to the request rather than to an item, and the
   order they run in (D3).
4. Write failing tests:
   - unit tests in the package that owns the behavior;
   - both front ends if their code changes;
   - an e2e parity case for new behavior.

   For a fixed issue, remove its `knownIssue` markers, fuzzer restrictions and
   `parity-surface` allowlist entries (D11).
5. Implement:
   - error text and detail (D4);
   - interfaces, not type switches (D5);
   - no repeated parsing (D6);
   - hold the lock and call `core` directly (D7);
   - complete-or-nothing writes (D8);
   - keys through the key schema (D9);
   - reuse existing helpers (D10).
6. Verify with qa-engineer, and run the fuzzer when D11 says so. File an issue
   for any new divergence you find but do not fix.
7. If you changed a decision, update this document.

## 4. Changing this document

Add or edit a decision in the same pull request as the code that motivates it,
together with an ADR in [`docs/adr/`](adr/README.md) that records the context
and the rejected alternatives. Link the ADR from the entry. Keep each entry in
this shape:

- **Decision**, **Why** and **Check**;
- **ADR**, linking the record of the decision;
- "On `main`" when the current state needs saying;
- "**Lands with #PR**" or "**Gap (#issue)**" for what is still open.

When a pull request merges or an issue closes, remove its marker and reword
the entry so that it describes `main`.
