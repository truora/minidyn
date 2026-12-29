# Parity tests

Tests in this package run the same AWS SDK v2 calls against minidyn (in-process
HTTP server) and DynamoDB Local (one Docker container per test run) and compare
the results. They need Docker.

```bash
go run ./tools/run-e2e                            # every parity test
go run ./tools/run-e2e TestE2E_Item/PutWithGSI    # one test
go run ./tools/run-e2e -shards auto -count=1      # every parity test, in parallel shards
```

`run-e2e` fails when Docker isn't running, rather than skipping every comparison
and reporting `OK`. Set `MINIDYN_E2E_REQUIRE_DOCKER=0` to skip instead, for example
to check that the suite builds on a machine without Docker. A plain `go test ./...`
still skips the parity tests without Docker. `run-e2e` also gives `go test` a 45m
timeout, since the full suite takes longer than the default 10m. Pass `-timeout` to
override it.

## Running faster: shards and timings

A full run is one `go test` process that runs its tests one after the other. To use
more of the machine, split the top-level tests into shards that run at the same time:

```bash
go run ./tools/run-e2e -shards 4 -count=1          # 4 go test processes at once
go run ./tools/run-e2e -shards auto -count=1       # min(4, NumCPU/2)
go run ./tools/run-e2e -shard 2/4 -count=1         # only shard 2 of 4 (what CI runs)
go run ./tools/run-e2e TestE2E_Item -shards 2      # a pattern works too, also TestX/sub
```

- **One Local per shard.** Each process starts its own DynamoDB Local container. Shards
  cannot share one: the tests delete every table at the start and use fixed table
  names. Shards need that many containers' worth of memory (about 200 MiB each) and
  the Docker CPUs. Stop at 4 unless the machine is idle.
- **Same output.** The shards' results are merged into one summary and one failure
  list, as in an unsharded run. `-count=1` is added when you don't pass `-count`, so
  `go test` does not replay cached results. The default is still one unsharded process.
- **The split.** `run-e2e` lists the tests that match the pattern (`go test -list`),
  then deals them out longest first, using the seconds in `e2e/timings.json`. A test
  that is not in the file goes round-robin in alphabetical order, so a new test is
  still run, but possibly in an unbalanced shard. The split depends only on the list
  and the file. A `TestX/sub` pattern lists by its part before the first `/` and runs
  `sub` in each shard; a `/` inside brackets, as in `(A/x|B/y)`, is not supported.
- **Trace files.** With `MINIDYN_E2E_TRACE_OUT=f`, shard i writes `f.shardi`.
- **Timings.** `-timings N` prints the N slowest top-level tests and the N slowest leaf
  subtests after the summary. `-write-timings` (after a passing run) records the time of
  every top-level test that ran into `e2e/timings.json`, or the file named by
  `-timings-file`. Regenerate it from one unsharded run when the suite changes much:

  ```bash
  go run ./tools/run-e2e -count=1 -timings 20 -write-timings
  ```

  Times from a shard under load are larger than from an idle run, but they only need to
  be in proportion.
- **DynamoDB Local image.** `dynamoDBLocalImage` in `setup.go` is pinned by digest, not
  `:latest`, so a new Local release cannot change the reference under a run. To move to
  a newer one, pull it, run the suite, and replace the digest.

## Known divergences

A divergence that isn't fixed yet is tracked as a
[GitHub issue labeled `bug`](https://github.com/truora/minidyn/issues?q=is%3Aissue+label%3Abug+Parity),
and the tests that hit it set `knownIssue: "#<number>"` and run through
`RunE2EKnown` (`known_issue_test.go`) instead of `RunE2E`:

- **still failing**: the test is reported as skipped with a link to the issue,
  so CI stays green while the bug stays visible;
- **now passing**: the test **fails** and tells you to remove `knownIssue` and
  close the issue, so a fixed bug can't keep a stale skip.

To work on one, run its tests as normal tests:

```bash
MINIDYN_E2E_RUN_KNOWN=1 go run ./tools/run-e2e <TestName> -count=1
```

Fix minidyn (test first), then remove the `knownIssue` field from every test
that references the issue, and any fuzzer restriction or `parity-surface`
allowlist entry that names it.

### Syntax error texts

A syntax error is compared in full, label, token and context
(`TestE2E_SyntaxErrorText`, #188): `Invalid UpdateExpression: Syntax error; token:
"=", near: "= ="`. A tab, a newline and a carriage return are white space and a
double quote is a token no rule takes, in Local as in minidyn, so texts with
them are compared too, as errors and as expressions that evaluate. The
`...Accepted` cases hold the texts DynamoDB takes (a parenthesized sum, an
attribute named `size`), and `TestSyntaxCheckAcceptsTheValidLists` checks that
minidyn's syntax check takes them. A function name, a function used where it is
not allowed and a reserved word at any step of a path (`a.name`) are compared
too (`TestE2E_StaticExpressionChecks`, #338), on an empty table and on one that
holds an item: Local finds them before it reads anything, in one walk of the
expression from left to right, after the syntax and before the placeholders and
the operand counts, and so does minidyn. The unused names and values of a write
are not mixed in here: PutItem, UpdateItem, DeleteItem and GetItem report them
after the expression's own problem, as Local does (`TestE2E_ValidationOrderCore`
and `TestE2E_ValidationOrderUpdateSteps`, #243), and so do the items of a transaction, in
the item's turn. Nor is
an operand count against an undefined placeholder (Local reads them in text
order in a condition and from the last action in an update, minidyn counts
after the placeholders).

### Empty expressions (#336)

An expression sent as `""` is rejected with `Invalid <X>: The expression can not
be empty;`, and an `ExpressionAttributeNames` or `ExpressionAttributeValues`
sent as `{}` with `... must not be empty` when the request has an expression
(`TestE2E_EmptyStringExpressions`, `TestE2E_EmptyExpressionAttributeMaps`,
`TestE2E_EmptyExpressionOrder`; whitespace is a syntax error:
`TestE2E_BlankExpressions`). The empty maps are checked first, with
`core.ValidateEmptyAttributeMaps`: right after the table name for a Get, Put
and Delete; for an Update, in `core` after the table and the key; for a BatchGet in `core.ReadBatchGet`, entry by entry after every table and key and ahead of the projection of that entry, as Local does (`TestE2E_BatchGetUnusedNames` pins the order of the checks of a BatchGet: names with no projection of every entry first of all, ahead of the legacy parameters and the keys of the request, then each table and its keys, then per entry the names sent as `{}`, the keys of the names, the projection and the unused names, #446); after the table lookup, the Limit
and the index for a Query and Scan (`Table.ValidateSearchPresent`); per item for
a transaction. Local reads `""` at the syntax step of the expression, so it
reports first the key or item error of a Put, an Update and a BatchGet, the
table lookup of a GetItem and a PutItem, the placeholder keys, the numbers,
ConsistentRead on a GSI, ReturnValues and the size limits, and the syntax error
of an expression parsed before it (an UpdateExpression before a condition, a
filter before a key condition or projection, the items of a transaction in
order). minidyn reads it there too, from the request's `EmptyExpressions` and
the pointers of core's inputs (`TestE2E_EmptyExpressionAfterKeyOrSyntax`). A difference remains, from the
legacy parameters (#156): Local accepts a legacy parameter, so a request with
one and an expression sent as `""` gets the empty expression error. An
UpdateItem, a Put and a Delete now do the same (the expression wins over the
legacy rejection, #243, #447, `TestE2E_UpdateLegacyParameterWithEmptyExpression`,
`TestE2E_PutDeleteLegacyParameterWithEmptyExpression`); a Scan still rejects the
legacy parameter first (`TestE2E_LegacyParametersWithEmptyExpression`). A ConditionCheck with no
ConditionExpression, which the SDK cannot send, is Local's required-member error
in a transaction, after the item's table and key
(`TestE2E_RawTransactConditionCheckWithoutExpression`, #449). Local handles the
items of a transaction one at a time (table, key, required member, condition,
write, duplicate target), so the first error ends it and a later item's missing
table or invalid name never comes first; minidyn does the same (#450). An item
with no `TableName` is not pinned (#457): Local reports it in the walk, ahead
of everything, and minidyn answers the invalid table name. The cases
that need raw JSON (a null `TableName`, a null `NonKeyAttributes` entry, a
missing or empty `KeyType` or `AttributeName`), which the SDK cannot send, are
in `TestE2E_RawJSONNullsAndMissing` (#417): the server front end tells them
apart. A null `TableName` is `Value null at 'tableName' failed to satisfy
constraint: Member must not be null` in every operation but CreateTable, which
reads it as an invalid name.

### Intentional divergences

Every entry but #215 was checked against real DynamoDB on 2026-12-10 (#224,
and #341 for the last one), and ends with what real DynamoDB answered and the
records of the requests. Records named `R2...` and `R3...` repeat each request,
3 to 80 times, so a random answer shows. The results are summarized in
[`docs/verification/real-dynamodb-2026-12-10.md`](../docs/verification/real-dynamodb-2026-12-10.md).
Where real DynamoDB contradicts minidyn, the entry still describes what
minidyn does today; the fixes are tracked in #463 to #473.

DynamoDB Local is the parity reference, but where it disagrees with the
documented behavior of DynamoDB, minidyn follows DynamoDB. Each divergence has
a test that checks it on every run. The test asserts each engine's behavior
separately:

- **#508, a request without a `TableName`** (`nilTableName` in
  `server/differential_test.go`). The AWS SDK v2 client never sends a request
  with a nil required member: its validator answers a `*smithy.OperationError`
  (service `DynamoDB`, the operation's name) that wraps a
  `smithy.InvalidParamsError`, `missing required field, <Op>Input.TableName`.
  The aws-v2 client fakes that client, so it answers the same error, without
  reaching the engine, for CreateTable, UpdateTable, DescribeTable,
  DeleteTable, PutItem, GetItem, UpdateItem, DeleteItem, Query and Scan
  (`TestNilTableNameIsAClientSideValidationError` compares it with a real SDK
  client). The server front end receives the request over HTTP and answers
  DynamoDB's `ValidationException`, `Value null at 'tableName' failed to
  satisfy constraint: Member must not be null` (real DynamoDB adds a `1
  validation error detected: ` prefix), except CreateTable, where it answers
  Local's invalid table name text (real DynamoDB: `The parameter 'TableName'
  is required but was not present in the request`). Other required members (an Item or a
  Key) and the TableName inside a transaction or batch item are not yet
  validated like the SDK does.

- **#417, a key type sent as `""`** (`TestE2E_RawJSONEmptyKeyTypeIsRange`). Local
  reads any key type but `HASH` as a range key, so it creates a table or a
  global index from such a key schema element, and describes the element of the
  index with the key type `UNKNOWN_TO_SDK_VERSION`, a value DynamoDB does not
  have (it documents `HASH` and `RANGE`). minidyn follows Local in creating it
  and describes it as `RANGE`.

  **Real DynamoDB (2026-12-10, #224):** rejects any key type but `HASH` and
  `RANGE`, lower-case `range` included, 3 of 3 times: `1 validation error
  detected: Value 'FOO' at 'keySchema.2.member.keyType' failed to satisfy
  constraint: Member must satisfy enum value set: [HASH, RANGE]`, unlike both
  engines. Records:
  [R2TableKeyTypeValues](../docs/verification/real-dynamodb-2026-12-10/R2TableKeyTypeValues.json.gz),
  [TableKeyTypeValues](../docs/verification/real-dynamodb-2026-12-10/TableKeyTypeValues.json.gz).

- **#181, an update of a key attribute in a TransactWriteItems**
  (`TestE2E_TransactCancellationReasons_UpdateOfKeyDivergence`). Local answers
  a TransactionCanceledException with a single `ValidationError` reason,
  whatever the position of the item and whatever the other items do, so the
  reasons do not line up with the items. minidyn answers one reason per item,
  as it does for every other reason: this one at the item's place, the others
  as they judge. A single-item transaction is the same on both.

  **Real DynamoDB (2026-12-10, #224):** reports only the first
  `ValidationError`, at its item's place. Every other item gets `None`, a second
  key update and a ConditionCheck that would fail included (5 of 5 each);
  minidyn reports every `ValidationError` and `ConditionalCheckFailed` for the
  others. Records:
  [R2OrderTxnReasons](../docs/verification/real-dynamodb-2026-12-10/R2OrderTxnReasons.json.gz),
  [TxnUpdateOfKey](../docs/verification/real-dynamodb-2026-12-10/TxnUpdateOfKey.json.gz).

- **#156, the legacy parameters** (`TestE2E_LegacyParametersAreRejectedOnlyInMinidyn`,
  `TestE2E_LegacyParametersWithExpressions`, `TestE2E_LegacyParametersPosition`).
  DynamoDB and DynamoDB Local accept `Expected`, `ConditionalOperator`,
  `AttributeUpdates`, `KeyConditions`, `QueryFilter`, `ScanFilter` and
  `AttributesToGet`. minidyn does not translate them to expressions and rejects a
  request that carries one, with a `ValidationException` that names the first of
  them, in that order, and the expression parameter that replaces it: "minidyn
  does not support the legacy parameter Expected; use ConditionExpression"
  (`FilterExpression` for the `ConditionalOperator` of a `Query` and `Scan`, `ConditionExpression`
  for that of a write; `UpdateExpression` for `AttributeUpdates`, `KeyConditionExpression` for
  `KeyConditions`, `FilterExpression` for `QueryFilter` and `ScanFilter`,
  `ProjectionExpression` for `AttributesToGet`). An empty map or list is no
  parameter, as in Local. The request fails where Local reports the mixed-parameter
  error ("Can not use both expression and non-expression parameters in the same
  request"), which is the first place it looks at them: after the table lookup and
  `ReturnValues` of a `PutItem`, `UpdateItem` and `DeleteItem`, ahead of their
  placeholders; after the table name of a `GetItem`, ahead of the table lookup; before
  everything else in a `BatchGetItem` (an invalid `ReturnConsumedCapacity`, which
  Local ignores there, is what minidyn answers instead, as it answers any invalid
  enum first, #463); after the index of a `Query` (Local checks `Limit` first), and after
  the index and `ConsistentRead` on a GSI of a `Scan`. A request with a legacy
  parameter and an expression, which Local rejects as mixed, gets the legacy error
  from minidyn, except in an UpdateItem, a PutItem and a DeleteItem, which answer Local's
  mixed-parameter error (#449, #447, `TestE2E_PutDeleteLegacyParameterWithConditionExpression`;
  a Get, BatchGet, Query and Scan keep the legacy rejection). Not covered: a
  `ConditionalOperator` that is an empty string, which the front ends cannot tell from
  none (Local rejects it); the legacy-only requests that Local answers with its own
  errors after the mixed step, such as `ConditionalOperator` with a single `Expected`
  or filter, or a `Query` with `QueryFilter` and no key condition: minidyn answers the
  legacy error. The `TransactGetItems`, `TransactWriteItems` and `BatchWriteItem`
  entries take none of these parameters (Local ignores an unknown field there; so does
  minidyn: `TestE2E_RawTransactWriteLegacyMembers`).
  [`docs/adr/2026-12-05-reject-legacy-request-parameters.md`](../docs/adr/2026-12-05-reject-legacy-request-parameters.md).
  `TestE2E_LegacyParametersAreRejectedOnlyInMinidyn` replaces the three `Legacy*` cases that
  `TestE2E_IgnoredParams` had while minidyn ignored these parameters.

  **Real DynamoDB (2026-12-10, #224):** accepts them, as Local, and evaluates
  each exactly as its expression twin. minidyn's rejection stays a choice of its
  own. Records:
  [R2WriteLegacy](../docs/verification/real-dynamodb-2026-12-10/R2WriteLegacy.json.gz),
  [ItemLegacyParams](../docs/verification/real-dynamodb-2026-12-10/ItemLegacyParams.json.gz).
- **#348, a table ARN in `TransactWriteItems` and `TransactGetItems`**
  (`TestE2E_TableARNInTransactions`). DynamoDB Local takes the ARN of a table
  as its name in every operation but these two, where it answers
  `ResourceNotFoundException` ("Cannot do operations on a non-existent table"),
  even for the ARN of a table that exists
  ([awslabs/amazon-dynamodb-local-samples#34](https://github.com/awslabs/amazon-dynamodb-local-samples/issues/34)).
  minidyn follows the API reference, which says of the `TableName` of every
  `Put`, `Update`, `Delete`, `ConditionCheck` and `Get`: "You can also provide
  the Amazon Resource Name (ARN) of the table in this parameter". A transaction
  that writes one item through the name and through the ARN is the same item
  twice, and fails as such. Malformed ARNs get Local's answers everywhere else,
  and a `TransactGetItems` does not check the format of a name, an ARN included,
  but for the ARNs of the next entry (`TestE2E_TableARNMalformed`).

  **Real DynamoDB (2026-12-10, #224):** accepts the ARN, as minidyn.
  Records:
  [TxnTableARN](../docs/verification/real-dynamodb-2026-12-10/TxnTableARN.json.gz).
- **#470, the ARNs real DynamoDB refuses** (`TestE2E_TableARNMalformed`, the
  cases `OtherPartition`, `IndexOfATable` and `StreamOfATable`, and
  `TestE2E_TableARNs`, the cases with an empty region or account). Real DynamoDB
  answers `1 validation error detected: Value '<arn>' at '<path>' failed to
  satisfy constraint: ` and then `Invalid AWS partition` (`aws-cn`,
  `aws-us-gov`), `Invalid subscriber ID` (an empty account) or the `Valid ARN
  format is ...` text (an empty region, or the ARN of an index or a stream).
  minidyn answers the same in every operation that takes a table; the path is
  `tableName`, or `transactItems.N.member.<put|update|delete|conditionCheck|get>.tableName`
  in a transaction. Only `GetItem`, `TransactGetItems` and, for some,
  `TransactWriteItems` puts are recorded: the other operations and paths are
  extrapolated, the batches among them. Where real DynamoDB places this error among the others is not
  recorded: minidyn reports it where it checks the table name, which in a
  transaction is after the token lookup and the expressions. Local answers its own texts, takes an
  empty region or account, and reads an index ARN as a bad table name. minidyn
  has no region or account, so it accepts any region and any non-empty account,
  where real DynamoDB answers `Invalid AWS region` to another region and
  `AccessDeniedException` to another account
  ([ADR](../docs/adr/2026-12-29-follow-real-dynamodb-for-table-arns-and-token-parameters.md)).
  Records:
  [R2TableARNRegionAccount](../docs/verification/real-dynamodb-2026-12-10/R2TableARNRegionAccount.json.gz),
  [TxnTableARN](../docs/verification/real-dynamodb-2026-12-10/TxnTableARN.json.gz).
- **#348 with #345, a table ARN under a `ClientRequestToken`** (#470). Real
  DynamoDB takes the name and the ARN of one table as the same parameter: a
  repeat by the other reference replays, in either order. minidyn follows it,
  and reports the replay's capacity under the plain table name, as everywhere
  (#348), where real DynamoDB reports it under the reference as written. Local
  binds the token to the reference as written, and takes no ARN in a
  transaction. `TestE2E_TransactWriteClientRequestTokenNameThenTableARN` asserts
  each engine: the name then the ARN replays on minidyn and is
  `IdempotentParameterMismatchException` on Local.
  `TestE2E_TransactWriteClientRequestTokenTableARNDivergence` asserts each engine
  for the ARN first: Local answers the missing table to the call by ARN and keeps
  no token, so the name after it applies (`OK`) and the ARN twice is a missing
  table twice; minidyn replays both. Records:
  [TxnTokenTableARN](../docs/verification/real-dynamodb-2026-12-10/TxnTokenTableARN.json.gz).
- **#348, one table named by its name and by its ARN in a batch**
  (`TestE2E_TableARNAndNameOfOneTableInABatch`). Both engines take the ARN as a
  key of `RequestItems`. When a batch names one table twice, DynamoDB Local
  keeps the two requests apart: it compares the keys of each alone, and answers
  one of the two lists under the plain name in `Responses` (the SDK writes the
  map in random order, and the entry that comes last wins), so the items of the
  other are lost. minidyn reads it as one table: the keys of both are read or
  written, and a key named by both is a duplicate ("Provided list of item keys
  contains duplicates"). Each entry is validated on its own, as in Local (an
  empty list, a bad projection, unused placeholders; the empty list is named by
  the reference the request wrote, ARN included), and read with its own
  projection, placeholders and consistency. The answer is one list under the
  plain name and one consumed capacity entry for the table, summed, where Local
  answers one entry for each reference
  (`TestE2E_TableARNAndNameOfOneTableInABatchKeepsTheOptionsOfEachEntry`). Keys
  of the table left unprocessed by the emulation come back together under the
  name, with the options of the first entry in byte order.

  **Real DynamoDB (2026-12-10, #224):** a BatchWriteItem reads one table, as
  minidyn (a key named both ways is a duplicate). A BatchGetItem keeps one entry
  at random per request (41 of 60 kept the ARN entry, whatever the wire order)
  and drops the other entry's keys without an error; the projection, the
  reference in `Responses` and the capacity's `TableName` follow the kept entry.
  No answer is fixed, so minidyn's merge stays. Records:
  [R2OrderBatchGetARN](../docs/verification/real-dynamodb-2026-12-10/R2OrderBatchGetARN.json.gz),
  [CapTableARNAndNameInBatch](../docs/verification/real-dynamodb-2026-12-10/CapTableARNAndNameInBatch.json.gz).
- **#466, the end of the sort key range.** One divergence remains, the
  `LastEvaluatedKey` on an index. The `ExclusiveStartKey` at the bound (#153,
  `TestE2E_StartKeyRangeEnd`) is no divergence: on a table a start key equal to
  the inclusive end of the sort key range in the direction of the walk is
  rejected with `The provided starting key does not match the range key
  predicate`, as on Local and real DynamoDB, and an index accepts it. (With `=`
  minidyn follows Local, which accepts the key.)
  - `LastEvaluatedKey` on an index over the table's sort key (#466): on every
    other `Query` minidyn follows Local: on a table it omits the key when the last
    item read (filtered or not) equals the inclusive end of the sort key range in
    the direction of the walk (`<=` or the upper bound of `BETWEEN` forward, `>=`
    or the lower bound backward), and returns it otherwise, at the end of a
    partition and of an index range included. On an index over the table's sort
    key Local also omits it at the bound and loses the items tied with the last
    one; minidyn keeps the key, so a caller paging until it is empty misses
    nothing. Probed on Local 2026-12. Real DynamoDB does the same as minidyn: it
    returns the key while a tied item is left and never loses one, and at the
    true end of the range answers a key or none at random (#276,
    [CapIndexPagingTies](../docs/verification/real-dynamodb-2026-12-10/CapIndexPagingTies.json.gz)).

  **Real DynamoDB (2026-12-10, #224):** returns a `LastEvaluatedKey` whenever
  items are left in the range, and never when a table page ends on an inclusive
  bound or its next item is outside the range. At the end of the partition, and
  at the end of any index range, it sometimes returns a key whose next page is
  empty: about one eventually consistent read in three, and with
  `ConsistentRead` always or never, depending on the table. Returning a key only
  when another item in the range follows is always one of its answers. A table
  rejects a start key on the inclusive end of the range (`The provided starting
  key does not match the range key predicate`); an index accepts it. Records:
  [R2PageTableSAlone](../docs/verification/real-dynamodb-2026-12-10/R2PageTableSAlone.json.gz),
  [R2PageTableN](../docs/verification/real-dynamodb-2026-12-10/R2PageTableN.json.gz),
  [R2PageIndexGSI](../docs/verification/real-dynamodb-2026-12-10/R2PageIndexGSI.json.gz),
  [R2PageHandout](../docs/verification/real-dynamodb-2026-12-10/R2PageHandout.json.gz),
  [CapIndexPagingTies](../docs/verification/real-dynamodb-2026-12-10/CapIndexPagingTies.json.gz).
- **The 1 MiB page of a `Query` or `Scan`** (#466). Both engines stop a page
  after the item that brings what it read to 1048576 bytes
  (`TestE2E_PageSizeCut`). They weigh two reads differently, and each test
  asserts each engine's pages:
  - a `KEYS_ONLY` or `INCLUDE` index (`TestE2E_PageSizeWeighsIndexEntries`):
    minidyn weighs its entries, Local the whole table items;
  - a `Query` with a filter (`TestE2E_PageSizeQueryFilter`): minidyn counts the
    items the filter drops, as the
    [API reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html)
    says; Local counts only those that pass, though its `Scan` counts them all.

  **Real DynamoDB (2026-12-10 and 2026-12-28):** does the same as minidyn in
  both, but stops a page slightly before 1048576 bytes. Records:
  [PageSizeCut](../docs/verification/real-dynamodb-2026-12-10/PageSizeCut.json.gz),
  [R4PageSizeIndex](../docs/verification/real-dynamodb-2026-12-10/R4PageSizeIndex.json.gz),
  [R4PageSizeBigItems](../docs/verification/real-dynamodb-2026-12-10/R4PageSizeBigItems.json.gz),
  [R4PageSizeSmallItems](../docs/verification/real-dynamodb-2026-12-10/R4PageSizeSmallItems.json.gz).
- **Integer parameters that are not a 32-bit number**
  (`TestE2E_IntegerValuesDivergence`, #466). Only raw JSON can send one, as
  `Limit`, `Segment` or `TotalSegments`. minidyn answers a string, a boolean, a
  list or a map with a `SerializationException`, and holds a number out of range
  to 32 bits. DynamoDB Local reads `"2"` as 2 and `""` as none, and answers the
  rest, and a number out of range, with a 500 `InternalFailure`. Both drop the
  fraction of a number (`TestE2E_IntegerValues`).

  **Real DynamoDB (2026-12-28):** does the same as minidyn. Record:
  [R4IntegerValues](../docs/verification/real-dynamodb-2026-12-10/R4IntegerValues.json.gz).
- **`UPDATED_OLD` and `UPDATED_NEW` of a write to a nested path**
  (`TestE2E_UpdatedValuesNestedDivergence`, #465). minidyn returns only the
  written paths: `SET m.a.b = :v` returns `{m: {a: {b}}}`, and a list holds only
  the written elements, in list order. DynamoDB Local returns the whole
  top-level attribute. The fuzzer asks for neither on a nested write.

  **Real DynamoDB (2026-12-10, #224):** does the same as minidyn. Records:
  [R2WriteUpdatedValues](../docs/verification/real-dynamodb-2026-12-10/R2WriteUpdatedValues.json.gz),
  [ItemUpdatedValuesNested](../docs/verification/real-dynamodb-2026-12-10/ItemUpdatedValuesNested.json.gz).
- **Trailing zeros in numbers** (`TestE2E_NumberPrecision/TrailingZerosAreTrimmed`).
  DynamoDB Local keeps the `BigDecimal` scale in arithmetic and the text as
  sent in the values `UpdateItem` writes and inside lists and maps:
  `SET n = :a + :b` with 1.1 and 1.20 stores 2.30, `ADD n :a` of 0.1 to 1.10
  stores 1.20, `SET n = :a` with 1.50 stores 1.50, and `l = [1.0]` read back or
  copied with `SET c = l[0]` stays 1.0. minidyn trims them (2.3, 1.2, 1.5, 1
  and `[1]`), as the developer guide's
  [Number type](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.NamingRulesDataTypes.html#HowItWorks.DataTypes)
  says: "Leading and trailing zeroes are trimmed". Only the form differs, the
  value is the same. The test asserts each engine's values explicitly.

  **Real DynamoDB (2026-12-10, #224):** trims them, as minidyn. Records:
  [ItemNumberText](../docs/verification/real-dynamodb-2026-12-10/ItemNumberText.json.gz).
- **`ReturnConsumedCapacity` outside `INDEXES`, `TOTAL` and `NONE`**
  (`TestE2E_ConsumedCapacityInvalidMode`). DynamoDB Local accepts any value
  and answers as if it were `NONE`, on every operation (reads, writes,
  batches and transactions). minidyn rejects it with a
  `ValidationException` ("Member must satisfy enum value set: [INDEXES, TOTAL,
  NONE]"), ahead of the rest of the request (#463): failing conditions, updates
  that fail when evaluated, missing tables, keys, duplicates, unused names and
  expression errors (`TestE2E_ConsumedCapacityInvalidModeAfterOtherFailures`,
  `TestE2E_BatchTransactWriteCapacityModeIsCheckedLast`, named for the order
  before #463), and a `ClientRequestToken` used with other items. The same holds
  for an invalid `ReturnValues` or `ReturnValuesOnConditionCheckFailure` of a
  PutItem, UpdateItem or DeleteItem, which Local checks later: the cases that
  pair one with another problem assert each engine (`parity_enum_order_test.go`).
  It is the answer, as the
  [Query reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html)
  requires for `ReturnConsumedCapacity` ("Valid Values: `INDEXES | TOTAL |
  NONE`"; the value is case sensitive, so `total` is
  invalid). `""` is rejected over HTTP; in the Go types it means not sent.

  **Real DynamoDB (2026-12-10, #224):** rejects the value with minidyn's text
  (an UpdateItem's has no `1 validation error detected: ` prefix), `""`
  included, early (57 pairs, 10 of 10 each). It is reported alone before
  conditions, missing tables, keys, duplicates, unused or invalid expressions
  and `Select`; in one `validation errors detected` message with a bad
  `ReturnValues` or `ReturnValuesOnConditionCheckFailure` of a PutItem or
  DeleteItem, or a bad `TableName`; and not at all when a list length, `Limit`
  or an UpdateItem enum fails. minidyn does the same since #463. Differences
  left, all recorded: a `TransactWriteItems` or `BatchGetItem` with a short
  table name, and a `TransactGetItems` item without `Get`, answer it in one
  message with the invalid `ReturnConsumedCapacity` (minidyn answers the table
  name of the transaction, the mode of the batch and the missing `Get` alone);
  a `ReturnValues` that is bad on its own has another text; and a `TableName`
  sent as `""` has another text. Records:
  [R2OrderConsumedCapacityFOO](../docs/verification/real-dynamodb-2026-12-10/R2OrderConsumedCapacityFOO.json.gz),
  [CapInvalidMode](../docs/verification/real-dynamodb-2026-12-10/CapInvalidMode.json.gz),
  [CapInvalidModeOrder](../docs/verification/real-dynamodb-2026-12-10/CapInvalidModeOrder.json.gz),
  [R4RequestEnumOrder](../docs/verification/real-dynamodb-2026-12-10/R4RequestEnumOrder.json.gz).
- **`ReturnValuesOnConditionCheckFailure` outside `ALL_OLD` and `NONE` inside
  `TransactWriteItems`**
  (`TestE2E_TransactReturnValuesOnConditionCheckFailureInvalidValue`).
  DynamoDB Local does not validate the value on the transactional `Put`,
  `Update`, `Delete` and `ConditionCheck`: a failed condition cancels the
  transaction with `ConditionalCheckFailed`. minidyn rejects the whole
  request, before any write, with a `ValidationException` ("1 validation error
  detected: Value 'BOGUS' at
  'transactItems.1.member.put.returnValuesOnConditionCheckFailure' failed to
  satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]"),
  as the [TransactWriteItems reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)
  and its nested shapes
  ([Put](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Put.html),
  [Update](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Update.html),
  [Delete](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Delete.html),
  [ConditionCheck](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_ConditionCheck.html))
  list "Valid Values: `ALL_OLD | NONE`". The standalone `PutItem`,
  `UpdateItem` and `DeleteItem` already reject it on both engines. The test
  asserts the error on minidyn and the cancellation on Local. The exact
  message text of the nested path is taken from the documented shape.

  **Real DynamoDB (2026-12-10, #224):** rejects the value with minidyn's text,
  `""` included. It checks the items one by one: an item's value before its own
  expressions, an earlier item's expressions before a later item's value (10 of
  10 each). With the value invalid in two items, only the first is named.
  An item's numbers and attribute names come before its value, its key and
  table and the token lookup after it, and an item over the size limit after the
  value of every item. minidyn does the same since #463
  (`TestE2E_TransactItemExpressionsInTheItemsTurn`).
  Records:
  [R2OrderRVOCCF](../docs/verification/real-dynamodb-2026-12-10/R2OrderRVOCCF.json.gz),
  [TxnReturnValuesInvalid](../docs/verification/real-dynamodb-2026-12-10/TxnReturnValuesInvalid.json.gz),
  [TxnReturnValuesOrder](../docs/verification/real-dynamodb-2026-12-10/TxnReturnValuesOrder.json.gz),
  [R4RequestEnumOrder](../docs/verification/real-dynamodb-2026-12-10/R4RequestEnumOrder.json.gz).
- **An `X-Amz-Target` that is not `DynamoDB_20120810.<Operation>`**
  (`TestE2E_TargetPrefix`, #408). minidyn answers every such target (a wrong
  service prefix like `Foo_2012.ListTables`, `a.b.ListTables`, `.ListTables`
  or the wrongly cased `dynamodb_20120810.ListTables`, an old version, an
  unknown operation, and a missing, empty or dot-less target) with 400
  `UnknownOperationException` with no message (#472), and any
  other `DynamoDB_` prefix (for example an old version,
  `DynamoDB_20111205.ListTables`) adds ` | reason: minidyn serves only
  DynamoDB_20120810`. Reasons: the
  [Common Errors page](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/CommonErrors.html)
  names `UnknownOperationException` for an action that is not recognized or
  not supported by the API version; `InvalidAction` is the AWS Query
  protocol's error, not the JSON protocol DynamoDB uses; and ScyllaDB
  Alternator's `test_manual_requests.py::test_unknown_operation`, run against
  AWS, expects a 400 `UnknownOperationException` for a bogus target. DynamoDB
  Local differs, and the test asserts its own answer: 400 `InvalidAction` for
  a wrong prefix or version ("The action or operation requested is invalid.
  Verify that the action is typed correctly.", and "DynamoDB Local does not
  support v1 API." for `DynamoDB_20111205`), and 500 `InternalFailure` for a
  target with no dot, an empty one or one with nothing after the dot. Real
  DynamoDB probably serves the 2011 API for the old version, which minidyn
  does not emulate. Every answer of both carries an `x-amzn-RequestId`. Local
  writes `__type` with the `com.amazonaws.dynamodb.v20120810#` namespace and
  `Message` with a capital; minidyn, like all its errors, writes the bare code
  and `message`, which the test normalizes.

  **Real DynamoDB (2026-12-10, #224):** answers 400 `UnknownOperationException`
  with no message to every such target, and serves `DynamoDB_20111205`. Records:
  [TargetPrefix](../docs/verification/real-dynamodb-2026-12-10/TargetPrefix.json.gz).
- **A `null` entry in the `TransactItems` of `TransactWriteItems`**
  (`TestE2E_TransactWriteNullEntry`). DynamoDB Local answers `500
  InternalFailure` ("The request processing has failed because of an unknown
  error, exception or failure"), whatever the position of the entry, and
  applies nothing. A server error tells the caller nothing and invites a retry
  of a request that can never work, while the
  [TransactWriteItems reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)
  says each `TransactWriteItem` must set exactly one of `ConditionCheck`,
  `Put`, `Update` and `Delete`. minidyn answers a `ValidationException`, with
  real DynamoDB's text (below). The test asserts the 400 on minidyn and the 500
  on Local. In `TransactGetItems` Local rejects a `null` entry as a
  `ValidationException` ("Value null at 'transactItems' failed to satisfy
  constraint: Member must not be null"), so only the text differs there.

  **Real DynamoDB (2026-12-10, #224):** answers 400 `TransactItems can't be
  null`, in TransactWriteItems and TransactGetItems, and minidyn gives that text
  for a `null` entry since #472. Records:
  [TxnNullEntry](../docs/verification/real-dynamodb-2026-12-10/TxnNullEntry.json.gz).
- **An empty `ClientRequestToken` in `TransactWriteItems`**
  (`TestE2E_TransactWriteEmptyClientRequestToken`). DynamoDB Local accepts a
  token that is set and empty ("") and applies the transaction. The
  [TransactWriteItems reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)
  gives `ClientRequestToken` "Length Constraints: Minimum length of 1. Maximum
  length of 36", so minidyn rejects it with a `ValidationException` (real
  DynamoDB's text, below), at the same place as the length check,
  right after the item count. An omitted token is not affected: the SDK fills
  one in when it is nil. The test asserts the error on minidyn and the
  success on Local; the 36 character maximum is a parity case with the text
  masked (`TestE2E_TransactWriteClientRequestToken`).

  **Real DynamoDB (2026-12-10, #224):** rejects it: `1 validation error
  detected: Value at 'ClientRequestToken' failed to satisfy constraint: Member
  must have length greater than or equal to 1`. Records:
  [TxnEmptyToken](../docs/verification/real-dynamodb-2026-12-10/TxnEmptyToken.json.gz).
- **`ClientRequestToken` idempotency of `TransactWriteItems` (#345)**
  (`TestE2E_TransactWriteClientRequestTokenReplay`, `...Mismatch`,
  `...IsKeptOnlyOnSuccess`, `...ReplayBillsReads`: both engines replay a token
  with the same parameters, answer `IdempotentParameterMismatchException` for
  other ones, leave a token free after a call that applied nothing, and bill a
  repeat of one item as two reads of it). Differences, each with a per-engine
  test:
  - *The mismatch message* (`...Mismatch/Message`, #470): minidyn gives real
    DynamoDB's `Specified idempotent token was used with different request
    parameters within the idempotency window`; Local's is empty.
  - *A repeat that changes only `ReturnConsumedCapacity`*
    (`...IgnoresCallLevelOptions/ConsumedCapacity`, #470): a mismatch on minidyn,
    as on real DynamoDB; Local replays it. An absent one and `NONE` are treated
    as the same, which is not recorded. `ReturnItemCollectionMetrics` is not
    compared by either engine (real DynamoDB's answer is not recorded).
  - *A repeat of several items of one table*
    (`TestE2E_TransactWriteClientRequestTokenReplayBillsEveryItem`). The
    [TransactWriteItems reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)
    says a repeat reports read capacity, and the
    [transactions guide](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html#transaction-capacity-handling)
    says DynamoDB performs two reads of every item. minidyn sums them (three
    small puts: 6); Local bills the table once (2), as it bills the first call
    of such a transaction (the entry on batch and transactional billing below).
  - *A token after its 10 minutes*
    (`TestE2E_TransactWriteClientRequestTokenExpiryOnLocal`). The reference
    says a token is valid for 10 minutes and the
    [idempotency note](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)
    treats a later request with it as a new one; minidyn applies it. Local
    answers success, applies nothing and never rejects it, whatever its
    parameters (probed at 10:30 and at 23 minutes, with the same and with other
    parameters; a repeat inside the window does not extend it). The test waits
    for the window, so it runs only with `MINIDYN_E2E_SLOW_TOKEN_EXPIRY=1` and
    `-timeout 20m` and asserts Local's side. Only that opt-in test (about 11
    minutes) checks Local's side, so run it by hand before a release.
    minidyn's own window is covered by the unit tests of `core`, `server` and
    `aws-v2/client` with an injected clock.
  Tokens are kept for the whole Local process, across tables and tests, so the
  parity cases use a token no other test uses. Local validates each item that needs no table before it looks the token
  up, item by item (an item that sets no operation or two, an invalid number,
  an empty name value, an item over 400 KB), so a repeat with such an item is
  that ValidationException, not a mismatch, in both engines
  (`...Mismatch` cases `EmptyItemAppended`, `TwoOperationsInOneItem`,
  `NumberBeforeALaterEmptyItem`, `EmptyItemBeforeALaterNumber`,
  `EmptyNameValue`). So is an unused name or value and a placeholder key without
  its `#` or `:`
  (`TestE2E_TransactWriteClientRequestTokenMismatchVersusUnusedName`, #470). Real
  DynamoDB answers the same for the name and the keys; the unused value is not
  recorded there and follows Local.

  **Real DynamoDB (2026-12-10, #224):** bills the first call of a 5 KB and a 9
  KB put 28 write units and each repeat 10 `ReadCapacityUnits`, treats a token
  as new 10 minutes after its first call, a replay not extending it, reports an
  unused name or a bad placeholder key before the token, and answers a repeat
  that changes only `ReturnConsumedCapacity` with
  `IdempotentParameterMismatchException`. minidyn does the same. Records:
  [R2CapTokenReplayBilling](../docs/verification/real-dynamodb-2026-12-10/R2CapTokenReplayBilling.json.gz),
  [R2CapTokenWindow](../docs/verification/real-dynamodb-2026-12-10/R2CapTokenWindow.json.gz),
  [TxnTokenReplayCapacity](../docs/verification/real-dynamodb-2026-12-10/TxnTokenReplayCapacity.json.gz),
  [TxnTokenExpiry](../docs/verification/real-dynamodb-2026-12-10/TxnTokenExpiry.json.gz),
  [TxnTokenMismatchVsUnusedName](../docs/verification/real-dynamodb-2026-12-10/TxnTokenMismatchVsUnusedName.json.gz).
- **Transactional `ConditionCheck` billing**
  (`TestE2E_ConsumedCapacityConditionCheck`, #464). minidyn bills a check as a
  transactional write of the checked item: 2 x its size in KB, rounded up, and
  at least 2 (20 KB item: 40), to no index. DynamoDB Local bills 2 x the read
  units of the item (10).

  **Real DynamoDB (2026-12-10, #224):** does the same as minidyn (5 KB: 10,
  9 KB: 18, 3 of 3 times). Records:
  [R2CapConditionCheckBilling](../docs/verification/real-dynamodb-2026-12-10/R2CapConditionCheckBilling.json.gz),
  [CapConditionCheck](../docs/verification/real-dynamodb-2026-12-10/CapConditionCheck.json.gz).
- **Capacity of a transactional write to a table with an index, and the fields
  of a transaction's capacity**
  (`TestE2E_ConsumedCapacitySparseGSIWrites/*/TransactUpdate*`,
  `TestE2E_ConsumedCapacityTransactReportedFields`, #464). A transaction costs
  the table twice a plain write, and each index a plain one in minidyn; DynamoDB
  Local doubles the index too. minidyn also repeats the units of a
  `TransactGetItems`, or of a repeated token, as `ReadCapacityUnits` and those
  of a `TransactWriteItems` as `WriteCapacityUnits`, at every level. Local
  never reports those fields, and neither engine does for other operations.

  **Real DynamoDB (2026-12-29):** does the same as minidyn, for a GSI and an
  LSI. Records:
  [R4TransactIndexBilling](../docs/verification/real-dynamodb-2026-12-10/R4TransactIndexBilling.json.gz),
  [R2CapTokenReplayBilling](../docs/verification/real-dynamodb-2026-12-10/R2CapTokenReplayBilling.json.gz).
- **A `Query` or `Scan` that reads no item**
  (`TestE2E_ReadCapacityOfAnEmptyRead`, #464). minidyn bills the minimum read:
  0.5, or 1 with `ConsistentRead`. DynamoDB Local bills 0.

  **Real DynamoDB (2026-12-10, #224):** does the same as minidyn on an empty
  provisioned table and for a key with no items; a start key past the last item
  and an empty LSI are not recorded and follow the same rule. A `Scan` of an on-demand table bills each of its
  partitions, 4 on a new table, so at least 2 units; minidyn bills one partition
  on every table. Records:
  [R2CapScanProvisioned](../docs/verification/real-dynamodb-2026-12-10/R2CapScanProvisioned.json.gz),
  [R2CapScanOnDemand](../docs/verification/real-dynamodb-2026-12-10/R2CapScanOnDemand.json.gz).
- **Batch and transactional billing of small or missing items**
  (`TestE2E_ConsumedCapacityBatchGetMissingItem`,
  `TestE2E_ConsumedCapacityBatchDeleteMissingItem`,
  `TestE2E_ConsumedCapacityTransactWriteTwoPuts`). With one pay-per-request
  table and `ReturnConsumedCapacity: TOTAL`, DynamoDB Local 3.3.2 bills
  differently from the docs in three cases, all reported upstream as
  [awslabs/amazon-dynamodb-local-samples#7](https://github.com/awslabs/amazon-dynamodb-local-samples/issues/7)
  and
  [#31](https://github.com/awslabs/amazon-dynamodb-local-samples/issues/31),
  and minidyn follows the docs:
  - a `BatchGetItem` of a missing item: minidyn 0.5 (1 with `ConsistentRead`),
    the minimum read the
    [read capacity guide](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/read-write-operations.html)
    describes; Local 0 (#7);
  - a `BatchWriteItem` delete of a missing item: minidyn 1, as the `DeleteItem`
    of it is billed on both engines; Local 2 (#7);
  - a `TransactWriteItems` of two small puts: minidyn 4, two write units per
    item as the
    [transactions guide](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html#transaction-capacity-handling)
    says; Local 2 (#31; Local 2.6.1 gave 4).

  Each test asserts both numbers.

  **Real DynamoDB (2026-12-10, #224):** bills 0.5 (1 with `ConsistentRead`), 1
  and 4, as minidyn. Records:
  [CapBatchBilling](../docs/verification/real-dynamodb-2026-12-10/CapBatchBilling.json.gz).
- **Table and index definitions (#212)**. Three differences remain, each with a
  per-engine test (the other two in
  `parity_table_definitions_divergence_test.go`, the order of the indexes in
  `parity_index_order_test.go`). (Global
  index keys of up to four HASH and four RANGE attributes, #239, are no longer
  one: `parity_multi_attribute_gsi_test.go` compares both engines.)
  - *Order of the attribute definitions after an index change*
    (`TestE2E_UpdateTableDescribesAttributesSortedByName`). After an
    `UpdateTable` that changes an index, DynamoDB Local lists the attribute
    definitions in the order of a Java `HashMap` of the names (`bravo, gk, alpha,
    delta, id, charlie` for the test's names); minidyn lists them sorted by name.
    #341 decides whether to emulate that order. A new table lists them in the
    order of the request on both.
  - *Order of the indexes in a description* (`TestE2E_IndexOrder`, #454). A
    description (`DescribeTable`, and what `CreateTable`, `UpdateTable` and
    `DeleteTable` return) lists the global indexes and then the local ones on
    both engines. DynamoDB Local lists each kind in the iteration order of a
    Java `HashMap` of the index names (global indexes created as `zeta, alpha,
    mid, beta, omega, delta` come back as `zeta, alpha, delta, mid, beta,
    omega`), which is neither the request order nor name order; neither the API
    reference nor the developer guide documents an order. minidyn lists each
    kind sorted by name, the same on every call (D1 level 3, as for the
    attribute definitions above, #341, which stays open). An index an
    `UpdateTable` deletes is listed in its place, as `DELETING`, by both. The
    parity tests that compare index lists across engines compare them sorted.
  - *Requests Local fails with a 500* (`TestE2E_TableDefinitionsLocalFails`).
    DynamoDB Local answers `InternalFailure` (HTTP 500) to a `null` entry in
    `GlobalSecondaryIndexes` of a `CreateTable` (sent by rewriting the body, the
    SDK can't send it) and to an `UpdateTable` that creates an index without
    `ProvisionedThroughput` on a provisioned table. Both are a property of the
    request: with debug logging (`-Dlog4j2.level=DEBUG`), on a fresh container
    and alone, Local logs the same `NullPointerException` on every run (3 of 3):
    `"gsi" is null` at `LocalDBUtils.getGSIDescFrom` for the null entry, and
    `provisionedThroughput()` is null at `UpdateTableFunction$1.criticalSection`
    for the missing capacity. A 500 is no answer a caller can act on, so minidyn
    answers a `ValidationException`: "Invalid table/index name..." for the null
    entry, as for an index with no name, and "No provisioned throughput
    specified for the global secondary index" for the missing capacity.

  **Real DynamoDB (2026-12-10, #224):** sorts the attribute definitions by bytes
  on every call, `CreateTable` included, and drops the unused ones after an
  `UpdateTable`. It lists active indexes in the iteration order of a Java
  `HashMap` of their names inserted in sorted order, whatever the declared
  order; Local agreed on the global ones tried, not on the local ones. It
  answers a `null` index entry with a 500, as Local, 3 of 3 times a minute
  apart, and the missing index capacity with `One or more parameter values were
  invalid: Both ReadCapacityUnits and WriteCapacityUnits must be specified for
  index: <name>`. Records:
  [R2TableAttrDefsSortOrder](../docs/verification/real-dynamodb-2026-12-10/R2TableAttrDefsSortOrder.json.gz),
  [R2TableIndexOrderThreeTables](../docs/verification/real-dynamodb-2026-12-10/R2TableIndexOrderThreeTables.json.gz),
  [R2TableIndexOrderSwappedPairs](../docs/verification/real-dynamodb-2026-12-10/R2TableIndexOrderSwappedPairs.json.gz),
  [R2TableIndexOrderResize](../docs/verification/real-dynamodb-2026-12-10/R2TableIndexOrderResize.json.gz),
  [R2TableIndexOrderUpdate](../docs/verification/real-dynamodb-2026-12-10/R2TableIndexOrderUpdate.json.gz),
  [R2OrderTwo500s](../docs/verification/real-dynamodb-2026-12-10/R2OrderTwo500s.json.gz),
  [TableAttributeOrder](../docs/verification/real-dynamodb-2026-12-10/TableAttributeOrder.json.gz),
  [TableIndexOrder](../docs/verification/real-dynamodb-2026-12-10/TableIndexOrder.json.gz),
  [TableDefinitionsLocalFails](../docs/verification/real-dynamodb-2026-12-10/TableDefinitionsLocalFails.json.gz).
- **`Scan` of a `KEYS_ONLY` or `INCLUDE` index**
  (`TestE2E_ScanOnProjectingIndexBillsIndexEntry`). DynamoDB Local bills the
  consumed capacity of a `Scan` of such an index (global or local) by the whole
  table items: four items of about 5 KB give 2.5 units, where a `Query` of the
  same index bills 0.5, the size of the entries. minidyn bills the entries in
  both, as the
  [GSI guide](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GSI.html#GSI.ThroughputConsiderations)
  sizes an index read by "the sum of all projected attributes". The test
  asserts each engine's number.

  **Real DynamoDB (2026-12-10, #224):** sums the item sizes per partition, not
  per item. A provisioned table bills 0.5 for 12 tiny items and 1 for three
  items of 1.5 KB, as minidyn, but an empty read bills 0.5 (minidyn 0). An
  on-demand table's `Scan` bills as four partitions, 2 when empty or tiny, on
  the table and on its index; that is why four ~5 KB items bill 4 on the table
  and 2 on the index. Records:
  [R2CapScanProvisioned](../docs/verification/real-dynamodb-2026-12-10/R2CapScanProvisioned.json.gz),
  [R2CapScanOnDemand](../docs/verification/real-dynamodb-2026-12-10/R2CapScanOnDemand.json.gz),
  [CapScanProjectingIndex](../docs/verification/real-dynamodb-2026-12-10/CapScanProjectingIndex.json.gz).
- **`UpdateItem` of a local index key to an N or B value under an S key**
  (`TestE2E_IndexKeyType_LSIUpdateDivergence`). DynamoDB Local stores the item
  (`SET l = :v` with an N or B value, on a local index whose range key `l` is
  S), while it rejects the same value in a `PutItem`, in a global index key
  and any other type (NULL, BOOL, L, M, a set) in a local one, with "Type
  mismatch for Index Key". minidyn rejects it like those, since an index key
  attribute must have the type the index declares (see the
  [GSI guide](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GSI.html)
  and the
  [`AttributeDefinition`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_AttributeDefinition.html)
  reference). A `TransactWriteItems` `Update` of such a key behaves the same:
  Local runs it, minidyn cancels the transaction with a `ValidationError`
  reason. The test asserts the rejection on minidyn and the success on Local,
  for both calls. Inside a transaction, Local reports every item of the request, not
  only the first, as `ValidationError` before it runs any (a
  `TransactionCanceledException` whose reasons are `ValidationError` for the
  items with an N or B index key under an S key); minidyn reports the first
  item it meets, so the reasons of a transaction with several invalid items
  differ, and its order against other items' failed conditions is not
  verified.

  **Real DynamoDB (2026-12-10, #224):** rejects it, as minidyn: `One or more
  parameter values were invalid: Type mismatch for Index Key l Expected: S
  Actual: N IndexName: by-l`. Records:
  [ItemIndexKeyTypes](../docs/verification/real-dynamodb-2026-12-10/ItemIndexKeyTypes.json.gz).
- **A wrong-typed index key when `UpdateTable` creates an index**
  (`TestE2E_UpdateTableCreateIndexBackfill/WrongTypeIsSkippedByMinidynOnly`).
  DynamoDB Local fills a new index with the items the table already has, skips
  the ones whose index key is an empty string, and indexes the ones
  whose index key attribute has another data type than the index key schema
  (a number under a string key). minidyn skips both, as the developer guide
  says under
  [Phases of index creation](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GSI.OnlineOps.html):
  index key violations "do not interfere with global secondary index
  creation. However, when the index becomes ACTIVE, the violating keys are not
  present in the index", and it lists a data type that does not match the
  index key schema and an empty String or Binary as violations (a key size
  over the limit is the third, see the next entry). The items
  stay in the table, `DeleteItem` of one succeeds on both engines, and
  `UpdateItem` of another attribute of one is rejected on both, with each
  engine's text. The test
  asserts each engine's index contents. The empty-value case is a parity test
  (`EmptyValueIsSkipped`); the test covers an empty string, not an empty
  binary.

  **Real DynamoDB (2026-12-10, #224):** leaves wrong-typed and empty keys out of
  the new index, as minidyn. An update of another attribute of such an item is
  still rejected (`The update expression attempted to update the secondary index
  key to unsupported type`); setting a valid key, removing the key, replacing or
  deleting the item succeed, and the index follows, as in minidyn. Records:
  [R2WriteBackfillViolators](../docs/verification/real-dynamodb-2026-12-10/R2WriteBackfillViolators.json.gz),
  [SizeBackfillStrings](../docs/verification/real-dynamodb-2026-12-10/SizeBackfillStrings.json.gz),
  [SizeBackfillBinary](../docs/verification/real-dynamodb-2026-12-10/SizeBackfillBinary.json.gz).
- **A local index key over the size limit in an `UpdateItem`, and a key over the
  limit when `UpdateTable` creates an index** (#274,
  `TestE2E_KeySize_LocalUpdateDivergence`, `TestE2E_KeySize_BackfillDivergence`).
  A partition key value is at most 2048 bytes and a sort key value at most 1024,
  and the
  [quotas page](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html)
  gives the same limits to the key attributes of an index. DynamoDB Local
  rejects an oversized index key with "Size limit exceeded" in a `PutItem`, a
  `BatchWriteItem`, a global index key and any `UpdateItem` of one, but takes an
  `UpdateItem`, and a `TransactWriteItems` `Update`, that sets a local index
  range key over 1024 bytes (the item is stored and the index returns it).
  minidyn rejects it like the others: an error of the whole request, also inside
  a transaction. When `UpdateTable` creates an index on a table with items, Local
  also indexes an item whose new hash or range key is over the limit, while the
  developer guide's
  [Phases of index creation](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GSI.OnlineOps.html)
  lists a key size over the limit among the violations that leave an item out of
  the index (see the previous entry). minidyn leaves it out, for S and B keys,
  hash and range. The item stays in the table; a write that would put it in the
  index is rejected on both engines (minidyn with real DynamoDB's text) and a delete
  succeeds. Both tests assert each engine's outcome.

  **Real DynamoDB (2026-12-10, #224):** rejects a `PutItem` or `UpdateItem` with
  an oversized index key, as minidyn (`... Size limit exceeded for Index Key l
  Actual Size: 1025 bytes Max Size: 1024 bytes IndexName: by-l`). It cancels a
  transaction with a `ValidationError` reason carrying that text, at the item's
  place, instead of failing the whole request (3 of 3), and leaves oversized
  keys out of a new index, as minidyn. Records:
  [R2WritePutIndexKey](../docs/verification/real-dynamodb-2026-12-10/R2WritePutIndexKey.json.gz),
  [SizeLSIKeyUpdate](../docs/verification/real-dynamodb-2026-12-10/SizeLSIKeyUpdate.json.gz),
  [R2WriteBackfillViolators](../docs/verification/real-dynamodb-2026-12-10/R2WriteBackfillViolators.json.gz),
  [SizeBackfillStrings](../docs/verification/real-dynamodb-2026-12-10/SizeBackfillStrings.json.gz),
  [SizeBackfillBinary](../docs/verification/real-dynamodb-2026-12-10/SizeBackfillBinary.json.gz).

- **An attribute name of an item over 50000 bytes** (#344, #320,
  `TestE2E_AttributeName_LongItemNameDivergence`,
  `TestE2E_ItemSize_LongAttributeNameDivergence`). An attribute name is at least 1
  character and at most 64 KB, by the developer guide's
  [quotas](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html#limits-attribute-name-lengths).
  DynamoDB Local fails a `PutItem` whose item has an attribute name of over 50000
  bytes (50001 or more), at any depth, with a 500 `InternalFailure` ("The request
  processing has failed because of an unknown error, exception or failure"),
  whatever the size of the item; a name of 50000 bytes is stored. It is a limit of
  Local's JSON parser (Jackson's default maximum field name length, a
  `StreamConstraintsException`: "Name length (50001) exceeds the maximum allowed
  (50000, ...)"; every run of a fresh container, alone, gave it), not DynamoDB's.
  Local cannot answer the documented limit, so minidyn follows the guide, and
  Local's own rule for the value of an `ExpressionAttributeNames` entry, which is
  not a field name and which Local does check ("Attribute name is too large, must
  be less than 65536 bytes"): a name of 65535 bytes is stored, and one of 65536
  bytes or more is a `ValidationException` with that text, reported after the size
  of the item, so an item that is over 400 KB because of its names gives the size
  error, "Item size has exceeded the maximum allowed size". The tests assert each
  engine's outcome. The text of the name error, and where it comes among the other
  checks, are minidyn's choice: Local never reaches them.

  **Real DynamoDB (2026-12-10, #224):** stores names up to 65535 bytes, counted
  in UTF-8, and rejects 65536 with `1 validation error detected: Attribute name
  is too large, must be less than 65536 bytes`, ahead of the item size on
  `PutItem` and `UpdateItem` (10 of 10): a 409601-byte name gets the name error.
  The early size check of an `UpdateItem` comes after unused names and values
  and syntax errors in either expression (10 of 10). Records:
  [R2OrderAttrName](../docs/verification/real-dynamodb-2026-12-10/R2OrderAttrName.json.gz),
  [R2OrderUpdateSize](../docs/verification/real-dynamodb-2026-12-10/R2OrderUpdateSize.json.gz),
  [SizeAttributeName](../docs/verification/real-dynamodb-2026-12-10/SizeAttributeName.json.gz).

- **The on-demand limits of a table in an `UpdateTable` that does not mention
  them** (`TestE2E_UpdateTableKeepsOnDemandThroughput`). DynamoDB Local removes
  the `OnDemandThroughput` of a table in any `UpdateTable` that does not carry
  it (setting the deletion protection or the capacity alone is enough).
  minidyn keeps the limits. The
  [UpdateTable reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateTable.html)
  describes `OnDemandThroughput` as "Updates the maximum number of read and
  write units for the specified table in on-demand capacity mode" and every
  setting of the request as "Required: No", so a request that does not name it
  does not update it. The page states the rule outright for one parameter only:
  of `DisassociationProtectionEnabled`, "If you omit this parameter, the
  existing setting is unchanged". A caller that turns on deletion protection
  does not expect the table to lose its limits. The limits are removed, as on
  Local, when the table goes back to provisioned. The test asserts each
  engine's description.

  **Real DynamoDB (2026-12-10, #224):** keeps the limits, as minidyn. Records:
  [TableOnDemandThroughput](../docs/verification/real-dynamodb-2026-12-10/TableOnDemandThroughput.json.gz).
- **A limit with one side, and the values of a limit**
  (`TestE2E_OnDemandThroughputDocs`). The
  [CreateTable](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_CreateTable.html)
  and
  [UpdateTable](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateTable.html)
  references say of `OnDemandThroughput` "If you use this parameter, you must
  specify `MaxReadRequestUnits`, `MaxWriteRequestUnits`, or both", and the
  [type](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_OnDemandThroughput.html)
  lists each field as "Required: No". minidyn follows the documentation and
  differs from Local in these requests. A limit with one side is accepted on
  `CreateTable` (Local: "Table read and write throughput must be at least 1,
  and cannot be null") and on `UpdateTable` (Local: 500 `InternalFailure`, also
  for a limit with neither side, which minidyn rejects with the same
  `ValidationException` as `CreateTable`). The side given is stored or
  replaced; on `UpdateTable` the other side keeps its current value, and on
  `CreateTable` it is absent. A description reports an absent side as `-1`, as
  the limit of a side that was removed. The type reference also says "To
  specify a maximum `OnDemandThroughput` on your table, set the value ... as
  greater than or equal to 1. To remove the maximum `OnDemandThroughput` that is
  currently set on your table, set the value ... to -1": `-1` removes only the
  side it is given for (Local drops both limits when either side is `-1`), and
  `0` or anything below `-1` is outside that range and is rejected on
  `UpdateTable` with the text Local gives `CreateTable` for it (Local takes `0`
  on `UpdateTable` as "remove the limits"). The documentation does not name an
  error for a value out of range, so the message is the one Local already uses
  for the same input on `CreateTable`. The test asserts each engine's answer
  and the table it leaves.

  **Real DynamoDB (2026-12-10, #224):** takes one side and keeps the other on
  `UpdateTable`, and rejects 0, as minidyn. But it never describes a missing
  side after a `CreateTable` (no `-1`), shows `-1` only in an `UpdateTable`
  response and while the table is UPDATING, rejects `-1` on `CreateTable`, and
  answers `{}` on `UpdateTable` with a 500, as Local, 3 of 3 times a minute
  apart. Records:
  [R2TableOnDemandCreateOneSide](../docs/verification/real-dynamodb-2026-12-10/R2TableOnDemandCreateOneSide.json.gz),
  [R2TableOnDemandUpdate](../docs/verification/real-dynamodb-2026-12-10/R2TableOnDemandUpdate.json.gz),
  [R2OrderTwo500s](../docs/verification/real-dynamodb-2026-12-10/R2OrderTwo500s.json.gz),
  [TableOnDemandThroughput](../docs/verification/real-dynamodb-2026-12-10/TableOnDemandThroughput.json.gz).
- **Requests DynamoDB Local answers with a 500** (`InternalFailure`).
  minidyn rejects them with a `ValidationException`, since a 500 says nothing
  about what is wrong with the request, and each has a test that asserts each
  engine's answer. A `BillingMode` outside `PROVISIONED` and `PAY_PER_REQUEST`
  gets the enum message of the API reference, on `UpdateTable`
  (`TestE2E_UpdateTableInvalidBillingMode`) and on `CreateTable`
  (`TestE2E_CreateTableInvalidBillingMode`). Capacity for a global secondary
  index of an on-demand table gets "One or more parameter values were invalid:
  ProvisionedThroughput should not be specified for index: ... when BillingMode
  is PAY_PER_REQUEST"
  (`TestE2E_UpdateTableIndexCapacityOnDemand`), and going back to provisioned
  with an index that has no capacity gets real DynamoDB's "One or more
  parameter values were invalid: ProvisionedThroughput must be specified for
  index: ..." (#472; Local says "No provisioned throughput specified for the
  global secondary index")
  (`TestE2E_UpdateTableProvisionedNeedsIndexCapacity`). When the request
  changes indexes, Local gives that text itself, after the capacity of the
  index updates, the attribute definitions and the limit of 20 global indexes,
  and before the capacity of an index to create and of the table
  (`TestE2E_UpdateTableProvisionedKeptIndexes`); without index changes Local
  goes straight to the table and answers a 500 when its capacity is fine, so
  minidyn's answer there is its own. Local also answers a 500 for the delete of
  the only kept index, or of one index with the update of the other, when the
  table's capacity is fine: minidyn accepts both. The texts are borrowed
  from the conditions DynamoDB gives them for, so the minidyn-only detail after
  ` | ` says what happened. The one-sided limit on `UpdateTable` is no longer
  one of these: the documentation allows it (see above).

  **Real DynamoDB (2026-12-10, #224):** gives a `BillingMode` of `FOO` minidyn's
  text, and going back to provisioned with an index that has no capacity `One or
  more parameter values were invalid: ProvisionedThroughput must be specified
  for index: <name>`. Records:
  [TableBillingModeValues](../docs/verification/real-dynamodb-2026-12-10/TableBillingModeValues.json.gz).
- **The error texts of real DynamoDB** (`TestE2E_ErrorTextsDivergence`, #472).
  Where the outcome matches Local's and only the text differs, minidyn follows
  [the recorded text](../docs/verification/real-dynamodb-2026-12-10.md): a value
  that is not a number, a number past the range and a name over its limit in a
  `PutItem` or an `UpdateItem`, a null member of a Number Set, the length of a
  `ClientRequestToken`, an index key of another type or over its limit, an
  update of an item a new index left out, and the capacity of an index in
  `UpdateTable`. **The parity tests of these cases compare masked texts**
  (`parity_recorded_texts_mask_test.go`): each engine's answer is rewritten
  only where it is that engine's own recorded text, so a parity test does not
  say which exact text either one gave. `TestE2E_ErrorTextsDivergence` asserts
  each engine's exact one, by operation. Kept as Local's although real
  DynamoDB's is recorded: the type of a table key, whose attribute and types go
  in the detail, an empty entry of `TransactItems`, and a number whose exponent
  does not fit in 32 bits.
- **The `1 validation error detected: ` prefix of other errors** is a
  difference from real DynamoDB that minidyn keeps, giving Local's unprefixed
  text. Real DynamoDB puts the prefix before the expression errors of a
  standalone write, an empty attribute name and an empty set; see the records
  [R3TextAttributeType](../docs/verification/real-dynamodb-2026-12-10/R3TextAttributeType.json.gz),
  [R3TextOverlap](../docs/verification/real-dynamodb-2026-12-10/R3TextOverlap.json.gz),
  [R2OrderUpdateSize](../docs/verification/real-dynamodb-2026-12-10/R2OrderUpdateSize.json.gz),
  [ItemConvertReserved](../docs/verification/real-dynamodb-2026-12-10/ItemConvertReserved.json.gz)
  and
  [TxnReturnValuesOrder](../docs/verification/real-dynamodb-2026-12-10/TxnReturnValuesOrder.json.gz).
- **A null member of a Binary Set** (`TestE2E_NullBinarySetMember`). DynamoDB
  Local rejects a null member of a String Set ("An string set may not have a
  null string as a member") and of a Number Set ("A value provided cannot be
  converted into a number"; minidyn says "Numeric sets may not contain null",
  as real DynamoDB does) with a `ValidationException`, in a written item
  and in the value of an expression, nested ones included
  (`TestE2E_NullSetElements`). For a Binary Set it answers a 500
  `InternalFailure`, and it does so before any other check of the request: a bad
  number, an empty set or a duplicate member anywhere in the value, before or
  after the null, gives the same 500. minidyn rejects it with a
  `ValidationException` with real DynamoDB's text ("One or more parameter values
  were invalid: Binary sets may not contain null or empty values", #472), ahead of every other problem of
  the value. The test asserts each engine's answer. The SDK cannot send a null
  member: the cases rewrite the request body on the wire.

  **Real DynamoDB (2026-12-10, #224):** answers 400 `One or more parameter
  values were invalid: Binary sets may not contain null or empty values`
  (`Numeric sets may not contain null` for a Number Set). In an item it comes
  before a bad number or an empty set elsewhere, as in minidyn; in
  `ExpressionAttributeValues` it comes after them (10 of 10), where minidyn
  reports it first. Records:
  [R2WriteNullBS](../docs/verification/real-dynamodb-2026-12-10/R2WriteNullBS.json.gz),
  [ItemNullBinarySet](../docs/verification/real-dynamodb-2026-12-10/ItemNullBinarySet.json.gz).
- **Capacity for a new global secondary index of an on-demand table**
  (`TestE2E_GlobalIndexCapacityOnDemandCreate`). DynamoDB Local accepts it:
  `CreateTable` stores the capacity (even `0`) and an `UpdateTable` that
  creates the index drops it. The API reference says capacity must not be
  given for a `PAY_PER_REQUEST` table, and DynamoDB answers an index that has
  it with "One or more parameter values were invalid: ProvisionedThroughput
  should not be specified for index: ... when BillingMode is PAY_PER_REQUEST" on
  `CreateTable` and "... Neither ReadCapacityUnits nor WriteCapacityUnits can be
  specified for index: ..." on `UpdateTable` (#472), the texts minidyn gives,
  leaving no table or index behind. A
  provisioned table needs at least 1 on each side of an index's capacity, as
  Local says, on `CreateTable` and on `UpdateTable`. Since Local has no such
  check, minidyn's error comes after every check Local makes (#388): on
  `CreateTable` after all the indexes, the unused attribute definitions and the
  limits of the table, on `UpdateTable` after the new index's checks and the
  table settings. A request Local rejects gets Local's error from both engines
  (`TestE2E_CreateTableOnDemandIndexCapacityOrder`,
  `TestE2E_UpdateTableOnDemandIndexCapacityOrder`), and only one Local accepts
  gets this one (`TestE2E_OnDemandIndexCapacityRejectedLast`).

  **Real DynamoDB (2026-12-10, #224):** rejects it on `CreateTable` with
  minidyn's text, before an undefined or unused attribute, a duplicate index
  name and the table's on-demand limits, and after a too-short index name, a
  missing projection or key schema and a duplicated attribute name (6 of 6
  each). On `UpdateTable` the other error comes first, and the text is `One or
  more parameter values were invalid: Neither ReadCapacityUnits nor
  WriteCapacityUnits can be specified for index: <name> when BillingMode is
  PAY_PER_REQUEST`. Records:
  [R2TableOnDemandIndexCapacityOrder](../docs/verification/real-dynamodb-2026-12-10/R2TableOnDemandIndexCapacityOrder.json.gz),
  [TableOnDemandIndexCapacity](../docs/verification/real-dynamodb-2026-12-10/TableOnDemandIndexCapacity.json.gz).
- **Order of the checks of one key's attributes**
  (`TestE2E_EmptySetBatchGetKeyWireOrder`). DynamoDB Local checks the
  attributes of a key in the order they come on the wire, so a `BatchGetItem`
  key with a bad number in one attribute and an empty set in the other gets the
  problem of whichever attribute is written first. The Go SDK writes a map in
  random order, so a plain case gave Local's answer at random (it failed 1 run
  in 20). minidyn reads the key as a map and checks its attributes in
  alphabetical order of attribute name, and the documentation names no order. The test sends the key in a
  fixed order with a body-rewriting transport: with the hash key first both
  engines agree, with the sort key first Local reports the sort key's problem
  and minidyn still the hash key's. It asserts each engine's answer.

  **Real DynamoDB (2026-12-10, #224):** reports one of a bad number, an empty
  set or an empty attribute name at random, about half each, whatever the wire
  order (20 repeats per order); a mismatch with the key schema always comes
  after them. No order is DynamoDB's, so minidyn's fixed one stays. Records:
  [R2WriteKeyWireOrder](../docs/verification/real-dynamodb-2026-12-10/R2WriteKeyWireOrder.json.gz),
  [ItemKeyWireOrder](../docs/verification/real-dynamodb-2026-12-10/ItemKeyWireOrder.json.gz).
- **Order of an empty attribute name and a bad number in one key**
  (`TestE2E_AttributeName_EmptyAndBadNumberKeyWireOrder`, #341). The same wire
  order decides a `BatchGetItem` key that has both an empty attribute name and
  a bad number: Local answers "Empty attribute name" when the name comes first
  on the wire and "A value provided cannot be converted into a number" when the
  number does. The plain case flaked for that reason. minidyn checks the names
  of the whole key before its values, so it always answers "Empty attribute
  name". The test sends the key in four fixed orders and asserts each engine's
  answer; the cases of the key's problems alone, and in different keys of one
  batch (where the order of the list decides), stay plain parity cases in
  `TestE2E_AttributeName_EmptyInBatchGetKeys`.

  **Real DynamoDB (2026-12-10, #224):** reports either at random, about half
  each, whatever the wire order (20 repeats per order), so minidyn's fixed order
  stays. Records:
  [R2WriteKeyWireOrder](../docs/verification/real-dynamodb-2026-12-10/R2WriteKeyWireOrder.json.gz),
  [ItemKeyWireOrder](../docs/verification/real-dynamodb-2026-12-10/ItemKeyWireOrder.json.gz).
- **Order of several nested key paths on indexes of one kind**
  (`TestE2E_ValidationOrder_NestedKeyIndexOrderDivergence`). A map lookup or
  list index on a key attribute of the table or of any index is rejected naming
  the first key attribute in an order: the table's hash and range key, the keys
  of the local indexes, then those of the global ones, a hash key before its
  range key. Both engines agree on that, and on the order between groups
  (`TestE2E_ValidationOrder_NestedKeyIndexOrder`). Within a kind, DynamoDB Local
  follows the iteration order of a Java `HashMap` of the index names (a
  `GSI` named `ix2` is reported before `ix1`, and `idxB` before `idxA`, whatever
  the order they were declared in; names with the same hash code keep it), an
  implementation detail the documentation does not describe. minidyn uses the
  order of the names. The only difference is which key a request that nests
  several of them reports first; either way it is rejected with the same text.
  The test asserts each engine's order for tables that have several indexes of
  one kind.

  **Real DynamoDB (2026-12-10, #224):** checks only the keys of the table or
  index it reads, also with items present: nested paths on other indexes' keys
  match nothing, and the first path of the text is named. A Query with a nested
  path on a key it queries answers `Filter Expression can only contain
  non-primary key attributes`; any other checked key, `Key attributes must be
  scalars`. Records:
  [R2WriteNestedKeyItems](../docs/verification/real-dynamodb-2026-12-10/R2WriteNestedKeyItems.json.gz),
  [ItemNestedKeyIndexRead](../docs/verification/real-dynamodb-2026-12-10/ItemNestedKeyIndexRead.json.gz),
  [ItemNestedKeyOrderDivergence](../docs/verification/real-dynamodb-2026-12-10/ItemNestedKeyOrderDivergence.json.gz).

- **Which problem of an update with several actions comes first on an item
  that lacks what it uses** (#215, #341; the cases that differ are listed here,
  not asserted). With `zm`, `zy` and `zw` missing, an update with an invalid
  document path (`SET zm.q = :v`: "The document path provided in the update
  expression is invalid for update") and an action that reads a missing path
  (`SET zx = zy`: "The provided expression refers to an attribute that does
  not exist in the item") answers one or the other. minidyn walks the actions
  from the last to the first and checks the target of each before its operand
  (`language.UpdateErrorInWalkOrder`, on the error path only), which matches
  Local on most of the probes (`parity_update_problem_order_test.go`): `SET
  zm.q = zy` is the invalid path, `SET zm.q = zy, c = zw` the missing operand.
  Local's answer for some pairs follows a hash order of the targets instead
  (#341), and minidyn differs on them: `SET zm.q = zy, a = zw` (Local: invalid
  path), `SET zm.q = :v, a = zy` and `SET zm.q = :v, qq = zy` (invalid path),
  `SET zx = zy, zm.q = :v` and `SET zx = zz, zm.q = zy` (missing), `SET zzz =
  zy, zm.q = :v` (missing), `SET zx = zy ADD zm.ss :ss`, `SET zx = zy REMOVE
  zm.q` and `SET zx = zy DELETE zm.ss :ss` (missing), `SET zx = zy, zm[0] =
  :v` (missing), `SET zm.q = zy, zl = list_append(zl, :l)` and `SET zm.q =
  :v, zl = list_append(zl, :l)` (invalid path), `REMOVE zm.q SET zl =
  list_append(zl, :l)` (invalid path), and the three-action updates `SET zl =
  list_append(zl, :l), zx = zy, zm.q = :v` and `SET zx = zy, zl =
  list_append(zl, :l), zm.q = :v` (missing). Everything that needs no item,
  the undeclared names and values, a repeated clause and the overlapping
  paths, is compared (#407).

- **`attribute_type` with a path as the type, its list of valid types, and which
  undefined name or value of an update is named** (`TestE2E_ExpressionTextsDivergence`,
  #473). minidyn follows the texts recorded on real DynamoDB on 2026-12-11, the
  same 10 times out of 10:

  - `attribute_type(a, b)` is rejected with `Incorrect operand type for operator
    or function`, without reading `b`, and a fixed list of types. Local lists
    them in an order that changes from run to run (#341).
  - An unknown type name lists `{S,SS,N,NS,B,BS,BOOL,NULL,L,M}`. Local lists the
    same types in another order.
  - An update with several undefined names or values names the first of the
    text, first among the targets and then among the operands. Local names the
    last. Real DynamoDB was recorded with two target names and with two operand
    values; a mix of them (`SET a = :x, #b = :w` names `#b` on both engines) is
    not recorded, and neither are several undeclared names in a projection,
    where minidyn names the last, as Local does.

  `maskRealTexts` removes these from the texts the other parity tests compare.
- **The pair a projection with three or more paths names** (#435,
  `parity_projection_overlap_test.go`). Two paths of a ProjectionExpression
  where one is the other or lies inside it are rejected with `Two document
  paths overlap with each other; ... path one: [...], path two: [...]`, on all
  five reads, ahead of an unused name and after the reserved words. Local
  walks the paths from the last to the first for an undeclared name and for
  the overlap (the same order as the targets of an update). With two paths it
  names them in the order of the text; with more it names a pair of its own
  that is not always an overlapping pair (`a, b, a` names `[a]` and `[b]`),
  so those texts are compared up to `path one`, and minidyn names the first
  overlapping pair from the first path to the last, as real DynamoDB does
  (#473). Two paths that step into the same parent once
  as a map and once as a list (`a[0], a.b`) are rejected the same way with
  `Two document paths conflict with each other`, in a projection and in the
  targets of an update (`TestE2E_UpdateTargetConflict`), where the same walk
  applies. An overlap or a conflict comes before an unused name or value, on
  UpdateItem and on the Update of a TransactWriteItems alike
  (`TestE2E_UpdateTargetConflictNamesValues`), and, for the Update of a
  TransactWriteItems, before the table and the key of that item
  (`TestE2E_UpdateTargetConflictTransactOrder`, #444, #243).

  **Real DynamoDB (2026-12-10, #341):** always names two paths that overlap, in
  the order of the text, 10 of 10 times. For an update it walks from the last
  path to the first, as minidyn does: all 25 updates tried match. For a
  projection it walks from the first path to the last, so `a, b, a, b` names
  `[a]`, as in minidyn since #473, and `a.b.c, a.b, a` names `[a, b, c]` and
  `[a, b]`. Local's path that does not overlap is Local's own. Record:
  [R3TextOverlap](../docs/verification/real-dynamodb-2026-12-10/R3TextOverlap.json.gz).

A divergence test that asserts each engine passes while both engines do what
its entry says, and fails if either changes. If one fails, minidyn has stopped
following DynamoDB's documented behavior, or Local changed: fix minidyn, don't
loosen the test.

No marker is kept for the `ExclusiveStartKey` at the bound (#153): minidyn
rejects it as Local does, so `TableRangePredicateAtBound` passes.

## Finding new gaps

### Full-response tracing

Most parity tests only compare the values they return. To compare **every**
response field and the final table and index contents as well:

```bash
MINIDYN_E2E_TRACE=report MINIDYN_E2E_TRACE_OUT=/tmp/trace.jsonl go run ./tools/run-e2e -count=1
```

`report` logs differences (and writes one JSON line per diverging test to the
`_OUT` file) and keeps tests green; `strict` fails them. Benign differences
(ARNs, timestamps, set and Scan order, explicit `null`s, number formatting,
index `CREATING` vs `ACTIVE`) are normalized in `trace_test.go`.

### Ignored API surface

```bash
go run ./tools/parity-surface          # operations, request fields and response fields minidyn ignores
go run ./tools/parity-surface -check   # compare with tools/parity-surface/allowlist.txt
```

`-check` (also run by `go test ./tools/...`) fails on a gap missing from the
allowlist, such as a new SDK field after a dependency bump, and on an
allowlisted gap that is now covered, so the list can't go stale.

### Differential fuzzing

`TestE2E_Fuzz` (`fuzz_test.go`, generator in `fuzz_gen_test.go`) runs random
sequences of `PutItem`, `UpdateItem`, `DeleteItem`, `GetItem`, `Query` and
`Scan` (with conditions, filters, projections, a GSI and `ReturnValues`) against
both engines in lockstep. The key layout rotates by seed, so one run covers all
three: `sk` of type S (seed % 3 = 0), N (1) or B (2). With N and B range keys the
GSI ranges over a separate attribute `r` of the other type (B and N), so the
index's key types differ from the table's. Keys are drawn from values that stress
the typed key encoding: N with negatives, `0` and `-0`, decimals, equal spellings
(`1`, `1.0`, `01`, `1e0`) and exponents from `1E-130` to `9.99E+125` (up to 38
digits); B with `0x00`, `0x01` and `0xFF` bytes and values that are prefixes of
each other. `Query` uses them in `<`, `<=`, `>`, `>=`, `=`, `BETWEEN` and
`begins_with` (S and B) conditions, in both directions, with `Limit` and
`ExclusiveStartKey`. It fails at the first response or final table state
that differs, printing the seed, the requests so far and a reproduce command.

A "page until empty" operation (`fuzz_paging_test.go`) walks a `Query` of the
table, a local index or the GSI, or a `Scan` of any of them, with `Limit` 1 to 3
and a random sort key condition or filter, passing each `LastEvaluatedKey` back
until there is none. For each engine the pages must obey `Limit`, the walk must
end and the union of the pages must equal the unpaged result; across engines the
unions must match, and so must every page where the order is defined (a table
`Query`, whose pages must be equal one to one, `LastEvaluatedKey` included, with
no difference accepted). Elsewhere the items are compared as sets, but the number
of pages and the attribute names of each page's `LastEvaluatedKey` must still
match. The only page differences accepted are those of #466 (see "Intentional
divergences"), on an index `Query` with a sort key condition: Local ending early
and losing items that share the index key of its last item, and, only on the
GSI that ranges over the table's sort key (the S layout), one extra empty page
in minidyn after a full last page that ends on the range bound. The generator
no longer drops the range condition of a `Query` with `Limit`.

```bash
go run ./tools/run-e2e TestE2E_Fuzz                       # default: 8 seeds x 40 ops
MINIDYN_E2E_FUZZ_SEEDS=200 MINIDYN_E2E_FUZZ_OPS=120 go run ./tools/run-e2e TestE2E_Fuzz
MINIDYN_E2E_FUZZ_SEED=42 go run ./tools/run-e2e TestE2E_Fuzz   # reproduce one seed
MINIDYN_E2E_FUZZ_KNOWN=1 go run ./tools/run-e2e TestE2E_Fuzz   # explore known areas too
```

By default the generator stays away from open issues (each restriction in
`fuzz_gen_test.go` names its issue), so the run is green and any failure is a
**new** gap: file an issue and add a minimal case to
`parity_fuzz_findings_test.go`. When an issue is fixed, remove its restriction
to widen the fuzzer. `MINIDYN_E2E_FUZZ_KNOWN=1` lifts the restrictions and also
compares error messages, so it fails quickly on known bugs.
