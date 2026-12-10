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

DynamoDB Local is the parity reference, but where it disagrees with the
documented behavior of DynamoDB, minidyn follows DynamoDB. Each divergence has
a test that checks it on every run. Except for #153, which still carries a
`knownIssue` marker (see the end of this section), the test asserts each
engine's behavior separately:

- **#417, a key type sent as `""`** (`TestE2E_RawJSONEmptyKeyTypeIsRange`). Local
  reads any key type but `HASH` as a range key, so it creates a table or a
  global index from such a key schema element, and describes the element of the
  index with the key type `UNKNOWN_TO_SDK_VERSION`, a value DynamoDB does not
  have (it documents `HASH` and `RANGE`). minidyn follows Local in creating it
  and describes it as `RANGE`.

- **#181, an update of a key attribute in a TransactWriteItems**
  (`TestE2E_TransactCancellationReasons_UpdateOfKeyDivergence`). Local answers
  a TransactionCanceledException with a single `ValidationError` reason,
  whatever the position of the item and whatever the other items do, so the
  reasons do not line up with the items. minidyn answers one reason per item,
  as it does for every other reason: this one at the item's place, the others
  as they judge. A single-item transaction is the same on both.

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
  everything else in a `BatchGetItem`, `ReturnConsumedCapacity` included (Local ignores an
  invalid one); after the index of a `Query` (Local checks `Limit` first), and after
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
- **#348, a table ARN in `TransactWriteItems` and `TransactGetItems`**
  (`TestE2E_TableARNInTransactions`). DynamoDB Local takes the ARN of a table
  as its name in every operation but these two, where it answers
  `ResourceNotFoundException` ("Cannot do operations on a non-existent table"),
  even for the ARN of a table that exists
  ([awslabs/amazon-dynamodb-local-samples#34](https://github.com/awslabs/amazon-dynamodb-local-samples/issues/34)).
  minidyn follows the API reference, which says of the `TableName` of every
  `Put`, `Update`, `Delete`, `ConditionCheck` and `Get`: "You can also provide
  the Amazon Resource Name (ARN) of the table in this parameter". The region and
  the account of the ARN are not looked at, as in Local. A transaction that
  writes one item through the name and through the ARN is the same item twice,
  and fails as such. Malformed ARNs get Local's answers everywhere else, and a
  `TransactGetItems` does not check the format of a name, an ARN included
  (`TestE2E_TableARNMalformed`).
- **#348 with #345, a table ARN under a `ClientRequestToken`**
  (`TestE2E_TransactWriteClientRequestTokenNameThenTableARN` is a parity case:
  the name and then the ARN of one table under one token answer
  `IdempotentParameterMismatchException` on both engines, so the token is bound
  to the reference as written). `TestE2E_TransactWriteClientRequestTokenTableARNDivergence`
  asserts each engine for the ARN first: Local answers the missing table to the
  call by ARN and keeps no token, so the name after it applies (`OK`) and the
  ARN twice is a missing table twice; minidyn takes the ARN and remembers the
  token, so the name after it is the mismatch and the ARN twice replays, with
  the capacity under the plain table name.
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
- **#338, `CONVERT` as an attribute name**
  (`TestE2E_ConvertIsReservedOnlyInMinidyn`). `CONVERT` is on the
  [list of reserved words](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ReservedWords.html),
  but DynamoDB Local takes it as a name in every kind of expression. The other
  571 words of the list are rejected by both. minidyn follows the documentation:
  `Attribute name is a reserved keyword; reserved keyword: convert`, at any step
  of a path.
- **#140, an expression with names and values over 1 MiB**
  (`TestE2E_ExpressionSubstitutionVariablesOver1MiB`). DynamoDB Local rejects an
  expression whose text, `ExpressionAttributeNames` and `ExpressionAttributeValues`
  add up to over 1 MiB (1048576 bytes) with `Invalid FilterExpression: Expression
  size has exceeded the maximum allowed size;` (the label of the expression, no
  size). The [Constraints page](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Constraints.html#limits-expression-parameters)
  limits an expression string to 4 KB and "all substitution variables in an
  expression" to 2 MB, and says nothing of 1 MiB. minidyn follows the
  documentation: it rejects `ExpressionAttributeNames` or
  `ExpressionAttributeValues` over 2 MiB (Local's text, `ExpressionAttributeValues
  exceeds max size`, at the same place and the same limit) and accepts a request
  below it. A request whose two maps are each below 2 MiB but together over it is
  accepted too: Local rejects it only through the 1 MiB rule. The test asserts the
  success on minidyn and the error on Local.
- **#153, `LastEvaluatedKey` at the end of the sort key range**
  (`TestE2E_FuzzFindings/QueryLimitEndsAtRangeEnd`). When a `Query` page fills
  at `Limit`, DynamoDB Local leaves out `LastEvaluatedKey` if the last item
  read sits exactly on the inclusive end of the sort key range. minidyn always
  returns it, as the [Query API reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html)
  describes: hitting `Limit` stops the operation "and returns ... a key in
  `LastEvaluatedKey`", an empty `LastEvaluatedKey` means "there is no more
  data to be retrieved", and a present one "does not necessarily mean that
  there is more data". Copying Local would also break that contract: on a
  global secondary index whose range key is the table's sort key, Local
  omitted the key while items sharing that sort key were still unread, so a
  caller paging until `LastEvaluatedKey` is empty would miss them. The cost is one extra, empty page when a range ends
  exactly at a page boundary. The single-call fuzz Query avoids the case (see
  `fuzz_gen_test.go`); the fuzzer's paging walk (`fuzz_paging_test.go`) covers it
  by comparing whole walks, allowing only this difference.
  The same key is rejected by Local when used as an `ExclusiveStartKey` on a
  table (`TestE2E_StartKeyValidation/TableRangePredicateAtBound`), but Local
  never hands it out. minidyn accepts it and returns an empty page, so a paging
  loop never fails on a key minidyn returned.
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
  Verifying the behavior against real DynamoDB is tracked in #224.
- **`ReturnConsumedCapacity` outside `INDEXES`, `TOTAL` and `NONE`**
  (`TestE2E_ConsumedCapacityInvalidMode`). DynamoDB Local accepts any value
  and answers as if it were `NONE`, on every operation (reads, writes,
  batches and transactions). minidyn rejects it with a
  `ValidationException` ("Member must satisfy enum value set: [INDEXES, TOTAL,
  NONE]"), but only when nothing else in the request would fail: a failing
  condition or an update that fails when it is evaluated is what both report
  (`TestE2E_ConsumedCapacityInvalidModeAfterOtherFailures`, #243). A
  `BatchWriteItem` reports it right before its writes and a
  `TransactWriteItems` once its writes and conditions have passed, before
  it commits, so an invalid item, a missing table, a failing condition, an
  unused name, a duplicate target or too many items is what both report
  (`TestE2E_BatchTransactWriteCapacityModeIsCheckedLast`, #448). A
  `ClientRequestToken` replay with an invalid value is rejected too, as the
  replay reports capacity (unit tests). It is the answer, as the
  [Query reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html)
  requires for `ReturnConsumedCapacity` ("Valid Values: `INDEXES | TOTAL |
  NONE`"; the value is case sensitive, so `total` is
  invalid). The test asserts the error on minidyn and the silent success on
  Local.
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
  message text of the nested path is taken from the documented shape, and
  verification against real DynamoDB is tracked in #224.
- **An `X-Amz-Target` that is not `DynamoDB_20120810.<Operation>`**
  (`TestE2E_TargetPrefix`, #408). minidyn answers every such target (a wrong
  service prefix like `Foo_2012.ListTables`, `a.b.ListTables`, `.ListTables`
  or the wrongly cased `dynamodb_20120810.ListTables`, an old version, an
  unknown operation, and a missing, empty or dot-less target) with 400
  `UnknownOperationException` ("An unknown operation was requested."), and any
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
  and `message`, which the test normalizes. Verification against real
  DynamoDB is tracked in #224.
- **A `null` entry in the `TransactItems` of `TransactWriteItems`**
  (`TestE2E_TransactWriteNullEntry`). DynamoDB Local answers `500
  InternalFailure` ("The request processing has failed because of an unknown
  error, exception or failure"), whatever the position of the entry, and
  applies nothing. A server error tells the caller nothing and invites a retry
  of a request that can never work, while the
  [TransactWriteItems reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)
  says each `TransactWriteItem` must set exactly one of `ConditionCheck`,
  `Put`, `Update` and `Delete`. minidyn answers a `ValidationException` with
  the text Local gives an item that sets no operation ("Invalid Request:
  TransactWriteRequest should contain Delete or Put or Update request"). The
  test asserts the 400 on minidyn and the 500 on Local. A `null` entry in
  `TransactGetItems` is not a divergence: Local rejects it as a
  `ValidationException` ("Value null at 'transactItems' failed to satisfy
  constraint: Member must not be null"), and so does minidyn. Verification
  against real DynamoDB is tracked in #224.
- **An empty `ClientRequestToken` in `TransactWriteItems`**
  (`TestE2E_TransactWriteEmptyClientRequestToken`). DynamoDB Local accepts a
  token that is set and empty ("") and applies the transaction. The
  [TransactWriteItems reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)
  gives `ClientRequestToken` "Length Constraints: Minimum length of 1. Maximum
  length of 36", so minidyn rejects it with a `ValidationException` ("Value ''
  at 'clientRequestToken' failed to satisfy constraint: Member must have
  length greater than or equal to 1"), at the same place as the length check,
  right after the item count. An omitted token is not affected: the SDK fills
  one in when it is nil. The test asserts the error on minidyn and the
  success on Local; the 36 character maximum is a plain parity case
  (`TestE2E_TransactWriteClientRequestToken`). The exact text of real DynamoDB
  is unverified (#224).
- **`ClientRequestToken` idempotency of `TransactWriteItems` (#345)**
  (`TestE2E_TransactWriteClientRequestTokenReplay`, `...Mismatch`,
  `...IgnoresCallLevelOptions`, `...IsKeptOnlyOnSuccess`, `...ReplayBillsReads`
  are plain parity cases: both engines replay a token with the same parameters,
  answer `IdempotentParameterMismatchException` with an empty message for other
  ones, leave a token free after a call that applied nothing, and bill a repeat
  of one item as two reads of it). Three differences remain, each with a
  per-engine test (the third is the last sentence below):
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
  parity cases use a token no other test uses. Real DynamoDB is unverified
  (#224). Local validates each item that needs no table before it looks the token
  up, item by item (an item that sets no operation or two, an invalid number,
  an empty name value, an item over 400 KB), so a repeat with such an item is
  that ValidationException, not a mismatch, in both engines
  (`...Mismatch` cases `EmptyItemAppended`, `TwoOperationsInOneItem`,
  `NumberBeforeALaterEmptyItem`, `EmptyItemBeforeALaterNumber`,
  `EmptyNameValue`). Two request-level checks of the expressions still come
  before the token in Local and after it in minidyn: an unused name
  (`TestE2E_TransactWriteClientRequestTokenMismatchVersusUnusedName`) and a
  placeholder key without its `#` or `:` (`ExpressionAttributeNames contains
  invalid key: Syntax error`); minidyn answers the mismatch first.
- **Transactional `ConditionCheck` billing**
  (`TestE2E_ConsumedCapacityConditionCheck`). DynamoDB Local bills 2 x the
  read units of the checked item (20 KB item: 10). The
  [transactions guide](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html#transaction-capacity-handling)
  only says that "DynamoDB performs two underlying reads or writes of every
  item in the transaction" and does not say which a `ConditionCheck` is, so
  minidyn keeps its approximation: 2 x the write units of the key (2). The
  test asserts both numbers.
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

  Each test asserts both numbers. Verifying them against real DynamoDB is
  tracked in #224.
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
- **`Scan` of a `KEYS_ONLY` or `INCLUDE` index**
  (`TestE2E_ScanOnProjectingIndexBillsIndexEntry`). DynamoDB Local bills the
  consumed capacity of a `Scan` of such an index (global or local) by the whole
  table items: four items of about 5 KB give 2.5 units, where a `Query` of the
  same index bills 0.5, the size of the entries. minidyn bills the entries in
  both, as the
  [GSI guide](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GSI.html#GSI.ThroughputConsiderations)
  sizes an index read by "the sum of all projected attributes". The test
  asserts each engine's number. Verifying the behavior against real DynamoDB is
  tracked in #224.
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
  `UpdateItem` of another attribute of one is rejected on both, with the same
  text. The test
  asserts each engine's index contents. The empty-value case is a parity test
  (`EmptyValueIsSkipped`); the test covers an empty string, not an empty
  binary.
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
  index is rejected on both engines with "Size limit exceeded" and a delete
  succeeds. Both tests assert each engine's outcome.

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
- **Requests DynamoDB Local answers with a 500** (`InternalFailure`).
  minidyn rejects them with a `ValidationException`, since a 500 says nothing
  about what is wrong with the request, and each has a test that asserts each
  engine's answer. A `BillingMode` outside `PROVISIONED` and `PAY_PER_REQUEST`
  gets the enum message of the API reference, on `UpdateTable`
  (`TestE2E_UpdateTableInvalidBillingMode`) and on `CreateTable`
  (`TestE2E_CreateTableInvalidBillingMode`). Capacity for a global secondary
  index of an on-demand table gets DynamoDB's "One or more parameter values
  were invalid: ProvisionedThroughput should not be specified for index: ...
  when BillingMode is PAY_PER_REQUEST"
  (`TestE2E_UpdateTableIndexCapacityOnDemand`), and going back to provisioned
  with an index that has no capacity gets "No provisioned throughput specified
  for the global secondary index"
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
- **A null member of a Binary Set** (`TestE2E_NullBinarySetMember`). DynamoDB
  Local rejects a null member of a String Set ("An string set may not have a
  null string as a member") and of a Number Set ("A value provided cannot be
  converted into a number") with a `ValidationException`, in a written item
  and in the value of an expression, nested ones included
  (`TestE2E_NullSetElements`). For a Binary Set it answers a 500
  `InternalFailure`, and it does so before any other check of the request: a bad
  number, an empty set or a duplicate member anywhere in the value, before or
  after the null, gives the same 500. minidyn rejects it with a
  `ValidationException` ("One or more parameter values were invalid: A binary
  set may not have a null binary as a member"), a choice of ours since the
  documentation names no error for it, and also ahead of every other problem of
  the value. The test asserts each engine's answer. The SDK cannot send a null
  member: the cases rewrite the request body on the wire.
- **Capacity for a new global secondary index of an on-demand table**
  (`TestE2E_GlobalIndexCapacityOnDemandCreate`). DynamoDB Local accepts it:
  `CreateTable` stores the capacity (even `0`) and an `UpdateTable` that
  creates the index drops it. The API reference says capacity must not be
  given for a `PAY_PER_REQUEST` table, and DynamoDB answers an index that has
  it with "One or more parameter values were invalid: ProvisionedThroughput
  should not be specified for index: ... when BillingMode is PAY_PER_REQUEST",
  the text minidyn gives on both calls, leaving no table or index behind. A
  provisioned table needs at least 1 on each side of an index's capacity, as
  Local says, on `CreateTable` and on `UpdateTable`. Since Local has no such
  check, minidyn's error comes after every check Local makes (#388): on
  `CreateTable` after all the indexes, the unused attribute definitions and the
  limits of the table, on `UpdateTable` after the new index's checks and the
  table settings. A request Local rejects gets Local's error from both engines
  (`TestE2E_CreateTableOnDemandIndexCapacityOrder`,
  `TestE2E_UpdateTableOnDemandIndexCapacityOrder`), and only one Local accepts
  gets this one (`TestE2E_OnDemandIndexCapacityRejectedLast`).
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
  one kind. Verifying the behavior against real DynamoDB is tracked in #224.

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
  overlapping pair of its walk. Two paths that step into the same parent once
  as a map and once as a list (`a[0], a.b`) are rejected the same way with
  `Two document paths conflict with each other`, in a projection and in the
  targets of an update (`TestE2E_UpdateTargetConflict`), where the same walk
  applies. An overlap or a conflict comes before an unused name or value, on
  UpdateItem and on the Update of a TransactWriteItems alike
  (`TestE2E_UpdateTargetConflictNamesValues`), and, for the Update of a
  TransactWriteItems, before the table and the key of that item
  (`TestE2E_UpdateTargetConflictTransactOrder`, #444, #243).

A divergence test that asserts each engine passes while both engines do what
its entry says, and fails if either changes. If one fails, minidyn has stopped
following DynamoDB's documented behavior, or Local changed: fix minidyn, don't
loosen the test.

#153 works the other way. Its case compares the two engines and fails because
they differ, so it keeps `knownIssue: "#153"` even though the issue is closed.
The harness treats the marker like any other: a skip links to the issue. If that
test ever reports that the issue "appears FIXED", minidyn has stopped following
DynamoDB's documented behavior: fix minidyn, don't remove the marker.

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
`Query`). Elsewhere the items are compared as sets, but the number of pages and
the attribute names of each page's `LastEvaluatedKey` must still match. The only
page differences accepted are those of #153 (see "Intentional divergences"): a
full last page of a `Query` with a sort key condition that ends on the range
bound, with a key in minidyn and none in Local, followed by one empty page in
minidyn; and, on an index, Local ending early and losing items that share the
index key of its last item.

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
