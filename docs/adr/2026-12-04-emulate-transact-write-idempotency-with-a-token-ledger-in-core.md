# Emulate TransactWriteItems idempotency with a token ledger in core

**Status:** Accepted

## Context

`TransactWriteItems` takes a `ClientRequestToken`. minidyn validated its length (#319) but applied a
repeated token again (#345), so code that retries with a token could not test its retry path.
This is step 5 of the item-level locking plan.

The
[API reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)
says:

- a token "is valid for 10 minutes after the first request that uses it is completed. After 10
  minutes, any request with the same client token is treated as a new request";
- identical calls "have the same effect as one single call", and "Subsequent `TransactWriteItems`
  calls with the same client token return the number of read capacity units consumed in reading
  the item";
- a changed parameter inside the window is an `IdempotentParameterMismatch` exception;
- a token whose transaction is still in progress gives `TransactionInProgressException`.

DynamoDB Local 3.3.2 (the image of the e2e suite) was probed with raw requests and the SDK; the
outcomes are pinned in `e2e/parity_transact_token_test.go`:

- a repeat with the same parameters answers 200 and applies nothing, even after the item was
  deleted; a different value, an extra item, a reordered item list, a number written `1.0` for `1`,
  a set in another order, an expression with an extra space and `ReturnValuesOnConditionCheckFailure`
  `NONE` against omitted all answer `IdempotentParameterMismatchException`, with the message `""`;
  the order of the attributes of a map, `ReturnConsumedCapacity` and `ReturnItemCollectionMetrics`
  do not matter;
- the mismatch is answered before the items are looked at (a missing table, a missing key and a
  failing condition in the repeat all answer it), but after the validation of each item that needs no
  table, which Local runs first, item by item in request order: an item that sets no operation or
  two operations, an invalid number, an invalid ExpressionAttributeNames value, and the 400 KB limits
  answer their own ValidationException whatever the token (new, used or none) and the repeat
  is not a mismatch (probed: a repeat of `[Put1]` as `[Put1, {}]`, as `[{Put1+Delete2}]`, with a
  number `abc`, and with an empty name value);
- a call that failed (a cancelled transaction, a missing table, a missing key) leaves its token
  free;
- tokens are kept for the whole Local process, across tables;
- a repeat bills two reads of the stored item (5000 byte item: 4; after the item was deleted: 2),
  but one flat 2 per table whatever the number of items;
- the repeat does not extend the window; after 10 minutes Local answers success and applies
  nothing, whatever the parameters (probed at 10:30 and 23 minutes).

## Decision

`core.TransactTokens` is a ledger that each front end's `Client` owns and uses under its lock (D7).
`core` stays free of client state (D13): the front ends map their request shape to
`core.TransactWriteOp` and call the ledger.

- **Order.** In `TransactWriteItems`: item count, token length (#319, unchanged), consumed capacity
  mode, emulated failure, the per-item validation that needs no table (`core.ValidateWriteValues`:
  operations of the item, numbers, names, expression values, sizes), then the token lookup, then the
  remaining item checks. A mismatch beats those, as in Local, and an emulated failure still comes first, so a test can fail a call and retry
  it with its token.
- **Same parameters.** A SHA-256 of the items in order: kind, table, key or item, update and
  condition text, names, values and `ReturnValuesOnConditionCheckFailure`, with numbers, sets and
  expressions as the caller sent them. That is what Local compares, and the two front ends hold the
  same strings. The hash keeps the item boundaries (the item count, then the operations of each item, so an empty
  item or an item that sets two operations is its own request) and tells an empty list, map, set or
  binary value from an absent one. The token,
  `ReturnConsumedCapacity` and `ReturnItemCollectionMetrics` are not part of it.
- **First result.** `TransactWriteItems` returns only consumed capacity, so nothing is stored but the
  fingerprint. Only a call that applied its writes is remembered; failures, cancellations and
  emulated failures are not. A repeat answers success with read capacity per the reference: two
  transactional reads (`capacity.TransactReadUnits`) of the item stored now for each target, summed
  per table, in the repeat's own mode.
- **Clock.** Entries last `core.ClientRequestTokenWindow` (10 minutes) from the moment the call
  completed, and a repeat does not renew them. The clock is a field of the ledger, set per client
  with `aws-v2/client.SetClientRequestTokenClock` and `server.Server.SetClientRequestTokenClock`;
  nil is the wall clock. Tests move time without sleeping. A clock that goes back is tolerated: the
  lookup also compares the entry's expiry with the time it read, and drops the entry when it has
  passed.
- **Memory.** Every call drops the entries that have expired (a queue in order of use). An entry
  is the token (at most 36 characters) and 32 bytes, so memory follows the number of calls of the
  last 10 minutes. `Reset` clears the ledger. There is no cap.
- **Divergences from Local**, each with a per-engine test and an `e2e/README.md` entry: after its
  window a token is a new request (the reference; Local answers success and applies nothing, and
  its test waits eleven minutes, so it is opt-in), and a repeat of several items of one table bills
  two reads of each (the transactions guide; Local bills the table once, as it does the first call).
- `TransactionInProgressException` is not emulated: the client lock runs one call at a time.

The alternatives were considered and rejected:

- **Store and replay the first response.** The output carries nothing but capacity, which the
  reference and Local say a repeat reports as reads, so there is nothing to store.
- **Hash the request bytes.** `aws-v2/client` has no wire bytes, and the two front ends would
  disagree.
- **Normalize numbers and sets before hashing.** Local compares as sent, and a parity case pins it.
- **A package clock.** Clients and parallel tests would share it.
- **Cap the ledger.** Dropping a live token silently breaks the guarantee the feature exists for;
  expiry already bounds the memory.
- **Copy Local's behavior after the window.** It contradicts the reference.

## Consequences

**Positive.** Retry code that uses a token can be tested: replay, mismatch, retry after an emulated
failure and expiry.

**Negative.** Every call with a token hashes its items, and the SDK sets a token on every call, so
`TransactWriteItems` costs a little more (measured by the allocation benchmark). A token older
than 10 minutes is applied again where Local would not. A repeat of several items of one table
reports more read units than Local. Local checks the request's name and value placeholders before
the mismatch; minidyn answers the mismatch first
(`TestE2E_TransactWriteClientRequestTokenMismatchVersusUnusedName`).

**Neutral.** Tokens are per client, so two servers do not share them. `ClearTable` does not
forget them (Local's tokens survive a table delete too).

**Update 2026-12-05 (#392):** a table named by its ARN (#348) is the same table, but the token is
bound to the reference as the request wrote it, as Local does: the name and then the ARN of one
table under one token are other parameters (`IdempotentParameterMismatchException`), while the
ARN twice replays. A replay reports its capacity under the plain table name. Local takes no ARN
in a transaction, so on Local a call by ARN leaves no token (see `e2e/README.md`).

**Update 2026-12-29 (#470):** real DynamoDB binds a token otherwise than Local; see
[follow real DynamoDB for table ARNs and token parameters](2026-12-29-follow-real-dynamodb-for-table-arns-and-token-parameters.md).

## References

- `core/transact_token.go` — the ledger and the fingerprint
- `capacity/table.go` — `WriteTarget.TransactReadUnits`
- `e2e/parity_transact_token_test.go`, `e2e/README.md` — the probes and the divergences
- `docs/architecture.md` — D7, D12, D13
- #345, #319, #224
