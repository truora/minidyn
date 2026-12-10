# Check each transaction item in its turn: table, key, then the item

**Status:** Accepted

## Context

`TransactWriteItems` in minidyn looks up every table of the request first (`prepareTransact`, in
`server/client.go` and `aws-v2/client/client.go`) and checks keys, the required member of a
`ConditionCheck`, conditions and duplicates only while it applies each item. The ADR
`2026-12-09-validate-the-last-front-end-checks-in-core-in-locals-order.md` says, in its Context: "The
tables, the keys and `ReturnValuesOnConditionCheckFailure` come after the whole walk". That stays true:
nothing is looked up before the walk of the items' expressions, numbers and unused names. What it does
not say is how Local orders the tables and keys among themselves and against the rest of an item.

Probing Local for #450 (cases in `e2e/parity_transact_condition_check_raw_test.go`) shows one loop per
item: table (name check, lookup), key, required member, condition, write, duplicate target. The first
error of the whole request ends it; a cancellation reason (a failed condition, a key of the wrong
type) does not. Probed:
- a `ConditionCheck` with no `ConditionExpression`, then a Put, Update, Delete or ConditionCheck on a
  missing table, or a Put with an invalid or empty table name: Local reports the required member;
- `[Put with no key attribute, Put on a missing table]`: the key error;
- `[Put k0, Put k0, Put on a missing table]`: the duplicate error;
- `[Update with a runtime error, Put on a missing table]`: the runtime error;
- `[Put with a failing condition, Put on a missing table]` and
  `[ConditionCheck with an N-typed key, Put on a missing table]`: the table error;
- an oversized Put or a duplicate pair before a ConditionCheck with no expression: the earlier
  item's error wins (size is part of the walk);
- a failed condition before a ConditionCheck with no expression: the required member (a reason does
  not stop the walk);
- an earlier item's missing table, invalid name or bad key before a later required member, and a
  `ClientRequestToken` mismatch before all of it.
Not probed: TransactGetItems (it already looks up each entry in its turn), and an item with no
`TableName`, which Local reports as a walk error and minidyn as an invalid name; that is a separate
issue (#457), not part of this decision.

## Decision

1. `core.TransactWrite` gets `Table(i int) (*Table, error)`, implemented by each front end (name check,
   `getTable`, error mapping), and `Target`, `Apply` and `Duplicate` receive the table.
   `core.ApplyTransactWrite(n, w, undo)` looks each item's table up in its turn, watches it with the
   undo log, then runs the item as today (key, required member, condition, write, duplicate check). An
   error of the whole request ends the walk at that item. `Rewind` stays in the front end.
2. `prepareTransact` is removed from both front ends; the front ends defer `undo.Release()`.
3. Unchanged: the walk, the `ClientRequestToken` lookup, the emulated failure,
   `ReturnValuesOnConditionCheckFailure` (a minidyn-only divergence, still ahead of the items) and
   `ReturnConsumedCapacity` last, after the apply and rewind (#448).
4. This refines the order of the ADR above and of D13 in `docs/architecture.md`: after the walk, each
   item's table, key and work in turn. The old ADR gets a dated Update note in its Context, next to
   the #449 note; its text is not edited.

The alternatives were considered and rejected:

- **A lookup function parameter on `ApplyTransactWrite`** (as `ReadBatchGet`). One more way to pass
  the same thing; `Table(i)` keeps the front end's lookup with its other per-item methods.
- **Move only the required-member check into `prepareTransact`.** It needs the item's key checked
  first, so it would duplicate the key check, and it leaves the other differences.
- **Keep the up-front lookup and defer a later table error.** Same restructuring with more state, and
  it still cannot place duplicates and runtime errors, which Local reports before a later table.

## Consequences

**Positive.** Every probed order matches Local, in both front ends, from one place in core. The
`checked` map and the second and third table reads per item go away (D6, D10).

**Negative.** `TransactWrite` changes signature, and so does every fake of it in tests. A table is
watched when first reached, so the undo log must be released on every path (deferred). The capacity
snapshot runs before later tables are known and must tolerate a missing one (`tableOrNil` does).

**Neutral.** Error texts do not change, only which one wins. TransactGetItems is unchanged.

## References

- `core/transaction.go` — `ApplyTransactWrite`, `TransactWrite`, `RequireConditionCheckExpression`
- `core/undo.go` — `Undo.Watch`, `Rewind`, `Release`
- `server/client.go`, `aws-v2/client/client.go` — `transactRun.Table`, `TransactWriteItems`
- `e2e/parity_transact_condition_check_raw_test.go` — the pinned cases
- `docs/adr/2026-12-09-validate-the-last-front-end-checks-in-core-in-locals-order.md` — refined here
- `docs/adr/2026-11-07-apply-a-write-completely-or-not-at-all.md` — `prepareTransact` watches the tables
- `docs/architecture.md` — D2, D3, D6, D7, D10, D13
- #243, #345, #448, #449, #450
