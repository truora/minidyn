# Validate the last front-end checks in core, in DynamoDB Local's order

**Status:** Accepted. Where it places `ReturnConsumedCapacity`, `ReturnValues` and
`ReturnValuesOnConditionCheckFailure` it is superseded by #463: they are checked first, as real
DynamoDB does (see `docs/architecture.md`, "Request enums").

## Context

Four checks still ran in the front ends, ahead of `core`, in an order DynamoDB Local does not use
(D3, D12; #243): the names and values an expression does not use, the placeholder keys of a
transaction's items, `ReturnConsumedCapacity`, and, for UpdateItem, the legacy parameters. Probing
Local with the parity cases of `e2e/parity_validation_order_test.go` and
`e2e/parity_transact_expression_turn_test.go` showed:

- Local walks the items of a TransactWriteItems in request order, and for each one checks the
  operation count, the empty maps, the placeholder keys, the numbers and values, then the item's own
  expressions (syntax, static checks, undefined placeholders, update targets that overlap or
  conflict), then the names and values it does not use. The tables, the keys and
  `ReturnValuesOnConditionCheckFailure` come after the whole walk.
- Local does not look at `ReturnConsumedCapacity` at all, on any operation, and does the work.
- An UpdateItem with `AttributeUpdates` and an expression sent as `""` fails with that expression's
  "can not be empty" error; minidyn answered its own legacy rejection.
- #438: an UpdateItem with no `UpdateExpression` is valid in Local (a condition only, or a key
  only) and was rejected by minidyn.

**Update 2026-12-09 (follow-up to #449, review of #449):** this ADR has three slips, two in this
Context and one in the Decision, which the text keeps. (1) UpdateItem's legacy parameters already
ran in `core.Table.Update` before #449; the check of UpdateItem that moved from the front ends into
`core` was its names or values sent as `{}` (`validateEmptyMaps`), which neither this Context nor
the Decision names. (2) `ReturnValuesOnConditionCheckFailure` is not something Local checks after
the walk: Local does not validate it in a TransactWriteItems at all, and only minidyn checks it,
after the walk and the `ClientRequestToken` lookup
(`TestE2E_TransactReturnValuesOnConditionCheckFailureInvalidValue`). (3) Decision 2 names the
removed per-item calls wrongly: they were `validateExpressionAttributes`, not
`validateExpressionKeys`, which both front ends still use for the ProjectionExpression of a
TransactGetItems.

**Update 2026-12-09 (follow-up to #449):** a ConditionCheck with no ConditionExpression, which a
raw request can send, is Local's required-member error once the item's table and key are fine; both
front ends answer it the same way (`core.RequireConditionCheckExpression`). One case differs
(#450): minidyn looks every table up first, so the missing table of a later item is reported before
that error.

**Update 2026-12-10 (#450):** the case above is fixed, and the order of the tables and keys is
refined. The sentence "The tables, the keys and `ReturnValuesOnConditionCheckFailure` come after
the whole walk" stays true, but those do not come as three passes: after the walk Local handles the
items one at a time (table, key, required member, condition, write, duplicate target), and so does
minidyn now, with the table looked up in the item's turn (`core.TransactWrite.Table`). See
`2026-12-09-check-each-transaction-item-in-its-turn.md`.

## Decision

1. The unused names and values are checked in `core`, after the expression's own problem. A
   transaction item's expressions and then its unused names and values are checked in
   `core.ValidateWriteValues`, in the item's turn, as one error (`inItemTurn`,
   `core.IsInItemTurn`). The front ends report it after the `ClientRequestToken` lookup, so a
   repeated token with other parameters is still an `IdempotentParameterMismatchException` first,
   as the API reference says (D1;
   `TestE2E_TransactWriteClientRequestTokenMismatchVersusUnusedName`). A native matcher or updater
   is a Go function, not DynamoDB syntax, so `core.LabeledWriteExpressionsFor` marks it and the walk
   does not parse its text.
2. The walk of a transaction checks each item's placeholder keys once, at Local's position. The
   front ends' per-item `validateExpressionKeys` calls were removed. The core operations
   (`Put`, `Update`, `Delete`) check the keys again when the item is applied, which cannot fail by
   then because the walk already accepted them. `core.ValidateExpressionAttributes` is gone: a
   BatchGetItem's front ends keep `core.ValidateProjectionAttributes` (#446).
3. `ReturnConsumedCapacity` outside `INDEXES`, `TOTAL` and `NONE` stays rejected, as the docs say
   (D1; documented in `e2e/README.md`), "but only when nothing else in the request would fail".
   Local never checks it. PutItem, UpdateItem and DeleteItem check it right before the write, after
   the condition and the evaluation of the update; reads report it after the read answered;
   BatchWriteItem and TransactWriteItems still read it before the items (#448). D12 changes
   accordingly: the value is no longer the first or the last check of every operation.
4. In UpdateItem an expression sent as `""` is that expression's error and wins over the legacy
   parameters. A legacy parameter next to a non-empty expression is Local's own "Can not use both
   expression and non-expression parameters" error, which lists only the non-empty expressions, and
   a legacy parameter alone stays minidyn's rejection. PutItem and DeleteItem with `Expected` next
   to a `ConditionExpression` keep minidyn's text (#447).
5. An UpdateItem with no `UpdateExpression` is accepted (#438): `Table.Update` skips the
   interpreter, so the item is created with its key or left as it is, and ReturnValues, the
   condition and the capacity work as for any update. An expression sent as `""` is still an error.

The alternatives were considered and rejected:

- **Accept an invalid `ReturnConsumedCapacity` like Local.** It contradicts the API reference
  (D1).
- **Keep the unused check in the front ends.** Two copies, and the order depends on the front end
  (D2).
- **Report an item's unused names before the `ClientRequestToken` lookup.** It matches Local, but
  the API reference says a token that was used with other parameters is rejected.

## Consequences

**Positive.** One implementation, in Local's order for the single-item writes and the transaction
walk; a valid request allocates nothing for any of it (D6,
`TestValidateWriteValuesAllocationFree`).

**Negative.** An invalid `ReturnConsumedCapacity` on a write is rejected after the condition ran,
so a rejected Put or Update does the work up to the write and rolls the update back. Open
divergences: #444 is fixed here (its cases pass); #446 (BatchGetItem pre-check), #447 (`Expected`
next to a `ConditionExpression` on Put and Delete), #448 (`ReturnConsumedCapacity` on batch and
transaction writes).

**Neutral.** `core.ValidateExpressionAttributes` is removed from the exported surface of `core`,
which is not a supported public API.

**Update 2026-12-09 (#447):** PutItem and DeleteItem now answer Local's mixed-parameter error too,
and an empty expression wins over their legacy parameters as it does in UpdateItem, through the
shared `validateWriteLegacyParameters` (renamed from `validateUpdateLegacyParameters`); the
parameters in that error are listed as Local does, `AttributeUpdates`, `Expected`,
`ConditionalOperator`, which also corrects UpdateItem's order.

**Update 2026-12-09 (#448):** point 3 no longer has an exception. A BatchWriteItem reports an
invalid `ReturnConsumedCapacity` after the whole batch validated and the emulated failure, right
before its writes; a TransactWriteItems reports it once its writes and conditions have passed and
before it commits (the undo log rewinds them), so a transaction condition failure
(`TransactionCanceledException`) wins. A `ClientRequestToken` replay with an invalid value is
rejected as well, because the replay's answer reports capacity, while Local replays it. The emulated
failure now comes before the value on these two operations, as on the others. Open divergence left:
#446.

**Update 2026-12-09 (#446):** the BatchGetItem exception is gone, so #446 is fixed.
`core.ValidateProjectionAttributes` and the front ends' calls are removed, and so are both front
ends' `validateExpressionKeys` and `validateProjectionAttributes` wrappers, which the note above
says TransactGetItems still used: a TransactGetItems item calls `core.ValidateReadProjection`. A
BatchGetItem is checked in Local's order: first of all, ahead of the legacy parameters and of
`core.ValidateBatchGetKeys`, the names sent with no projection, in any entry
(`core.ValidateBatchGetNamesNeedProjection`, which the parity cases found; it was in the first pass
of `ReadBatchGet` before). Then `core.ReadBatchGet` checks each table and its keys, and then, entry
by entry, the names sent as `{}`, the keys of the names, the projection and its unused names (the
checks of `core.ValidateReadProjection`, which GetItem and each TransactGetItems item use as well).
A missing table or a bad key in any entry is reported
ahead of the projection of an earlier one (`TestE2E_BatchGetUnusedNames`). The unused-name error
now carries its keys as detail (` | keys: #u`), as the other operations' does, and a name is used
when it is a token of the projection (`#a` is not used by `#ab`), as in Local
(`TestE2E_UnusedNameIsAToken`).

## References

- `core/table.go` — `ValidateWriteValues`, `inItemTurn`, `LabeledWriteExpressionsFor`, the
  `ReturnConsumedCapacity` check of `Put`, `Update`, `Delete`
- `core/legacy_parameters.go` — `validateUpdateLegacyParameters`
- `e2e/parity_transact_expression_turn_test.go`, `e2e/parity_write_capacity_after_failures_test.go`
- `docs/architecture.md` — D3, D12, D13
- #243, #438, #444, #446, #447, #448
