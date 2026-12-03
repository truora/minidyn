# Reject an item over 400 KB where DynamoDB Local does, and size an update once

**Status:** Accepted

## Context

DynamoDB limits an item to 400 KB (409600 bytes): the UTF-8 bytes of its attribute
names plus the size of its values (developer guide, "Item sizes and formats").
minidyn stored larger items, so code that passed against it failed in production
(#320). `capacity.Size` already estimated an item's size for consumed capacity, with
the rules of the guide, and DynamoDB Local's boundary matches it for every value type
(probed: strings, binary, numbers, booleans, null, lists, maps, sets, multi-byte
names and values; an item of exactly 409600 bytes is stored, one byte more is not).

Local reports the error in two texts: "Item size has exceeded the maximum allowed
size" for a PutItem, a BatchWriteItem and the Put of a TransactWriteItems, always as
an error of the whole request, and "Item size to update has exceeded the maximum
allowed size" for an UpdateItem and the Update of a TransactWriteItems. The update
text has two sources in Local. A first check adds up the target names and the values
of the SET and ADD actions and fails when they are over 409600 bytes by themselves,
before the condition and before the unused names and values; in a transaction it
fails the whole request. A second check sizes the item the update would store, after
the condition passed and the update ran; in a transaction it is the `ValidationError`
reason of the item.

## Decision

`core` rejects a put over the limit right after the numbers and sets of the item
(`validateItemSize`), in `Table.Put`, `validateBatchValues` and `ValidateWriteValues`,
so it comes before the key, index key, placeholder and condition checks and fails the
whole request, as in Local. `Table.Update` sizes the item it would store
(`validateUpdatedItemSize`) after the update ran and before the index keys of the
result; `validationFailure` gives it the `ValidationError` cancellation code. The
size is `docsize.ItemSize`, which `capacity.Size` now calls, so one function sizes
items for the limit and for consumed capacity. It walks the `types.Item` itself (no
DynamoDB-JSON copy, no base64), so sizing a 400 KB item allocates nothing. The
Put of a `TransactWriteItems` is sized once, by `ValidateWriteValues`;
`Table.PutInTransaction` does not size it again.

The value bound to an expression placeholder is sized as Local does
(`validateExpressionValuesSize`, #320): only a top-level list or map, as an item (a list
counts its elements, a map its names and values, no overhead of their own), over 409600
bytes gives "ExpressionAttributeValues contains invalid value: Item size has exceeded the
maximum allowed size for key :v". A string, a binary and a set are not checked. Local has
no stable order between the size and the numbers and empty sets when one request has
both, in different values or inside one value (it gave either error from run to run,
#341), so minidyn checks the numbers and the sets first and the size second. Sizing a
value no one had validated also cost time and memory (`1e1000000` inside a list is sized
as a `big.Rat`), and a nil member of a binary set lost precedence to the size. Which of
several invalid values Local reports is not stable either (#341).

The first check of Local's update is not reproduced: only the second, which is the
property the issue asks for (the resulting item). The difference shows only when an
update's own values are over 400 KB, and only in three places: a failing condition,
an unused name or value and a transaction report their own error in minidyn, where
Local reports the size. It is an intentional divergence, asserted by
`TestE2E_ItemSize_UpdateValuesDivergence`.

The alternatives were considered and rejected:

- **Reproduce the first check.** It sums the target names and the values of the SET
  and ADD actions, but the rule for operands of functions (`if_not_exists`,
  `list_append`) and for `DELETE` (not counted) was probed only in part. Copying it would encode
  guesses about a rule that no document states, for an input no real caller sends.
- **Size only the item stored.** It would leave Put-family errors with another text
  and position than Local's.

## Consequences

**Positive.** An item over 400 KB fails in minidyn as in DynamoDB, with Local's
texts, in the same position among the other checks, and `UpdateItem` fails on the
item it would store, so an update that grows an item over the limit is caught.

**Negative.** Every put and update sizes its item, an extra walk over the item. A
test that stored an item over 400 KB now fails, which is the point of the change.
The divergence above remains.

**Update 2026-12-02 (#377):** the divergence no longer remains. The first check of
Local's update is reproduced (`validateUpdateOperandsSize`, called by
`Table.ValidateUpdateLimits` and by `ValidateWriteValues`), after probing the rule
that the Decision called unknown: it adds up, for each SET and ADD action, the UTF-8
bytes of the names of the target path (each name once, a list index nothing) and the
size of every value placeholder of the operand, each time it appears, with the item
size rules (a list or a map is 3 bytes plus 1 per element and its content); the
operands of `if_not_exists`, `list_append` and `+`/`-` count, a path operand does not,
and REMOVE and DELETE count nothing, nor do the values of DELETE or of the condition.
It comes after ReturnValues, the key, the numbers and sets of the values, the names of
`ExpressionAttributeNames` and the update expression's own errors (syntax, undeclared
names and undefined values, operand counts), and ahead of the unused names and values,
every check of the condition, `ReturnValuesOnConditionCheckFailure` and the key
attributes an update may not target. In a `TransactWriteItems` it fails the whole
request, in the order of the items. `TestE2E_ItemSize_UpdateValuesDivergence` became the
parity tests `TestE2E_ItemSize_UpdateOperands*`. An attribute name over 50000 bytes in an
item is now a ValidationException from 65536 bytes (#344), which the paragraph below
and `TestE2E_AttributeName_LongItemNameDivergence` cover.

**Neutral.** `calculate-size` now imports `types`. Local fails with a 500 on an
attribute name of over 50000 bytes (a limit of its JSON parser, not DynamoDB's,
#344; an intentional divergence, asserted by
`TestE2E_ItemSize_LongAttributeNameDivergence`) and answers a duplicate-key
transaction with the size reason first when the update grows an item; minidyn
does neither.

## References

- `core/item_size.go` — the limit, the texts and the three checks: `validateItemSize`,
  `validateUpdatedItemSize` and `validateExpressionValuesSize`
- `calculate-size/item.go` — `ItemSize`
- `e2e/parity_item_size_test.go` — the parity cases and the divergence
- `e2e/parity_item_size_update_values_test.go` — the early size check of an update (#343)
- `docs/architecture.md` — D3
- #320
