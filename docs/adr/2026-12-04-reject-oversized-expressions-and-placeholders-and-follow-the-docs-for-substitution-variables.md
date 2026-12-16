# Reject expressions over 4096 bytes and placeholders over 255 where DynamoDB does, and let substitution variables reach 2 MB

**Status:** Accepted

## Context

The developer guide (Constraints, "Expression parameters") limits an expression
string to 4 KB, a single expression attribute name or value placeholder to 255
bytes, and "all substitution variables in an expression" to 2 MB, "the sum of the
lengths of all `ExpressionAttributeNames` and `ExpressionAttributeValues`". minidyn
enforced none of them (#140), so code that passed against it failed in production.
#362 found a related text: for an empty key of either map, DynamoDB Local says
`The expression attribute map contains an empty key;` and minidyn said
`Syntax error; key: ""`.

Probed on DynamoDB Local 3.3.2 (`amazon/dynamodb-local:latest`), raw HTTP, fresh
container; the exact requests are in the pull request:

- **Expression size.** 4096 bytes pass and 4097 fail, in every kind (Condition,
  Update, Filter, KeyCondition, Projection), counted in bytes with trailing
  whitespace included. The text is `Invalid <Label>: Expression size has exceeded the
  maximum allowed size; expression size: N` for a condition, a filter and a key
  condition, and the same without ` expression size: N` for an update and a
  projection. It is the first check of that expression: before its syntax, its
  undeclared names, its undefined values and its operands, and before the unused
  names and values of the request. A request checks its expressions one at a time,
  each in full (D3): a write's update before its condition, a Query's filter, then
  projection, then key condition. A GetItem, BatchGetItem and TransactGetItems check
  the projection before the key (the batch after the keys); a TransactWriteItems
  checks it for each item after the numbers of the expression values, the entries of
  `ExpressionAttributeNames` (#344) and the 2 MiB of the maps, and before the table, the
  keys, the numbers and the size of the item and the size of an update's operands (#343).
  An UpdateItem checks its update expression after those and before the operands. The
  placeholder keys come before all of them, in an UpdateItem and in each item of a
  transaction, which Local checks item by item: operation count, keys, numbers, sizes. An
  item with no expression has its names and values skipped there (keys, numbers, sizes) and
  is rejected for them after every item, ahead of their own numbers and sizes (probed with
  the Update, Put and Delete of a transaction and with UpdateItem); its Item or Key is still
  checked.
- **A blank expression.** Only a missing or empty text is no expression. A text of whitespace
  is one: Local checks its size (5000 spaces fail with the expression-size text of that
  expression, 4096 do not), reads one space as a syntax error, and does not call names sent
  with it "without an expression" (probed with 5000 spaces on a Put, Update, Delete, Get,
  Query, Scan, BatchGetItem and the members of both transactions, and with names on a Put,
  Delete, Get, BatchGetItem and the members of both transactions).
- **Placeholder length.** A key of 255 bytes, its `#` or `:` included, passes; 256
  fails with `ExpressionAttributeNames contains invalid key: The expression attribute
  map contains a key that is too long; size of key: 256` (the values' text has no
  size). It comes in the pass over the keys: empty, too long, then syntax.
- **Empty key.** `ExpressionAttributeNames contains invalid key: The expression
  attribute map contains an empty key;` and the same for the values, on every
  operation that takes them (Get, Put, Update, Delete, Query, Scan, BatchGetItem and
  the members of TransactGetItems and TransactWriteItems), at the place of the key
  syntax check. A map with no expression to use it gets "can only be specified when
  using expressions" first. A GetItem has no values.
- **2 MiB.** Names and values over 2097152 bytes each (a key counted with its value)
  fail with `ExpressionAttributeNames exceeds max size` and `ExpressionAttributeValues
  exceeds max size`, after the keys and the numbers of the values and before every
  expression; the names come first.
  A string and a binary count by their bytes (a binary is not counted in base64) and the members
  of a string or binary set add up, with no overhead for a set; a value of 2 MiB and one byte
  is rejected and one of exactly 2 MiB is not. A number, and each member of a number set, counts
  by the length of its text, an intentional divergence (D1): Local counts it by a shorter encoded
  size, so a number set of 2.2 MB of text is rejected here and passes Local's check
  (`TestE2E_ExpressionValuesNumberSetSize`). The check comes after the entries of
  `ExpressionAttributeNames`, so a name over 65535 bytes reports that first, and after the
  primary key of a PutItem.

  **Update 2026-12-05 (#402):** a number is now counted by DynamoDB's encoded size, so the
  divergence above is gone. Local counts one byte per pair of digits, paired from the decimal
  point and trimmed of the zeros at both ends, plus one, and one more if negative, never more than
  21 bytes; zero is one byte (probed on 100 numbers and at the 2 MiB boundary).
- **1 MiB.** Local also rejects, after an expression parsed and its placeholders
  were found, a request whose expression text, names and values add up to over 1 MiB
  (1048576 bytes), with the expression-size text of the expression and no size
  (probed with strings of 1000000 and 1048576 bytes). No document says it. It makes
  Local reject a request that the 2 MB of the guide allows.

## Decision

`interpreter.CheckExpressionSize` is the first step of every expression's check
(`ValidateExpressionsInOrder`, `ValidateSearchExpression`, `CheckProjection`), so each
entry point reports it first and the front ends only have to let it come: their
pre-check of unused names and values skips them when an expression is oversized
(`interpreter.HasOversizedExpression`). `ValidateWriteValues` checks the expressions
of every item of a `TransactWriteItems` (`WriteValues.Sized`) after its operation count,
its placeholder keys, the numbers and sets of its values, the entries of its names and their
2 MiB, and before its item or key. Each item of a `TransactGetItems` is checked like a
GetItem, ahead of its key: the placeholder keys, the entries of the names, their 2 MiB and the
size of the projection (`core.ValidateReadExpressions`). `interpreter.PlaceholderKeyProblem` is the one check of a key,
used by `core`'s Query, Scan, PutItem, DeleteItem, GetItem and UpdateItem (#243, which moved
the checks of the front ends into `core`: an UpdateItem runs it before `validateUpdateLimits`, as
Local does), by `ValidateWriteValues` and by both front ends' pre-check of a transaction's items and
of a BatchGetItem (`core.ValidateProjectionAttributes`, before the table lookup), which runs it
before the unused names and values. `core.validateExpressionAttributesSize` rejects
names, then values, over 2 MiB, in the order above, in every operation. Texts are
Local's; what they do not say (the empty key, a value placeholder's size) goes after
` | ` (D4): for names or values sent with no expression the text is Local's bare one and the
keys go in the detail (`| keys: {:v}`), and a bad key's detail has one shape everywhere
(`interpreter.PlaceholderKeyDetail`): `key: ""` for the empty key, `size: N; limit: 255`
for a key over 255 bytes, nothing for a syntax error.

Local's 1 MiB check is not reproduced: the documentation allows 2 MB and does not
mention it (D1). minidyn accepts a request of up to 2 MiB per map. `TestE2E_ExpressionSubstitutionVariablesOver1MiB`
asserts each engine's answer and `e2e/README.md` lists it.

The alternatives were considered and rejected:

- **Reproduce the 1 MiB check.** It would reject requests the documentation allows, and
  its rule (what counts, in which expression, after which check) was probed only in
  part.
- **Also reject names and values together over 2 MB.** The guide says "the sum", Local
  checks each map. Each map over the limit is rejected, and a request whose two maps are
  each under it but add up to over 2 MB is accepted, as Local rejects it only through the
  1 MiB check above. The sum is left out for want of a text to give it.
- **Check the keys in the front ends only.** `core`'s Query and Scan already checked them;
  one function keeps the three places from drifting.

## Consequences

**Positive.** An oversized expression, an overlong placeholder and an oversized
`ExpressionAttributeNames` or `ExpressionAttributeValues` fail in minidyn as in
DynamoDB, with Local's texts and positions. An empty key has Local's text. The front ends
check the keys of the maps in Local's order, before the unused names and values.

**Negative.** Every expression is measured with `len` (free), and every write, search
and get sums its names and values (one pass over two small maps). A test that sent a
condition, an update or a placeholder over the limit now fails, which is the point. A
request whose maps are over 2 MiB and that also has an unused name or value reports the
unused one in the front ends, which look first; Local reports the size. A
TransactWriteItems with an expression error in a later item and a size error in an
earlier one reports the size first, as Local, but one with a syntax error in an earlier
item reports the size of a later one first, which Local does not.

**Neutral.** Local answers `500 InternalFailure` for a key of 60000 bytes or more because
its JSON parser limits a field name to 50000 characters (Jackson
`StreamReadConstraints`, a stack trace in the container's log on every one of three
fresh-container runs); that is not DynamoDB's limit and minidyn answers "too long".
The 65536-byte name check of #344/#377 stays, but a literal name over 4096 bytes in an
update expression is now stopped by the expression size, as in Local, so
`validateUpdatedNameLengths` is a guard covered by a direct test.

**Update 2026-12-05 (#402):** the number set divergence in Context no longer exists:
`core.numberBytes` counts a number as Local does, so a set of 38-digit numbers with 2.2 MB of text
passes the 2 MiB check and is counted at its encoded 1.16 MB. The cost is one scan of each number's
text, with no allocation.

**Update 2026-12-16 (#468):** the 1 MiB check is no longer left out; real DynamoDB enforces it
and a 2 MiB limit on the names and values together. See
[`2026-12-16-enforce-the-1-mib-expression-and-2-mib-combined-limits.md`](2026-12-16-enforce-the-1-mib-expression-and-2-mib-combined-limits.md).

## References

- `interpreter/expression_limits.go` — the limits, `CheckExpressionSize`,
  `HasOversizedExpression`, `PlaceholderKeyProblem`
- `core/expression_attributes_size.go` — the 2 MiB check
- `core/search_request.go`, `server/expression_attributes.go`,
  `aws-v2/client/client.go` — the key check
- `e2e/parity_expression_limits_test.go` — the parity cases and the divergence
- `docs/architecture.md` — D3
- #140, #362
- #394 (Update 2026-12-05): `core/expression_attributes_size.go` `numberBytes`, and
  `TestE2E_ExpressionValuesNumberSetSize`, now a parity test
