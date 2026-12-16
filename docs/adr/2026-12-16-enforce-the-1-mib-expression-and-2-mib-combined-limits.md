# Enforce the 1 MiB expression limit and the 2 MiB combined limit of names and values

**Status:** Accepted

## Context

[`2026-12-04-reject-oversized-expressions-and-placeholders-and-follow-the-docs-for-substitution-variables.md`](2026-12-04-reject-oversized-expressions-and-placeholders-and-follow-the-docs-for-substitution-variables.md)
(#140, #386) did not copy DynamoDB Local's 1 MiB check, because the Constraints page
allows 2 MB of substitution variables and does not mention it (D1). The probe of
real DynamoDB on 2026-12-10 (#224, `SizeExpressionTotal`) shows that the service enforces
it, and a second limit as well:

- an expression's text, `ExpressionAttributeNames` and `ExpressionAttributeValues` over
  1 MiB (1048576 bytes; a value of 1048577 bytes is rejected, one of 1048000 is not)
  answer `ValidationException: Invalid FilterExpression: Expression size has exceeded
  the maximum allowed size;`;
- names and values over 2 MiB together, each map under 2 MiB, answer `Combined size of
  ExpressionAttributeNames and ExpressionAttributeValues exceeds max size`. A map over
  2 MiB keeps its own text, and it comes first.

The record has one expression per request, a Scan filter, and a key counts with its value.

## Decision

minidyn follows DynamoDB Local (D1) for how the 1 MiB is counted. The record has one Scan filter, and
the rule below was pinned with binary searches of the first size that fails, on DynamoDB Local
(`e2e/parity_expression_total_size_test.go`):

- An **expression** weighs the bytes of its text plus, each time the text names a placeholder, the
  bytes of the attribute name it stands for or the size of the value (`types.AttributeBytes`: a
  number by its encoded size, as for the 2 MiB of the values). The keys of the placeholders do not
  count, and neither do the names and values that other expressions of the request use. A request is
  rejected when an expression weighs over 1 MiB, and accepted at it.
- Each expression is weighed **apart**: an update expression and its condition, a key condition and a
  filter, a filter and a projection. The one named is the first over: the update before the condition,
  the filter before the projection and the key condition.
- The check comes **after** the 4096 bytes of the expression, its syntax, its undeclared
  placeholders, its functions and its operands, and **before** the names and the values no
  expression uses and, for an update, the size of the operands. A value that no expression uses is
  not weighed. The 2 MiB of each map and of both together come first.
- The text is `Invalid <label>: Expression size has exceeded the maximum allowed size;` with no size
  (the 4096 error has one in Local), and the size and the limit after ` | ` (D4).
- Names and values over 2 MiB together, each map under it, are rejected before everything else of the
  expression with `Combined size of ExpressionAttributeNames and ExpressionAttributeValues exceeds
  max size` (the record of real DynamoDB). A map over 2 MiB keeps its own text, and it comes first.

`interpreter.CheckExpressionTotalSize` does it, where each expression is validated
(`ValidateSearchExpression`, `ValidateExpressionsInOrder`, `CheckProjection`, and
`Table.MatchConditionCheck`, which called directly reports the 1 MiB error before syntax errors;
the front ends validate earlier), from the mentions the
cached scan of the text keeps (`language.ExpressionScan.Refs`), so a request allocates nothing more.
`types.AttributeBytes` moved from `core` so that both can size a value.

The record shows only a filter; the other expression kinds take the label of their expression, as in
the 4096 error, and were probed on Local. Real DynamoDB's order against the other checks is not in
the record.

## Consequences

**Positive.** An oversized request fails in minidyn as in DynamoDB.

**Negative.** Each expression is scanned once more per request (a cached lookup) and each value it
names is sized again; no allocation. A request with an expression over 1 MiB that passed now fails.

**Neutral.** Real DynamoDB may weigh differently where Local was probed and the record has nothing; the
record and Local agree at the boundary it shows (1048577 bytes over, 1048000 under).

## References

- `interpreter/expression_limits.go` — `CheckExpressionTotalSize`
- `core/expression_attributes_size.go` — the 2 MiB checks
- `docs/verification/real-dynamodb-2026-12-10/SizeExpressionTotal.json.gz` — the record
- `docs/architecture.md` — D1
- #140, #386, #468
