# Carry "sent but empty" expressions into core with pointers and one bit set

**Status:** Accepted

## Context

An expression sent as `""` is a request error in DynamoDB Local, and a missing one is not, but
core's inputs cannot tell the two apart: they hold the text as a `string`
(`QueryInput.KeyConditionExpression`, `FilterExpression`, `ProjectionExpression`,
`types.UpdateItemInput.UpdateExpression`, the projection parameter of `Table.GetItem`,
`Table.BatchGetItem` and `ValidateReadExpressions`).

#419 solved the first half (option A): the front ends, which still hold the `*string` of the SDK
and of the generated request types, called `core.ValidateExpressionsPresent` (and
`Table.ValidateSearchPresent`) before core's per-operation validation, so the `""` error came
ahead of everything.

DynamoDB Local reads `""` at the syntax step of each expression instead. In 18 combinations
(`TestE2E_EmptyExpressionAfterKeyOrSyntax`, which was `knownIssue: "#336"` for the first 14) it
reports another problem first: a bad key or item (Put, Update, BatchGet), the table lookup of a
GetItem and a PutItem, the placeholder keys (probed on Put, Get, Update, a Query and a
transaction Put), the numbers, ConsistentRead on a GSI, ReturnValues, the size limits of values,
and the syntax error of an expression parsed before the empty one. The check must run inside core,
at the syntax step of each expression, which needs the text and its presence together (D3:
validate in DynamoDB's order; D2: one implementation in core).

Core already carries presence in some places: the `ConditionExpression` of `PutItemInput`,
`DeleteItemInput` and `UpdateItemInput`, and the arguments of `LabeledWriteExpressions`, are
`*string`. The other expressions are `string`.

Where the syntax step is: three of the four paths do not reach `syntaxAndStaticError` for `""`
(`checkProjection` returns early for `""`, `ValidateSearchExpression` returns for `""`, and
`validateExpressionSyntax` short-circuits an UpdateExpression), so the `""` check has to be put at
the entry of each of them. Presence must also reach what counts an expression as present:
`validateSearchPlaceholdersPresent`, `WriteValues.hasExpression` and the pre-checks of the front
ends (`ValidateExpressionKeys`, `checkExpressionAttributes`), which read `""` as no expression.

`core` is not a supported public API (ADR 2026-11-23), but its input structs have many callers:
about 410 `QueryInput{` literals and 270 `UpdateItemInput{` literals across the tests (some are SDK
types), and 37 calls of `GetItem` and `BatchGetItem` in core's tests. D6: a valid request allocates
nothing.

## Decision

Two shapes of presence, and the check at each syntax step:

1. **A pointer where the value is a parameter or already a pointer.** The conditions of the
   writes stay `*string`; `Table.conditionExpression` and `LabeledWriteExpressions` set
   `LabeledExpression.Empty` from `p != nil && *p == ""`. The projection parameter of
   `Table.GetItem`, `Table.BatchGetItem` and `ValidateReadExpressions` becomes `*string` (nil: not
   sent); the front ends pass `input.ProjectionExpression` as they hold it, which also removes an
   `aws.ToString` per read. A transaction `ConditionCheck` passes nil instead of `""`.
2. **One bit-set type for the input structs with string expressions.** `types.ExpressionSet`
   (`UpdateExpr`, `ConditionExpr`, `KeyConditionExpr`, `FilterExpr`, `ProjectionExpr`) is the type
   of `EmptyExpressions` on `core.QueryInput` and `types.UpdateItemInput`: the expressions the
   request sent as `""`. The zero value is "none", so no existing literal changes. The mappers of
   both front ends fill it (`types.EmptyOf`, `core.EmptySearchExpressions`).
3. **One `interpreter.EmptyExpressionError(label)`**, returned before the size check at the entry
   of `ValidateExpressionsInOrder` (when `LabeledExpression.Empty`), of the search expression
   check (`validateSearchExpression`, for the filter and the key condition) and of the projection
   check (`checkProjection`, which GetItem, BatchGetItem, a transaction get and a search use), in
   the order Local reads them: update, condition for a write; filter, projection, key condition for
   a search.
4. **Presence where "is there an expression" is asked.** `validateSearchPlaceholdersPresent`,
   `WriteValues.hasExpression` and `ValidateExpressionKeys` count an expression sent as `""` as
   present, so names and values that need an expression do not get "can only be specified when
   using expressions" and their keys are checked first, as Local does. `checkExpressionAttributes`
   (the front ends' pre-check) defers for a sent `""` exactly as it does for a text of whitespace:
   it leaves an unused name or value to the core, which reports the `""` first. Both pre-checks
   take the `ExpressionSet` of the request.
5. **The early check shrinks to the empty maps.** `core.ValidateEmptyAttributeMaps(namesEmpty,
   valuesEmpty, sent)` replaces `ValidateExpressionsPresent`: an `ExpressionAttributeNames` or
   `ExpressionAttributeValues` sent as `{}` next to an expression, whatever its text, which Local
   reads first. `PresentExpression`, `ValidateExpressionsPresent`, the expressions of
   `ValidateSearchPresent` and `validateWriteItemPresent` are removed.

The alternatives were considered and rejected:

- **Change every expression field to `*string`** (the literal reading of "carry presence into
  core's input types"). Same effect, but a breaking change on about 680 test literals and on the
  public input structs of core, and every caller that builds a literal from a Go string
  allocates.
- **A core-side `Expression{Text string; Sent bool}` type for every field.** The same churn, plus
  a second way of saying "optional" next to the `*string` conditions that core already has (D10).
- **A separate `UpdateExpressionEmpty bool` on `UpdateItemInput`.** A third shape of presence;
  one set type for every input struct with string expressions is the smaller vocabulary.
- **Keep option A and reorder the front ends.** It would put core's order in the front ends
  twice, against D2, and the order inside core (Put, Update, Query) is not reachable from them.
- **Bend the order to keep the early check for a request with a legacy parameter.** Local
  accepts the legacy parameters and so reports the `""`; minidyn rejects them before it reads any
  expression (#156). That is the legacy divergence, now documented with its own test
  (`TestE2E_LegacyParametersWithEmptyExpression`), not an order to emulate.

## Consequences

**Positive.** The known divergence goes away: `knownIssue: "#336"` is removed and four more
combinations (placeholder keys on Put, Get, Update and a transaction Put) are covered. The order of
the `""` error is the order of the syntax step, in one place (D3, D10). Valid requests allocate
nothing: a bit set is a value, the read projection is the SDK's pointer (D6). Existing
`QueryInput`, `UpdateItemInput` and write literals compile unchanged.

**Negative.** Core's API changes, as ADR 2026-11-23 allows: `Table.GetItem`,
`Table.BatchGetItem` and `ValidateReadExpressions` take a `*string`;
`ValidateExpressionKeys`, `ValidateExpressionAttributes` and `ValidateProjectionAttributes` take
the `ExpressionSet` first; `ValidateExpressionsPresent` and `PresentExpression` are gone and
`ValidateSearchPresent` takes a `Sent` flag instead of expressions. A caller that sets `""` and no
`EmptyExpressions` gets the old "absent" behavior, silently.

**Neutral.** The check and its text do not change, only where they run. A request with a legacy
parameter and an expression sent as `""` answers with the legacy error in minidyn and the empty
expression error in Local.

## References

- `core/empty_expressions.go` — the empty maps check, `AnySent`, `EmptySearchExpressions`
- `types/expression_set.go` — `ExpressionSet`, `EmptyOf`
- `interpreter/interpreter.go` — `LabeledExpression.Empty`, `EmptyExpressionError`,
  `ValidateExpressionsInOrder`
- `core/table.go` — `Update`, `conditionExpression`, `LabeledWriteExpressions`, `GetItem`,
  `BatchGetItem`, `ValidateReadExpressions`, `checkProjection`
- `core/search_request.go` — `validateSearchExpression`, `validateSearchPlaceholdersPresent`
- `core/expression_attributes.go` — `ValidateExpressionKeys`, `checkExpressionAttributes`
- `e2e/parity_empty_expressions_test.go` — `TestE2E_EmptyExpressionAfterKeyOrSyntax`
- `e2e/parity_legacy_parameters_test.go` — `TestE2E_LegacyParametersWithEmptyExpression`
- `docs/architecture.md` — D2, D3, D6, D10
- ADR 2026-11-23 — core is not a supported API
- ADR 2026-12-05 — legacy request parameters are rejected
- #336, #419
