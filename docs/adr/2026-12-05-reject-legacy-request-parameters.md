# Reject the legacy request parameters instead of ignoring them

**Status:** Accepted

## Context

DynamoDB's older API shape has seven request parameters that the expression-based API
replaced: `Expected` and `ConditionalOperator` (now `ConditionExpression`), `AttributeUpdates`
(`UpdateExpression`), `KeyConditions` (`KeyConditionExpression`), `QueryFilter` and
`ScanFilter` (`FilterExpression`) and `AttributesToGet` (`ProjectionExpression`). DynamoDB and
DynamoDB Local still accept them (#156).

minidyn decodes them and never reads them: `go run ./tools/parity-surface` listed them as
ignored fields (13 request fields of `tools/parity-surface/allowlist.txt`, under
`legacy parameters (#156)`; the `ConditionalOperator` of `PutItem`, `UpdateItem` and
`DeleteItem` was mapped to `types`, which no code reads, so the tool did not list it). A caller who used one got a
wrong answer without an error:

- a `PutItem` with `Expected` (`Exists: false`) overwrote the item;
- an `UpdateItem` with `AttributeUpdates` changed nothing (and the `aws-v2` client panicked on
  the nil `UpdateExpression` it dereferenced);
- a `Query` with `KeyConditions` read as if there were no condition;
- an `AttributesToGet` returned the whole item.

`e2e/parity_ignored_params_test.go` (`LegacyExpectedOnPutItem`,
`LegacyAttributeUpdatesOnUpdateItem`, `LegacyKeyConditionsOnQuery`) records three of these as a
known issue.

Where each operation takes them, and what DynamoDB Local answers (probed on Local 3.3.2 with raw
JSON, request by request): a request that mixes one with an expression (`Expected` and
`ConditionExpression`) is rejected with "Can not use both expression and non-expression
parameters in the same request: Non-expression parameters: {Expected} Expression parameters:
{ConditionExpression}". The step where Local reports it is fixed per operation, and it is the
first place Local looks at the parameters:

- `PutItem`, `UpdateItem`, `DeleteItem`: after the table name and the table lookup and after
  `ReturnValues`; ahead of the numbers, the key, `ReturnValuesOnConditionCheckFailure`,
  `ReturnConsumedCapacity` and the placeholders (an `Expected` with an undeclared `#a` in the
  `ConditionExpression` is the mixed error; with a missing table or an invalid `ReturnValues`
  it is those errors). An unused name or value next to `Expected` and no expression is not
  mixed: Local answers its own "can only be specified when using expressions", after the
  lookup and `ReturnValues`.
- `GetItem`: after the format of the table name, ahead of the table lookup and the key.
- `BatchGetItem`: ahead of everything, the table names and the keys included. Local ignores an
  invalid `ReturnConsumedCapacity`, and answers the mixed error for `AttributesToGet` with
  `ProjectionExpression` and an invalid one.
- `Query`: after the table lookup, `Limit` and the index; `Select`, `ConsistentRead` on a GSI and
  the expressions come after it.
- `Scan`: after the table lookup, the index and `ConsistentRead` on a GSI; `Limit`, `Select` and
  the expressions come after it.

A request with only legacy parameters is answered by Local after all of its other checks (a
missing table, a bad key, a bad number), and succeeds.

Local reads an empty map or list (`"Expected":{}`, `"AttributesToGet":[]`) as absent.
`TransactWriteItems`, `TransactGetItems` and `BatchWriteItem` take none of the parameters: Local
ignores an unknown field there.

## Decision

minidyn rejects a request that carries a legacy parameter with a `ValidationException`:

> minidyn does not support the legacy parameter Expected; use ConditionExpression

It names the first parameter present, in the order `Expected`, `ConditionalOperator`,
`AttributeUpdates`, `KeyConditions`, `QueryFilter`, `ScanFilter`, `AttributesToGet`, and the
expression parameter that replaces it: `ConditionExpression` for the `ConditionalOperator` of
a `PutItem`, `UpdateItem` and `DeleteItem`, `FilterExpression` for that of a `Query` and `Scan`
(`types.LegacyParameters.Search`, which core sets). The text is minidyn's own (D4), so it has no DynamoDB
text before it and no detail after it.

- `core.ValidateLegacyParameters` is the one check (D2). The front ends set a
  `types.LegacyParameters` from the request, a field per parameter, true when the map or list
  has an entry or the enum is not empty; core reports the first. They need no other logic.
- The check sits where Local reports the mixed-parameter error (D3), described in Context. For a
  write and a search, the front end puts the flags in `types.PutItemInput`, `UpdateItemInput`,
  `DeleteItemInput` or `core.QueryInput`, and core checks them at that step. For a `GetItem` and
  a `BatchGetItem` the front end calls `core.ValidateLegacyParameters` itself at the step, as
  those operations validate in the front end before they reach core. An `UpdateItem` checks it in
  the front end too, right after `ReturnValues`, ahead of the key check that the front end does.
  A `PutItem` and a `DeleteItem` check the placeholders in the front end before the table lookup,
  so when a request carries a legacy parameter the front end looks the table up, checks
  `ReturnValues` and reports the legacy parameter first (core keeps its own check for direct
  callers). An `UpdateItem` with a legacy parameter on a missing table likewise reports the
  missing table, ahead of RVOCCF and the placeholders. A `BatchGetItem` checks it before `ReturnConsumedCapacity` and the emulated failure,
  which D13 puts after the validation of the input.
- The parity tests assert each engine separately: Local accepts the request and minidyn rejects
  it (`e2e/parity_legacy_parameters_test.go`). The errors around it (a missing table, a bad
  `ReturnValues`, `Limit` and the index of a `Query`) are compared as usual.

The alternatives were considered and rejected (#156):

- **Keep ignoring them.** The caller gets wrong results silently.
- **Translate them to expressions in `core`.** The same behavior as DynamoDB, but it needs one
  change per parameter, each with its own error text, and is easier once #243 lands. Translating
  one later replaces its rejection, one parameter at a time.

## Consequences

**Positive.** A test that sends a legacy parameter fails, and says what to use, instead of
passing on a wrong answer.

**Negative.** A breaking change for a caller that relied on minidyn ignoring a legacy parameter:
a `PutItem` with `Expected`, a `Query` with `KeyConditions`, or a `GetItem` with `AttributesToGet`
that used to succeed now fails. Callers move to the expression parameters, which DynamoDB, Local
and minidyn all accept. A divergence from DynamoDB and Local, which accept the parameters (listed
on #224 and in `e2e/README.md`).

**Neutral.** The check names the first parameter present, so a request with two needs two edits to
pass. An empty map or list is absent. A `ConditionalOperator` that is an empty string is absent
too, because the front ends cannot tell it from none; Local rejects it. A request with a legacy
parameter and an expression gets minidyn's error, where Local says the two are mixed. A legacy
parameter that Local rejects for its own reasons after the mixed step (a `ConditionalOperator`
with a single filter, a `QueryFilter` with no key condition) gets minidyn's error. The three
`TestE2E_IgnoredParams` cases for #156 are removed, and
`TestE2E_LegacyParametersAreRejectedOnlyInMinidyn` records what each engine answers.
The `aws-v2` client no longer panics on an `UpdateItem` with no `UpdateExpression`: it maps it as
empty.

## References

- `core/legacy_parameters.go` — the check and its texts
- `types/types.go` — `LegacyParameters`
- `core/table.go`, `core/search_request.go` — where core checks it (`put`, `Update`, `Delete`,
  `validateQueryRequest`, `validateScanRequest`)
- `server/client.go`, `aws-v2/client/client.go`, `aws-v2/client/mapper.go` — where the front ends
  set it
- `e2e/parity_legacy_parameters_test.go` — what each engine answers
- `docs/architecture.md` — D2, D3, D4
- #156, #224
