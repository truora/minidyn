# Follow real DynamoDB for table ARNs and token parameters, but not for the region and account

**Status:** Accepted

## Context

The verification against real DynamoDB (#224,
[results](../verification/real-dynamodb-2026-12-10.md)) showed that minidyn,
which followed DynamoDB Local, differs on table ARNs and on what a
`ClientRequestToken` is bound to (#470):

- real DynamoDB checks the partition, region and account of a table ARN, and
  refuses the ARN of an index or a stream. minidyn has no region and no account
  to compare with;
- it takes a table's name and ARN as the same parameter of a token, and
  `ReturnConsumedCapacity` as a parameter too;
- it reports an unused name or a bad placeholder key before it looks the token up;
- its `IdempotentParameterMismatchException` has a message.

## Decision

minidyn checks in a table ARN only what needs no identity. The `aws-cn` and
`aws-us-gov` partitions, an empty region or account, and the ARN of an index or a
stream are refused with real DynamoDB's text. Any region and any non-empty
account are accepted: an intentional divergence.

What is recorded is `GetItem`, `TransactGetItems` and some `TransactWriteItems`
puts. The same texts serve every other operation that takes a table, at
`tableName` (the batches included) or at the path of the transaction's member.
Other malformed ARNs keep DynamoDB Local's answers. The place of this error among
the others is not recorded: it is reported where the table name is checked, which
in a transaction is after the token lookup and the expressions.

A token is bound to the items with their tables by name, and to the
`ReturnConsumedCapacity`, absent being `NONE`. A value outside the enum is not
compared, as it fails the call for itself. `core.TransactTokens` gains
`CheckCall` and `RememberCall`, which take the mode; `Check` and `Remember` stay.
`ReturnItemCollectionMetrics` is not compared: what real DynamoDB does with it is
not recorded. An unused name or value is reported before the lookup (the value is
recorded on Local only); a problem of an expression stays after it.

The alternatives were considered and rejected:

- **Give minidyn a region and an account.** Every test would have to use them,
  and made-up ARNs such as `arn:aws:dynamodb:us-east-1:000000000000:table/x`
  would stop working.
- **Report a replay's capacity under the reference as written**, as real DynamoDB
  does. minidyn names tables by their names in every answer (#348).

## Consequences

**Positive.** Code that would fail on real DynamoDB with these ARNs or with a
reused token fails on minidyn.

**Negative.** A request with another region or account succeeds on minidyn and
fails on real DynamoDB. Retry code that changes `ReturnConsumedCapacity` under
one token now gets the mismatch. Parity with DynamoDB Local is lost on these
points.

**Neutral.** A name and an ARN of any region or account are one parameter of a
token.

## References

- `core/table_name.go`, `core/transact_token.go`
- `docs/architecture.md` — D4, D13
- `e2e/README.md` — the divergences
- #470, #348, #345, #224
