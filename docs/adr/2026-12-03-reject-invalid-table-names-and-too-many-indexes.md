# Reject invalid table names and tables with too many indexes

**Status:** Accepted

## Context

minidyn accepted table names and index counts that DynamoDB and DynamoDB Local reject (#342,
#356):

- **Table names.** `CreateTable` took any name, so a table called `x` existed. DynamoDB's
  [naming rules](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Limits.html#limits-naming-rules)
  allow 3 to 255 characters among `a-z`, `A-Z`, `0-9`, `_`, `-` and `.`. Local answers a
  `ValidationException` ("Invalid table/index name.  Table/index names must be between 3 and
  255 characters long, ...", the text minidyn already used for index names), and it does so in
  every operation that takes a table, not only in `CreateTable`: `DescribeTable`,
  `DeleteTable`, `UpdateTable`, the item operations, `Query`, `Scan`, `BatchGetItem`,
  `BatchWriteItem`, `TransactWriteItems` and the start name of `ListTables`. The only
  exception is `TransactGetItems`, which answers a missing table. A name that starts with
  `arn:` is read as a table ARN by every operation but `CreateTable` and `ListTables`, so a
  well-formed ARN of a missing table is a missing table, not an invalid name (#348).
  **Update 2026-12-04 (#385):** minidyn now resolves a table ARN to the name of its table, in
  every operation but `CreateTable` and `ListTables`, the transactions included, which Local
  answers with a missing table. The region and the account are not looked at, as in Local; what
  starts with `arn:` and is not the ARN of a table answers Local's "Valid ARN format is ..."
  error. See `docs/architecture.md` (D3) and `e2e/README.md`.
  **Update 2026-12-29 (#470):** an empty region or account, and the ARNs real DynamoDB refuses
  whoever calls, are refused; see
  [follow real DynamoDB for table ARNs and token parameters](2026-12-29-follow-real-dynamodb-for-table-arns-and-token-parameters.md).
- **Index counts.** The
  [service quotas](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html)
  give a table at most 5 local and 20 global secondary indexes by default. Local rejects a
  `CreateTable` with more local ones ("Cannot have more than 5 local secondary indexes per
  table") and more global ones ("GlobalSecondaryIndex count exceeds the per-table limit"), and
  an `UpdateTable` that would create a twenty-first global index with a
  `LimitExceededException` ("Number of global secondary indexes exceeds per-table limit").

All of it was probed against Local in `e2e/parity_table_names_test.go` and
`e2e/parity_index_limits_test.go`; the order of the checks is in `docs/architecture.md` (D3).

## Decision

minidyn rejects both, in `core`, with Local's text and in Local's place in the order:

- A table name outside the rules fails with the index name text, in `CreateTable` and in
  `ListTables` (its start name, after `Limit`), and in every other operation but
  `TransactGetItems`, which keeps answering a missing table. A name that starts with `arn:`
  passes the check of the operations that take an ARN, so #348 can resolve it.
- The check is the first of each request after an emulated failure (D13). A batch checks the
  names of all its tables once the shape, the numbers and the keys of the request are known, and
  before looking for any table; a transaction checks each item where it looks the table up.
- `CreateTable` counts the local indexes after rejecting local indexes on a table without a sort key
  and before it reads any of them, and the global ones after the local ones were read in full
  and before it reads any global one. `UpdateTable` counts the global indexes of the table when
  the request creates one, after the attribute definitions and before the capacity, name,
  projection and key schema of the new index. Every index of the table counts, including one
  an earlier request created.

The alternatives were considered and rejected:

- **Check the name in `CreateTable` only.** It is what #356 asks for first, but Local checks it
  everywhere and a test that passes on minidyn with a bad name in `GetItem` fails on Local.
- **Treat an ARN as an invalid name for now.** It would make #348 undo the check, and Local
  does not reject it.
- **Reject a name only in a strict mode.** It adds a switch for a rule that has one correct
  answer.

## Consequences

**Positive.** A test that uses a bad table name or too many indexes fails the same way on
minidyn, DynamoDB Local and DynamoDB.

**Negative.** Callers break: a table whose name is shorter than 3 characters, or that has a
character outside the rules (a space, `/`, `:`, an accent), can't be created, and the helpers
that create tables (`AddTable`) reject it too. A `CreateTable` with more than 5 local or 20
global indexes fails. Rename the table, or the index count, in the test.

**Neutral.** Local still lists a deleted index, as DELETING, for a while, and refuses a
second index change while one is in progress ("Subscriber limit exceeded: Only 1 online index
can be created or deleted simultaneously per table"), depending on timing. minidyn removes a
deleted index at once and does not track the progress of one across requests, so it does not
reproduce either. A null `TableName` (only raw JSON can send one) is an invalid name in minidyn;
Local words it differently ("Value null at 'tableName' failed to satisfy constraint: Member
must not be null").

## References

- `core/table_name.go` — the name rules and the limits
- `core/table.go` — `AddIndexes`, `validateGlobalIndexCount`, `ValidateBatchWrite`,
  `ValidateBatchGetKeys`
- `e2e/parity_table_names_test.go`, `e2e/parity_index_limits_test.go` — the parity cases
- `docs/architecture.md` — D3
- #342, #356, #348
