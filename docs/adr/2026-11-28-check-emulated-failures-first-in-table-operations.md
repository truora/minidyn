# Check emulated failures first in the table operations

**Status:** Proposed

## Context

D13 and [`2026-06-18-keep-test-knobs-in-the-front-end-clients.md`](2026-06-18-keep-test-knobs-in-the-front-end-clients.md)
say where `EmulateFailure` and `EmulateFailureForTable` are checked in the item
operations (after `ReturnConsumedCapacity`, before expression validation and the
table lookup), the batches and the transactions. They say nothing about
`CreateTable`, `UpdateTable`, `DeleteTable`, `DescribeTable` and `ListTables`,
and neither front end checked the knobs there (#300). Real DynamoDB can answer
those calls with a 500 or a throttling error. minidyn emulates the 500 only
(`FailureCondition` has no throttling mode; a throttling condition would be a
separate change), so code that handles a 500 there could not be tested. Both front ends behaved the same, so D2 was not
involved.

The table operations have no `ReturnConsumedCapacity`. Their own checks are the
preexisting-table check, the table lookup and, in `CreateTable`, the attribute
and key schema validation in `core`. `ListTables` takes no table name.

## Decision

Both front ends check the table-scoped failure as the first step of
`CreateTable`, `UpdateTable`, `DeleteTable` and `DescribeTable`, before any
validation, the preexisting-table check and the table lookup. This is the order
of the single-item operations with the one step that does not exist here,
`ReturnConsumedCapacity`, removed.

- These four operations fail only with `EmulateFailureForTable` on the whole
  table, with the same error kinds as the item operations, whether or not the
  table exists. The global `EmulateFailure` does not apply to them: callers
  already arm a global failure before creating their tables, and that must keep
  working. An index-scoped failure does not apply either: these operations do
  not go through an index.
- `ListTables` names no table, so it has no table scope. It fails under the
  global failure, checked first, before the `Limit` check.
- A failed call changes nothing.
- There is no parity case: DynamoDB Local cannot be made to fail on request.

The alternatives were considered and rejected:

- **The global failure applies to every table operation.** It is the simplest
  rule, but it breaks setups that arm a failure before creating tables. Such
  tests would start failing in `CreateTable`, with no way to build the tables
  first except to reorder the test.
- **Document that the knobs cover item operations only** (option (a) of #300).
  It leaves the 500 path of the table operations untestable (a throttling error
  would need a separate change).
- **Validate first, then check the failure, as the batches do** (D13, "DynamoDB
  validates (400) before any 500"). It would make the order of `CreateTable`
  depend on validation inside `core` and on the preexisting-table check, and the
  test would have to build a valid, non-conflicting request to reach the
  emulated failure. The single-item operations already check the failure ahead of their
  validation, and a caller who arms a failure wants to see it.
- **Apply an index-scoped failure to `UpdateTable`.** `UpdateTable` can create
  or delete an index, but the scope means "reads and writes through that
  index", so it was left out.

## Consequences

**Positive.** Code that handles a 500 on `DescribeTable` and the other table
operations can be tested with a table-scoped failure, and `ListTables` with the
global one. Existing setups that arm a global failure before creating tables
keep working. Both front ends and the HTTP server agree.

**Negative.** A test cannot fail `CreateTable` or `DescribeTable` with the
global failure; it has to name the table with `EmulateFailureForTable`. The
global failure now applies to all but four table operations, which one has to
remember.

**Neutral.** An invalid `CreateTable` request returns the emulated error, not a
`ValidationException`, while a table-scoped failure is armed on that name.

## References

- `aws-v2/client/client.go`, `server/client.go` — the table operations
- `aws-v2/client/table_failure_test.go`, `server/table_failure_test.go`
- `docs/architecture.md` — D13
- #300
