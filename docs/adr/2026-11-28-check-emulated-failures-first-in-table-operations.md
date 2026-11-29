# Check emulated failures first in the table operations

**Status:** Proposed

## Context

D13 and [`2026-06-18-keep-test-knobs-in-the-front-end-clients.md`](2026-06-18-keep-test-knobs-in-the-front-end-clients.md)
say where `EmulateFailure` and `EmulateFailureForTable` are checked in the item
operations (after `ReturnConsumedCapacity`, before expression validation and the
table lookup), the batches and the transactions. They say nothing about
`CreateTable`, `UpdateTable`, `DeleteTable`, `DescribeTable` and `ListTables`,
and neither front end checked the knobs there (#300). Real DynamoDB can answer
those calls with a 500 or a throttling error, so code that handles them could
not be tested with minidyn. Both front ends behaved the same, so D2 was not
involved.

The table operations have no `ReturnConsumedCapacity`. Their own checks are the
preexisting-table check, the table lookup and, in `CreateTable`, the attribute
and key schema validation in `core`. `ListTables` takes no table name.

## Decision

Both front ends check the emulated failure as the first step of the five table
operations, before any validation, the preexisting-table check and the table
lookup. This is the order of the single-item operations with the one step that
does not exist here, `ReturnConsumedCapacity`, removed.

- The global failure applies to all five operations, with the same error kinds
  as the item operations.
- A table-scoped failure applies to `CreateTable`, `UpdateTable`, `DeleteTable`
  and `DescribeTable` on that table name, whether or not the table exists. An
  index-scoped failure does not apply: these operations do not go through an
  index.
- `ListTables` names no table, so only the global failure applies to it.
- A failed call changes nothing.
- There is no parity case: DynamoDB Local cannot be made to fail on request.

The alternatives were considered and rejected:

- **Document that the knobs cover item operations only** (option (a) of #300).
  It leaves the 500 and throttling paths of the table operations untestable.
- **Validate first, then check the failure, as the batches do** (D13, "DynamoDB
  validates (400) before any 500"). It would make the order of `CreateTable`
  depend on validation inside `core` and on the preexisting-table check, and the
  test would have to build an invalid or a conflicting request to reach the
  failure. The single-item operations already check the failure ahead of their
  validation, and a caller who arms a failure wants to see it.
- **Apply an index-scoped failure to `UpdateTable`.** `UpdateTable` can create
  or delete an index, but the scope means "reads and writes through that
  index", so it was left out.

## Consequences

**Positive.** Code that handles a 500 on `DescribeTable`, `ListTables` and the
other table operations can be tested. Both front ends and the HTTP server agree.

**Negative.** A test that armed a global or table-scoped failure and then
created, described or deleted tables would now see the failure there. Arm the
failure after the setup.

**Neutral.** An invalid `CreateTable` request returns the emulated error, not a
`ValidationException`, while a failure is armed.

## References

- `aws-v2/client/client.go`, `server/client.go` — the table operations
- `aws-v2/client/table_failure_test.go`, `server/table_failure_test.go`
- `docs/architecture.md` — D13
- #300
