# Require attribute definitions when an UpdateTable creates an index, and a sort key for local indexes

**Status:** Proposed

## Context

minidyn accepted table and index definitions that DynamoDB Local rejects (#212). Two of the
checks added to match Local break callers that worked before, so they are recorded here.

**An UpdateTable that creates an index carried no attribute definitions.** minidyn kept the
definitions of earlier requests, so a caller could create a table with `id` and later add an
index on `gk` by sending only the index in `GlobalSecondaryIndexUpdates`. DynamoDB Local
answers that request with `No Attribute Schema Defined`: the definitions of an `UpdateTable` are
read only when it changes an index, and are required then. The
[`UpdateTable` reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateTable.html)
describes `AttributeDefinitions` as the attributes of the key schema of the table and its
indexes, which a new global index must include. Local also keeps no
definitions from a request that changes no index, so a later create has to define its
attributes again.

**A table with only a hash key could have local indexes.** minidyn created a local index on a
table with no sort key. DynamoDB Local answers `Local Secondary indices are not allowed on hash tables, only hash and
range tables`. The
[local index guide](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/LSI.html)
describes a local index as an alternate sort key for the partition key of the table, which a
table with no sort key does not have. Local checks this before it reads any local index, and
it accepts an empty list of local indexes on such a table.

Both behaviors were probed against DynamoDB Local in `e2e/parity_table_definitions_test.go`
(`TestE2E_UpdateTableCreateIndexDefinition`, `TestE2E_CreateTableLocalIndexDefinition`,
`TestE2E_UpdateTableIgnoresAttributeDefinitionsWithoutIndexChange` and the cases of the empty
index lists); the order of the checks is in `docs/architecture.md`.

## Decision

minidyn rejects both, with Local's text:

- an `UpdateTable` that creates an index must carry `AttributeDefinitions` in the same request,
  including the key attributes of the new index, or fail with `No Attribute Schema Defined`;
- a `CreateTable` with a local index on a table that has no sort key fails with `Local
  Secondary indices are not allowed on hash tables, only hash and range tables`.

The alternatives were considered and rejected:

- **Keep accepting both and document the divergence.** DynamoDB's reference and Local agree, so
  this is not a case where minidyn follows the documentation against Local (D1). A test that
  passes on minidyn and fails on Local, or on DynamoDB, is the failure the project exists to
  prevent.
- **Fall back on the definitions of earlier requests when the update has none.** It keeps old
  callers working, but a test written for minidyn then fails when pointed at DynamoDB.
- **Reject only in a strict mode.** It adds a switch to maintain for two checks that have one
  correct answer.

## Consequences

**Positive.** A test that creates an index or a local index passes or fails the same in
minidyn, DynamoDB Local and DynamoDB.

**Negative.** Callers break. Both changes make requests fail that used to succeed, and are a
release note.

- *UpdateTable creating an index.* Add the attribute definitions of the index keys (and any
  attribute the table already has, if the request names it) to the same `UpdateTable`:

  ```go
  _, err := client.UpdateTable(ctx, &dynamodb.UpdateTableInput{
      TableName: aws.String("t"),
      AttributeDefinitions: []types.AttributeDefinition{
          {AttributeName: aws.String("gk"), AttributeType: types.ScalarAttributeTypeS},
      },
      GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{{Create: &types.CreateGlobalSecondaryIndexAction{ /* ... */ }}},
  })
  ```

- *Local index on a hash-only table.* Give the table a sort key in `KeySchema` (and its
  definition), or use a global index instead.

**Neutral.** `core` is not a supported API, so only the `aws-v2/client` and `server` front ends
are affected.

## References

- `core/table.go` — `UpdateTable`, `updatedDefinitions` and the local index checks
- `e2e/parity_table_definitions_test.go` — the parity cases against DynamoDB Local
- `docs/architecture.md` — D1 and the order of the checks of `CreateTable` and `UpdateTable`
- #212
