# Require attribute definitions when an UpdateTable creates an index, and a sort key for local indexes

**Status:** Proposed

## Context

minidyn accepted table and index definitions that DynamoDB Local rejects (#212). Three of the
checks added to match Local break callers that worked before, so they are recorded here.

**An UpdateTable that creates an index carried no attribute definitions.** An index could be
added without resending `AttributeDefinitions` only on an attribute the table already defined:
`id`, or one an earlier request had added. (Creating a global index on an attribute the table
did not define was already rejected.) minidyn kept the definitions of earlier requests, so a
caller could create a table with `id` and `gk` and later add an index on `gk` by sending only
the index in `GlobalSecondaryIndexUpdates`. DynamoDB Local answers that request with `No
Attribute Schema Defined`: the definitions of an `UpdateTable` are read only when it changes an
index, and are required then. The
[`UpdateTable` reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateTable.html)
describes `AttributeDefinitions` as the attributes of the key schema of the table and its
indexes, which a new global index must include. Local also keeps no
definitions from a request that changes no index, so a later create has to define its
attributes again. It forgets, too, what no key uses: after a request that changes an index it
keeps only the attributes of the key of the table and of the remaining indexes, plus the ones
that request declared. An attribute of a deleted index, or one an earlier request declared and
no key used, has to be defined again, and may then have another type.

**A table with only a hash key could have local indexes.** minidyn created a local index on a
table with no sort key. DynamoDB Local answers `Local Secondary indices are not allowed on hash tables, only hash and
range tables`. The
[local index guide](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/LSI.html)
describes a local index as an alternate sort key for the partition key of the table, which a
table with no sort key does not have. Local checks this before it reads any local index, and
it accepts an empty list of local indexes on such a table.

**A local index could have no RANGE key.** minidyn read the second key of a local index as its
sort key whatever its `KeyType`, so a schema of `[HASH, FOO]` created the table. DynamoDB Local
answers `Local secondary indices must have a range key`, as the
[local index guide](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/LSI.html)
implies: the index exists to give the partition key another sort key. A table and a global index
read that key type as `RANGE` on both engines, so only the check of a local index differs.

All these behaviors were probed against DynamoDB Local in `e2e/parity_table_definitions_test.go`
(`TestE2E_UpdateTableCreateIndexDefinition`, `TestE2E_CreateTableLocalIndexDefinition`,
`TestE2E_UpdateTableIgnoresAttributeDefinitionsWithoutIndexChange` and the cases of the empty
index lists), and in `e2e/parity_table_definitions_forget_test.go`
(`TestE2E_UpdateTableForgetsAttributesNoKeyUses`); the order of the checks is in
`docs/architecture.md`.

## Decision

minidyn rejects all three, with Local's text, and forgets definitions as Local does:

- an `UpdateTable` that creates an index must carry `AttributeDefinitions` in the same request,
  including the key attributes of the new index, or fail with `No Attribute Schema Defined`;
- a `CreateTable` with a local index on a table that has no sort key fails with `Local
  Secondary indices are not allowed on hash tables, only hash and range tables`;
- a local index must have a `RANGE` key: a second key whose `KeyType` is not `RANGE` fails with
  `Local secondary indices must have a range key`;
- after an `UpdateTable` that changes an index, the table keeps the attribute definitions of its
  key and its remaining indexes, plus the ones that request declared. The others are forgotten,
  so a later request can't rely on them and can define them again with another type.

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

**Negative.** Callers break. These changes make requests fail that used to succeed, and are a
release note. The forgetting also makes a request succeed that used to fail (a new type for an
attribute whose index was deleted).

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

- *Local index with no RANGE key.* Give the local index a second key with `KeyType` `RANGE`.

- *Attribute of a deleted index.* Define it again in the `UpdateTable` that creates the next
  index on it, or keep it by resending its definition in the request that deletes the index.

**Neutral.** `core` is not a supported API, so only the `aws-v2/client` and `server` front ends
are affected.

## References

- `core/table.go` — `UpdateTable`, `updatedDefinitions` and the local index checks
- `e2e/parity_table_definitions_test.go` — the parity cases against DynamoDB Local
- `docs/architecture.md` — D1 and the order of the checks of `CreateTable` and `UpdateTable`
- #212
