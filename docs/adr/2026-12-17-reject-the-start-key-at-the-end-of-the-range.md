# Reject the ExclusiveStartKey at the end of a table's sort key range

**Status:** Accepted

## Context

minidyn accepted an `ExclusiveStartKey` equal to the inclusive end of a Query's
sort key range and returned an empty page, though DynamoDB Local rejects it on
a table (#153). Since
[the LastEvaluatedKey change](2026-12-16-follow-local-for-last-evaluated-key.md)
no page hands that key out on a table, so only a hand-made key reaches it.

The records of 2026-12-10
([`real-dynamodb-2026-12-10.md`](../verification/real-dynamodb-2026-12-10.md),
"Reads and paging", `R2PageHandout` and `R2PageTable*`) show that real
DynamoDB rejects the same key on a table with
`The provided starting key does not match the range key predicate`, and
accepts it on an index, where it returns an empty page. Local does the same,
with the same text, in both directions.

## Decision

On a table, a Query with a key equal to the inclusive end of its sort key range
in the direction of the walk (`<=` or the upper bound of `BETWEEN` forward, `>=`
or the lower bound backward) is rejected with the predicate text, by the check
the `LastEvaluatedKey` already uses (`endsOnBound`). An index still accepts
it. The check runs only when a Query has an `ExclusiveStartKey`, so a normal
request allocates nothing more.

## Consequences

- `TableRangePredicateAtBound` passes and its `knownIssue: "#153"` marker is
  removed in the same change; no marker is kept.
- Where real DynamoDB and Local disagree, the maintainer chose to keep Local's
  answer (minidyn's today). The first five differ in text only (the same
  `ValidationException`); real says:
  - another partition with a sort condition: `The query can return at most one
    row and cannot be restarted`;
  - a pk-only Query (table or GSI) with another partition: `The provided
    starting key is outside query boundaries based on provided conditions`;
  - an extra attribute or a missing key on a table: `The provided starting key
    is invalid`;
  - a wrong type on a table: the same text;
  - a wrong Scan segment: `...Please use ExclusiveStartKey with correct Segment.
    TotalSegments: N Segment: n`. minidyn's detail (D4) already names the
    segment, the total and the key's segment.
- A GSI Scan continuing after the last item of an index partition follows
  another partition order in real DynamoDB. That order is undocumented, and it
  is not a check.
- `=` on the sort key: real never hands the key out and rejects it if sent.
  minidyn follows Local's rule of #466 part 1: it hands the key out and accepts
  it with an empty page, so a paging loop never fails on a key it was given.
