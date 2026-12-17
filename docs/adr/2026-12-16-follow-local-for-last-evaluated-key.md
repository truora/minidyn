# Follow DynamoDB Local for the LastEvaluatedKey of a Query

**Status:** Accepted

## Context

minidyn returned a `LastEvaluatedKey` whenever a Query reached `Limit` (#153).
The records of 2026-12-10
([`real-dynamodb-2026-12-10.md`](../verification/real-dynamodb-2026-12-10.md),
"Reads and paging", about 7,000 queries) show that real DynamoDB:

- returns a key whenever items are left in the range;
- never returns one for a table page that ends on an inclusive bound, or whose
  next item is outside the range;
- returns one at random at the end of a partition and at the end of any index
  range, and then the next page is empty.

The random answers have no fixed rule, so D1 lets minidyn choose one of them.
DynamoDB Local, probed in December 2026, returns the key at every partition end
and index range end, and on a table omits it only when the last item read
(filtered or not) equals the inclusive end of the sort key range in the
direction of the walk: `<=` or the upper bound of `BETWEEN` going forward, `>=`
or the lower bound going backward. `<`, `>`, `begins_with` and `=` always get
the key. An index also always gets it, except one over the table's sort key,
where Local omits it at the bound and loses the items tied with the last one.
Real DynamoDB keeps the key there while a tied item is left and loses nothing
(record `CapIndexPagingTies`, #276), so minidyn keeps it too.

## Decision

A Query that `Limit` stops returns a `LastEvaluatedKey`, except on a table when
its last item read equals the inclusive end of the sort key range (Local's
rule). minidyn keeps the key on every index, including the one over the table's
sort key. A Scan is unchanged. Every answer is one of real DynamoDB's, and
nearly all match Local, so the e2e parity suite compares them directly. An
`ExclusiveStartKey` at the bound is still accepted.

The check only runs when a page is full and the key condition has a range, and
compares encoded keys, so it costs no allocation on a normal Query.

## Consequences

- A table Query returns the same `LastEvaluatedKey` as Local, so
  `QueryLimitEndsAtRangeEnd` passes and its `knownIssue: "#153"` marker is removed.
- Two divergences remain: an index over the table's sort key at the inclusive
  bound, where minidyn keeps the key and does not lose items (#466), and the
  `ExclusiveStartKey` equal to the bound, which Local rejects on a table and
  minidyn accepts (#153; the later part of #466 may change it).
- A client paging until the key is absent reads one empty page at a partition
  end, as on Local.
