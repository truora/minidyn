# Stop a page of a Query or Scan at 1 MiB

**Status:** Accepted

## Context

A Query or Scan returned every matching item in one page, whatever its size.
The documentation stops a page at "1 MB of data", read before the filter, and
both real DynamoDB and DynamoDB Local do it (#466). Code that never follows
`LastEvaluatedKey` passed its tests on minidyn and lost items in production.

What each engine counts, from the records of
[`real-dynamodb-2026-12-10.md`](../verification/real-dynamodb-2026-12-10.md)
(`PageSizeCut`, `R2PageSizeCut` and `R4PageSize*`) and probes of Local:

- **Threshold.** Local stops after the item that brings the page to 1048576
  bytes. Real DynamoDB stops a little earlier, as if each item weighed 17 to 87
  bytes more, by no rule we could find.
- **Next page.** When the cut falls on the last item of the range, Local
  returns no `LastEvaluatedKey`. Real DynamoDB returns none before an item
  outside the range, and at the end of a partition sometimes one whose next page
  is empty, as it does for `Limit`.
- **Index.** Real DynamoDB weighs the entry of a `KEYS_ONLY` or `INCLUDE` index,
  and the table item when a local index Query fetches it, not rounded up to
  4 KB as the LSI guide says. Local always weighs the table item.
- **Filter.** Real DynamoDB counts the items the filter drops. Local does in a
  Scan, but in a Query it counts only the items that pass.

## Decision

A page stops after the item that brings what it read to 1048576 bytes, before
the filter and the projection. It has a `LastEvaluatedKey` only when another
item of the range, and of the segment, follows. `Limit` is looked at first and
keeps its own rule. Items are weighed as the 400 KB limit weighs them, and an
index read as it is billed.

For indexes and for the filter of a Query, minidyn follows real DynamoDB. The
threshold and the next page follow Local, which is stable.

Rejected:

- **Weigh the table item on every index**, as Local does. It would split pages
  that real DynamoDB returns whole.
- **Copy real DynamoDB's overhead per item.** It is undocumented and varies.
- **Keep the size of the largest item to skip weighing small tables.** Every
  write would pay for it, and it could go stale, to save about 65 ns per item
  read.

## Consequences

- A test that reads over 1 MiB without paging now gets a partial page, as in
  production.
- Two intentional divergences from Local, each asserted per engine:
  `TestE2E_PageSizeWeighsIndexEntries` and `TestE2E_PageSizeQueryFilter`.
- Weighing costs about 65 ns per item read and no allocation: a Scan of 1000
  small items through the client takes about 12% longer, a Query of one item
  about 2%.
- A cut looks for the next item of the range, without its filter.
