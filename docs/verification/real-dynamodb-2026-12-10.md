# Intentional divergences checked against real DynamoDB (2026-12-10)

Issue #224 asked whether real DynamoDB agrees with minidyn where minidyn
diverges from DynamoDB Local. This page records the answer.

- **Where and how:** every case was sent to real DynamoDB in us-east-2 on
  2026-12-10 with [`tools/probe-real`](../../tools/probe-real).
- **Raw requests:** the probes send raw, SigV4-signed JSON requests. That lets
  them send what the SDK cannot: null entries, invalid enum values, a fixed key
  order, odd `X-Amz-Target` values.

## Records

Each case has a record in [`real-dynamodb-2026-12-10/`](real-dynamodb-2026-12-10).
The records are gzipped JSON kept in Git LFS, so they stay out of the Go module
download. Read one with `git lfs pull`, then
`gunzip -c real-dynamodb-2026-12-10/<case>.json.gz`.

- **Contents:** every request, the raw response, the HTTP status, the
  `x-amzn-RequestId`, the UTC time and the duration of each call, and the probe's
  notes.
- **Clipping:** bodies over 16 KB are clipped in the record.
- **Account IDs:** the AWS account ID in table ARNs is replaced with
  `111122223333`. `123456789012` and `999999999999` are the deliberately wrong
  accounts some probes send.

## Two rounds

**Round 1** sent most requests once. An independent review then found three
problems:

- Single samples could not show randomness, and real DynamoDB turned out to be
  random in several places.
- Some controls answered 200 where they had to fail.
- Some data could not tell two rules apart.

**Round 2** (cases named `R2...`) repeated each claim, from 3 to 80 times, as
each row says.

- Every probe has a control that must fail alone, and data chosen to separate
  the competing rules.
- Every call is recorded, including table polls and repeats.
- Nothing is resent on a transport error.
- 5xx and throttling answers are flagged in the record.

Where the two rounds disagree, round 2 wins, and the row says so.

Round 1's paging records are kept, though round 2 supersedes them. They come
from single samples:

- [CapLastEvaluatedKeyAtRangeEnd](real-dynamodb-2026-12-10/CapLastEvaluatedKeyAtRangeEnd.json.gz)
- [PageTableLEK](real-dynamodb-2026-12-10/PageTableLEK.json.gz)
- [PageGSI](real-dynamodb-2026-12-10/PageGSI.json.gz)
- [PageIndexOther](real-dynamodb-2026-12-10/PageIndexOther.json.gz)
- [PageFilterLimit](real-dynamodb-2026-12-10/PageFilterLimit.json.gz)
- [PageSizeCut](real-dynamodb-2026-12-10/PageSizeCut.json.gz)
- [PageStartKey](real-dynamodb-2026-12-10/PageStartKey.json.gz)
- [PageScan](real-dynamodb-2026-12-10/PageScan.json.gz)

Each verdict was checked against the raw exchanges, by a second reviewer in
round 1 and by recounting the records in rounds 2 and 3.

**Round 3** (cases named `R3...`) answers issue #341 for three error texts. See
[Expression texts](#expression-texts-round-3-341).

**Round 4** (`R4RequestEnumOrder`) answers the combinations #463 had no record
for: the request enums against the other errors and each other, 3 of 3 each.
See [Request-level enums](#request-level-enums-and-their-order).

## Verdicts

- **M**: real DynamoDB does what minidyn does. Keep minidyn.
- **L**: real DynamoDB does what DynamoDB Local does. minidyn should follow it.
- **X**: real DynamoDB differs from both engines (or from minidyn, where Local
  was not run).
- **?**: real DynamoDB gives no fixed answer. Any of its answers is correct, and
  minidyn keeps its choice (D1 level 3).

"Text" means the outcome matches but the error message does not.

## Request-level enums and their order

| Item | Real DynamoDB | Verdict | Record |
|---|---|---|---|
| Invalid `ReturnValuesOnConditionCheckFailure` in TransactWriteItems (#208) | 400 `1 validation error detected: Value 'BOGUS' at 'transactItems.N.member.<put\|update\|delete\|conditionCheck>.returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]`, N the 1-based position. `""` is rejected too; minidyn rejects it over HTTP, and in the Go types `""` means not sent (#463). With BOGUS in two items only the lowest index is named (10/10) | M | [TxnReturnValuesInvalid](real-dynamodb-2026-12-10/TxnReturnValuesInvalid.json.gz), [R2OrderRVOCCF](real-dynamodb-2026-12-10/R2OrderRVOCCF.json.gz) |
| Order of that error against expression errors (#439) | Items are validated one by one, in order; within an item the enum comes before its expressions (13 groups, 10/10 each). So BOGUS in item 1 beats a syntax error in item 2, and an unused, undefined or invalid expression in item 1 beats BOGUS in item 2. minidyn does the same since #463 | M | [R2OrderRVOCCF](real-dynamodb-2026-12-10/R2OrderRVOCCF.json.gz), [TxnReturnValuesOrder](real-dynamodb-2026-12-10/TxnReturnValuesOrder.json.gz) |
| `ReturnConsumedCapacity` outside `INDEXES`, `TOTAL`, `NONE` (#136) | Rejected on all ten operations with minidyn's text. UpdateItem's text has no `1 validation error detected: ` prefix. `""`, `total` and `Indexes` are rejected too; minidyn rejects `""` over HTTP, and in the Go types `""` means not sent (#463) | M | [CapInvalidMode](real-dynamodb-2026-12-10/CapInvalidMode.json.gz) |
| Order of that error (#243, #448) | 57 pairs, 10/10 each, each with a control that fails alone. **FOO alone** against conditions, runtime update errors, missing tables, key and type errors, duplicates, unused names and values, expression syntax, `Select: BOGUS` and a transactional `ReturnValuesOnConditionCheckFailure`. **Both, in one `2 validation errors detected` message**, with PutItem or DeleteItem `ReturnValues` or `ReturnValuesOnConditionCheckFailure` BOGUS, or a missing or 2-character `TableName`. **The other error alone** for list lengths (0 or 26 batch requests, 0 or 101 transaction items), `Limit: 0`, and UpdateItem's `ReturnValues` or `ReturnValuesOnConditionCheckFailure` BOGUS. minidyn does the same since #463. A `ReturnValues` BOGUS on its own still has minidyn's (and Local's) text `Return values set to invalid value`, where real DynamoDB answers `1 validation error detected: Failed to satisfy constraint: Member must satisfy enum value set: [...]` | M (order) | [R2OrderConsumedCapacityFOO](real-dynamodb-2026-12-10/R2OrderConsumedCapacityFOO.json.gz), [CapInvalidModeOrder](real-dynamodb-2026-12-10/CapInvalidModeOrder.json.gz), [TxnTokenReplayInvalidCapacity](real-dynamodb-2026-12-10/TxnTokenReplayInvalidCapacity.json.gz) |
| Enums against other errors of single-item writes and reads (#463) | `ReturnValues` and `ReturnValuesOnConditionCheckFailure`, like `ReturnConsumedCapacity`, are reported before a missing table, key and number errors, item size, attribute names, legacy parameters and expression errors. BatchGetItem, Query, GetItem and Scan report the mode before legacy parameters. A Scan reports it before a `Segment` not under `TotalSegments` or without one, and after `TotalSegments: 0`. minidyn does the same since #463 | M (order) | [R4RequestEnumOrder](real-dynamodb-2026-12-10/R4RequestEnumOrder.json.gz) |
| Several enums, and the table name (#463) | PutItem and DeleteItem name every invalid enum in one message: capacity, `ReturnValues`, failure mode. A 2-character `TableName` comes first, a missing one last (`ReturnValues` then lists `[ALL_NEW, UPDATED_OLD, ALL_OLD, NONE, UPDATED_NEW]`). UpdateItem reports `ReturnValues` alone over the failure mode, a short name alone, and names a missing one after the capacity mode. GetItem names a missing name first, Query and Scan last. `""` is reported alone. minidyn does the same since #463; its texts for `""` and for a bad `ReturnValues` alone differ | M (order) | [R4RequestEnumOrder](real-dynamodb-2026-12-10/R4RequestEnumOrder.json.gz) |
| Failure mode of a TransactWriteItems item (#463) | An item's bad number or empty attribute name comes before its `ReturnValuesOnConditionCheckFailure`; its missing key or table, a duplicate target and the token lookup come after; an item over 400 KB comes after that of every item. minidyn does the same since #463 | M | [R4RequestEnumOrder](real-dynamodb-2026-12-10/R4RequestEnumOrder.json.gz) |
| Capacity mode with a transaction or batch error (#463) | One message with both for a 2-character table name in TransactWriteItems and BatchGetItem, and for a TransactGetItems item without `Get`. minidyn answers one of the two | X | [R4RequestEnumOrder](real-dynamodb-2026-12-10/R4RequestEnumOrder.json.gz) |
| `X-Amz-Target` with a wrong prefix, wrong case, no dot, empty or missing (#415) | 400 `{"__type":"com.amazon.coral.service#UnknownOperationException"}`, with no message. minidyn sends an empty one since #472 | M | [TargetPrefix](real-dynamodb-2026-12-10/TargetPrefix.json.gz) |
| Old API version `DynamoDB_20111205.ListTables` (#415) | 200: served | X, out of scope | [TargetPrefix](real-dynamodb-2026-12-10/TargetPrefix.json.gz) |
| KeyType `""`, `FOO` or `range` in CreateTable (#417) | 400 `1 validation error detected: Value 'FOO' at 'keySchema.2.member.keyType' failed to satisfy constraint: Member must satisfy enum value set: [HASH, RANGE]` (3/3). Lower-case `range` is rejected too. A GSI says `at 'globalSecondaryIndexes.1.member.keySchema.2.member.keyType'` | X: both engines accept them | [R2TableKeyTypeValues](real-dynamodb-2026-12-10/R2TableKeyTypeValues.json.gz), [TableKeyTypeValues](real-dynamodb-2026-12-10/TableKeyTypeValues.json.gz) |
| `BillingMode: "FOO"` | minidyn's exact text | M | [TableBillingModeValues](real-dynamodb-2026-12-10/TableBillingModeValues.json.gz) |

## Capacity

| Item | Real DynamoDB | Verdict | Record |
|---|---|---|---|
| Transactional `ConditionCheck` (#136) | Billed as a write of the checked item: 2 x ceil(size / 1 KB), at least 2. 5 KB bills 10, 9 KB bills 18, both together 28, a small or missing item 2 (3/3 each). Reported as `WriteCapacityUnits`, with no index part even when the item has a GSI key. minidyn does the same since #464 | M (Local: 10 for 20 KB) | [R2CapConditionCheckBilling](real-dynamodb-2026-12-10/R2CapConditionCheckBilling.json.gz), [CapConditionCheck](real-dynamodb-2026-12-10/CapConditionCheck.json.gz) |
| BatchGetItem of a missing item, BatchWriteItem delete of a missing item, TransactWriteItems of two puts | 0.5 (1 with `ConsistentRead`); 1; 4 | M | [CapBatchBilling](real-dynamodb-2026-12-10/CapBatchBilling.json.gz) |
| Scan and Query billing (#211) | **Corrected in round 2: summed per partition, not rounded per item.** 12 tiny items bill 0.5 on a provisioned table and 3 x 1.5 KB bill 1. An on-demand table's Scan bills as if it had four partitions at 0.5 each: 2 when empty or tiny, 2.5 for 3 x 1.5 KB, the same on its GSI (3/3 each). An empty Query bills 0.5. Round 1's four ~5 KB items (Scan 4) fit the same rule. minidyn bills one partition, as a provisioned table, and since #464 the minimum for an empty read. By decision it does not model the partitions of an on-demand table (#464) | M (provisioned, empty reads); X (on-demand Scan) | [R2CapScanProvisioned](real-dynamodb-2026-12-10/R2CapScanProvisioned.json.gz), [R2CapScanOnDemand](real-dynamodb-2026-12-10/R2CapScanOnDemand.json.gz), [CapScanProjectingIndex](real-dynamodb-2026-12-10/CapScanProjectingIndex.json.gz) |
| Repeat of a token (#345) | The first call of a 5 KB + 9 KB put bills 28 write units: the table write is doubled. With an `ALL` GSI key it bills 42: `Table` 28 and index 14, so the index write is not doubled. Every replay bills 10 `ReadCapacityUnits`, with no index part (3 trials, 2 repeats each). minidyn does the same since #464 | M | [R2CapTokenReplayBilling](real-dynamodb-2026-12-10/R2CapTokenReplayBilling.json.gz), [TxnTokenReplayCapacity](real-dynamodb-2026-12-10/TxnTokenReplayCapacity.json.gz) |
| Index units of a transactional write (#464, probed 2026-12-29) | Never doubled, on a GSI or an LSI. For a 2.5 KB item the table bills 6 and each index 3 when a Put enters or leaves it or a Delete removes the entry, 6 when an Update moves the index key (two writes), and nothing when the entry does not change. Each part repeats its units as `WriteCapacityUnits`. A 5 KB Put that enters a GSI bills 15. minidyn does the same since #464 | M (Local doubles the index) | [R4TransactIndexBilling](real-dynamodb-2026-12-10/R4TransactIndexBilling.json.gz), [R2CapConditionCheckBilling](real-dynamodb-2026-12-10/R2CapConditionCheckBilling.json.gz) |

## Reads and paging

| Item | Real DynamoDB | Verdict | Record |
|---|---|---|---|
| `LastEvaluatedKey` on a full Query page (#153) | **Corrected in round 2.** About 7,000 recorded queries on S, N and B sort keys, forward and backward, 20 eventual and 20 consistent per shape. **Items left in the range:** a key, always. **A table page that ends on an inclusive bound, or whose next item is outside the range:** never a key (0/80 per shape). **A page that ends at the partition end:** sometimes a key whose next page is empty. Eventually consistent reads return it about one time in three, in clusters. Consistent reads return it always or never, depending on the table (always on 3 of 13 tables). **GSI and LSI:** about one in three, even at an inclusive bound. The 1 MB cut follows the same rule. minidyn returned a key whenever `Limit` was reached; since #466 it follows DynamoDB Local, whose answer is one of real's: no key on a table when the last item read is the inclusive end of the sort key range, a key otherwise | ?, with one fixed legal choice: Local's rule (#466) | [R2PageTableSAlone](real-dynamodb-2026-12-10/R2PageTableSAlone.json.gz), [R2PageTableSNeigh](real-dynamodb-2026-12-10/R2PageTableSNeigh.json.gz), [R2PageTableN](real-dynamodb-2026-12-10/R2PageTableN.json.gz), [R2PageTableB](real-dynamodb-2026-12-10/R2PageTableB.json.gz), [R2PageIndexGSI](real-dynamodb-2026-12-10/R2PageIndexGSI.json.gz), [R2PageIndexLSI](real-dynamodb-2026-12-10/R2PageIndexLSI.json.gz), [R2PageSizeCut](real-dynamodb-2026-12-10/R2PageSizeCut.json.gz) |
| `ExclusiveStartKey` at the end of the range (#153) | **Table:** a key equal to the inclusive end in the reading direction (`<= 6` with a/6, BETWEEN 2 AND 6 with a/6 forward or a/2 backward, `>= 2` backward with a/2), or outside the range, is `The provided starting key does not match the range key predicate` (10/10). For `sk = 3` with a/3: `The provided exclusive start key is invalid`. **Index:** the same key is accepted and gives an empty page. A key a page handed out is always accepted. minidyn rejects the table's bound key since #466, with the predicate text, as Local does; for `=` Local accepts the key and minidyn too | X (`=`: real rejects the key, minidyn accepts it, by decision) | [R2PageHandout](real-dynamodb-2026-12-10/R2PageHandout.json.gz) |
| Other `ExclusiveStartKey` errors | Stable 3/3. Another partition, with a sort condition: `The query can return at most one row and cannot be restarted` (with `=`: `does not match the range key predicate`). A pk-only Query: `The provided starting key is outside query boundaries based on provided conditions`. An extra attribute, a wrong type, a missing key or `{}`: `The provided starting key is invalid`. Wrong Scan segment: `The provided starting key is invalid: Invalid ExclusiveStartKey. Please use ExclusiveStartKey with correct Segment. TotalSegments: 2 Segment: 0`. minidyn keeps Local's answer in all of these (#466, [ADR](../adr/2026-12-17-reject-the-start-key-at-the-end-of-the-range.md)): the first five differ in text only, the same ValidationException; a GSI Scan past the end of an index partition follows an order real DynamoDB does not document; for `=` see the row above | X (text, by decision) | [R2PageStartKeyTexts](real-dynamodb-2026-12-10/R2PageStartKeyTexts.json.gz) |
| The 1 MB page (#466, probed 2026-12-28) | **Threshold:** 3 items are cut from a total of 1048525 bytes, 99 items from 1039964, as if an item weighed 17 or 87 bytes more. The item that crosses it is in the page. **Index:** a `KEYS_ONLY` or `INCLUDE` index weighs its entries: 30 items of 150 KB are 1 page of the first and 2 of the second (50 KB projected), Query and Scan alike. A local index Query that fetches the item weighs the item, not rounded up to 4 KB. Counted before the filter. minidyn cuts at 1048576 bytes, as Local does, and weighs indexes and filters as real DynamoDB does | M (threshold: L) | [PageSizeCut](real-dynamodb-2026-12-10/PageSizeCut.json.gz), [R4PageSizeBigItems](real-dynamodb-2026-12-10/R4PageSizeBigItems.json.gz) (stopped by a throttled write after the threshold), [R4PageSizeSmallItems](real-dynamodb-2026-12-10/R4PageSizeSmallItems.json.gz), [R4PageSizeIndex](real-dynamodb-2026-12-10/R4PageSizeIndex.json.gz) |
| Scan with `Limit` equal to the item count | A key, then an empty page, 20/20 in both modes, also on a 1-item table | M | [R2PageScan](real-dynamodb-2026-12-10/R2PageScan.json.gz) |
| Scan segments | The split follows the key hash and is the same across tables and repeats. It differs from minidyn's | ? (minidyn's split is stable; keep it) | [R2PageScan](real-dynamodb-2026-12-10/R2PageScan.json.gz) |
| `Limit` values (#466, probed again 2026-12-28) | 0 and negatives: `1 validation error detected: Value at 'Limit' failed to satisfy constraint: Member must have value greater than or equal to 1`. A number loses its fraction (`1.5` is 1, `0.5` is 0) and is held to 32 bits (`4294967297` is 2147483647); `null` is no limit. `SerializationException`, ahead of every other check: a string, `"2"` and `""` included, `STRING_VALUE cannot be converted to Integer`; `true` and `false`, `TRUE_VALUE` and `FALSE_VALUE`; `{}`, `Start of structure or map found where not expected`; `[]`, an empty message. The same for `Limit` of ListTables, `Segment` and `TotalSegments`. minidyn does the same since #466, but for the text of a value under 1 | M (text of a value under 1: X) | [PageLimitValues](real-dynamodb-2026-12-10/PageLimitValues.json.gz), [R4IntegerValues](real-dynamodb-2026-12-10/R4IntegerValues.json.gz) |
| Paging a GSI over a range with tied index keys (#276) | No item is lost. Local's lost item is a Local bug. The key at the bound is the random end-of-range key above | M on the items | [CapIndexPagingTies](real-dynamodb-2026-12-10/CapIndexPagingTies.json.gz) |
| One table by name and by ARN in one batch (#348) | **BatchWriteItem** reads them as one table: both writes apply, and a key named both ways is `Provided list of item keys contains duplicates`. **BatchGetItem** keeps one entry at random per request and drops the other entry's keys without an error: of 60 requests, 41 kept the ARN entry and 19 the name, whatever the wire order. The projection and the capacity's `TableName` follow the kept entry. minidyn merges both | M (BatchWriteItem); ? (BatchGetItem: minidyn's merge stays) | [R2OrderBatchGetARN](real-dynamodb-2026-12-10/R2OrderBatchGetARN.json.gz), [CapTableARNAndNameInBatch](real-dynamodb-2026-12-10/CapTableARNAndNameInBatch.json.gz) |
| Nested paths on key attributes in a Query or Scan (#316) | Confirmed with items present. Only the keys of the table or index being read are scalar-only; other indexes' keys accept nested paths and match nothing. A Query with a nested path on a key it queries: `Filter Expression can only contain non-primary key attributes: Primary key attribute: <name>`; on any other checked key: `Key attributes must be scalars; ... Key: <name>`. minidyn rejects a nested path on every index key everywhere | X | [R2WriteNestedKeyItems](real-dynamodb-2026-12-10/R2WriteNestedKeyItems.json.gz), [ItemNestedKeyIndexRead](real-dynamodb-2026-12-10/ItemNestedKeyIndexRead.json.gz), [ItemNestedKeyOrderA](real-dynamodb-2026-12-10/ItemNestedKeyOrderA.json.gz), [ItemNestedKeyOrderDivergence](real-dynamodb-2026-12-10/ItemNestedKeyOrderDivergence.json.gz) |
| Several invalid key attributes (#305, #396) | A bad number, an empty set and an empty attribute name: one is reported at random, about half each, whatever the wire order (20 repeats per order and operation). A type mismatch with the key schema always loses to them. Texts: `The parameter cannot be converted to a numeric value: abc`, `One or more parameter values were invalid: An string set  may not be empty` (two spaces), `Empty attribute name` | ? (minidyn's fixed order is fine; tests accept either) | [R2WriteKeyWireOrder](real-dynamodb-2026-12-10/R2WriteKeyWireOrder.json.gz), [ItemKeyWireOrder](real-dynamodb-2026-12-10/ItemKeyWireOrder.json.gz) |

## Writes and values

| Item | Real DynamoDB | Verdict | Record |
|---|---|---|---|
| `UPDATED_OLD` / `UPDATED_NEW` on nested writes (#218) | A sparse copy of the written paths. Map siblings are left out. A list keeps only the touched elements, in index order whatever the expression order: `SET l[2] = :a, l[0] = :b` gives `[old0, old2]` and `[b, a]` (10/10). A path missing before (OLD) or after (NEW) is dropped, so `SET l[10]` past the end returns no `Attributes`. `REMOVE l[1]` returns, as NEW, the element that moved into index 1. Unchanged values are returned. Set `ADD` and `DELETE`, `list_append` and whole attributes return the whole attribute. minidyn does the same since #465 | M | [R2WriteUpdatedValues](real-dynamodb-2026-12-10/R2WriteUpdatedValues.json.gz), [ItemUpdatedValuesNested](real-dynamodb-2026-12-10/ItemUpdatedValuesNested.json.gz) |
| Number text (#259) | Trailing zeros are trimmed in arithmetic, `ADD`, `SET`, lists, maps and sets: 2.3, 0, 1.2, 1.5, `[1]` | M | [ItemNumberText](real-dynamodb-2026-12-10/ItemNumberText.json.gz) |
| Number past 10^2147483648 (#395) | From `1e126` up: `1 validation error detected: Number overflow. Attempting to store a number with magnitude larger than supported range`. `1e125` is stored | M (since #472, exponents up to 2147483647 in scientific notation); X (past that minidyn keeps Local's texts) | [ItemHugeNumber](real-dynamodb-2026-12-10/ItemHugeNumber.json.gz) |
| Empty value of the wrong type in a key (#213, #314) | **Put and transactional Put** answer the type mismatch, as in minidyn. Real adds `expected: S actual: B` and the index name. **UpdateItem and transactional Update** into a GSI or LSI key also answer `Type mismatch for Index Key ...`, not the empty-value error | M (Put; the text of an index key too since #472, that of a table key still without the attribute and types, which go in the detail); X (Update) | [ItemIndexKeyTypes](real-dynamodb-2026-12-10/ItemIndexKeyTypes.json.gz) |
| Null member of a Binary Set (#281) | 400 `One or more parameter values were invalid: Binary sets may not contain null or empty values`, without the `1 validation error detected: ` prefix. **In an item** it is reported before a bad number or an empty set elsewhere, whatever the order (10/10). **In `ExpressionAttributeValues`** it is reported after them (10/10): `ExpressionAttributeValues contains invalid value: ... for key :b`. A null in an NS gets `Numeric sets may not contain null`. minidyn reports the null member first in both, with another text | M (texts, since #472); X (order in expression values, #471) | [R2WriteNullBS](real-dynamodb-2026-12-10/R2WriteNullBS.json.gz), [ItemNullBinarySet](real-dynamodb-2026-12-10/ItemNullBinarySet.json.gz) |
| `CONVERT` as an attribute name (#338) | Accepted everywhere, in any case, as an unreserved name. `COMMENT` is rejected as reserved. The AWS reserved-word list includes `CONVERT`, but the service does not enforce it. Fixed in #467: minidyn accepts `CONVERT` and still rejects `COMMENT` (`TestE2E_ConvertIsNotReservedButCommentIs`) | L | [ItemConvertReserved](real-dynamodb-2026-12-10/ItemConvertReserved.json.gz) |
| Legacy parameters (#397) | Accepted and evaluated exactly as their expression twins: `Expected`, `QueryFilter`, `ScanFilter`, `KeyConditions`, `AttributeUpdates`, `ConditionalOperator`, each with a matching and a failing case (round 2, 0 differences). With an expression parameter: `Can not use both expression and non-expression parameters in the same request: ...` | L (minidyn rejects them by choice, ADR 2026-12-05) | [R2WriteLegacy](real-dynamodb-2026-12-10/R2WriteLegacy.json.gz), [ItemLegacyParams](real-dynamodb-2026-12-10/ItemLegacyParams.json.gz) |

## Size limits

| Item | Real DynamoDB | Verdict | Record |
|---|---|---|---|
| Index key over its limit or of the wrong type (#274) | **PutItem, UpdateItem:** `One or more parameter values were invalid: Size limit exceeded for Index Key l Actual Size: 1025 bytes Max Size: 1024 bytes IndexName: by-l`, or `Type mismatch for Index Key g Expected: S Actual: N IndexName: by-g` (3/3). **Transactional Put and Update:** `TransactionCanceledException` with a `ValidationError` reason carrying that text, at the item's place. minidyn answers a whole-request error for an oversized key, and a reason without the details for a type mismatch | M (single item, and a transaction's type mismatch, since #472); X (transactional oversized key, #471) | [R2WritePutIndexKey](real-dynamodb-2026-12-10/R2WritePutIndexKey.json.gz), [SizeLSIKeyUpdate](real-dynamodb-2026-12-10/SizeLSIKeyUpdate.json.gz) |
| New GSI over items with oversized, wrong-type or empty keys (#274) | All are left out of the index. An update of another attribute is still rejected: `The update expression attempted to update the secondary index key beyond allowed size limits` (or `... to unsupported type`, or `... cannot contain an empty string value`). Setting a valid key, removing the key, replacing or deleting the item all succeed, and the index follows | M (since #472) | [R2WriteBackfillViolators](real-dynamodb-2026-12-10/R2WriteBackfillViolators.json.gz), [SizeBackfillStrings](real-dynamodb-2026-12-10/SizeBackfillStrings.json.gz), [SizeBackfillBinary](real-dynamodb-2026-12-10/SizeBackfillBinary.json.gz) |
| UpdateItem early size check (#320, #343) | `Item size to update has exceeded the maximum allowed size` when the resolved target names plus values exceed 409600 bytes. A 100-byte name counts 100 bytes as alias or literal; B values count their bytes; an NS counts its stored size, about 20 bytes per 38-digit number. It comes after unused names and values, undefined values and syntax errors in either expression (10/10 each). minidyn has the same thresholds but puts the check before unused names and values and condition syntax errors | X (order) | [R2OrderUpdateSize](real-dynamodb-2026-12-10/R2OrderUpdateSize.json.gz), [SizeUpdateEarlyCheck](real-dynamodb-2026-12-10/SizeUpdateEarlyCheck.json.gz) |
| Attribute names of 50000 to 409601 bytes (#320, #344) | Up to 65535 bytes, counted in UTF-8, are stored. From 65536 bytes: `1 validation error detected: Attribute name is too large, must be less than 65536 bytes`. This comes before the item size check on PutItem and UpdateItem (10/10). minidyn gives the item size error first on PutItem | M (limit; texts of PutItem and UpdateItem since #472); X (PutItem order) | [R2OrderAttrName](real-dynamodb-2026-12-10/R2OrderAttrName.json.gz), [SizeAttributeName](real-dynamodb-2026-12-10/SizeAttributeName.json.gz) |
| Expression text, names and values over 1 MiB (#386) | `Invalid FilterExpression: Expression size has exceeded the maximum allowed size;`. Names and values together over 2 MiB: `Combined size of ExpressionAttributeNames and ExpressionAttributeValues exceeds max size` | L | [SizeExpressionTotal](real-dynamodb-2026-12-10/SizeExpressionTotal.json.gz) |
| Size of a number set in an expression value (#394) | The encoded size counts, about 20 bytes per 38-digit number. minidyn already counts it so | M | [SizeNumberSetValues](real-dynamodb-2026-12-10/SizeNumberSetValues.json.gz) |

## Transactions and tokens

| Item | Real DynamoDB | Verdict | Record |
|---|---|---|---|
| `null` entry in `TransactItems` (#319) | 400 `TransactItems can't be null`, also in TransactGetItems. An empty entry `{}` in TransactWriteItems is `1 validation error detected: Value '' at 'transactItems' failed to satisfy constraint: TransactWriteRequest should contain Delete or Put or Update or ConditionCheck`, where minidyn keeps Local's text | M (`null`, since #472); X (text of `{}`) | [TxnNullEntry](real-dynamodb-2026-12-10/TxnNullEntry.json.gz) |
| Empty or 37-character `ClientRequestToken` | 400 `1 validation error detected: Value at 'ClientRequestToken' failed to satisfy constraint: Member must have length greater than or equal to 1` (or `less than or equal to 36`). The value is not echoed | M (since #472) | [TxnEmptyToken](real-dynamodb-2026-12-10/TxnEmptyToken.json.gz) |
| Cancellation reasons beside a `ValidationError` (#414) | Only the first `ValidationError` is reported, at its item's place. Every other item gets `None`: a second key update, and a ConditionCheck that fails on an existing or a missing item (5/5 each). Without a `ValidationError`, failing checks get `ConditionalCheckFailed`. A Put over 400 KB is a plain `ValidationException`, not a cancellation. minidyn reports every `ValidationError` and the other items' condition results | X (other items) | [R2OrderTxnReasons](real-dynamodb-2026-12-10/R2OrderTxnReasons.json.gz), [TxnUpdateOfKey](real-dynamodb-2026-12-10/TxnUpdateOfKey.json.gz) |
| Token window (#384) | A repeat at +6 minutes is a replay. At +11 minutes the write is applied again, whether or not it was repeated at +6, so a replay does not extend the window. Round 1 saw it applied again at +10.5 minutes | M | [R2CapTokenWindow](real-dynamodb-2026-12-10/R2CapTokenWindow.json.gz), [TxnTokenExpiry](real-dynamodb-2026-12-10/TxnTokenExpiry.json.gz) |
| Repeat that changes only `ReturnConsumedCapacity` | `IdempotentParameterMismatchException`: `Specified idempotent token was used with different request parameters within the idempotency window` (both rounds). minidyn does the same since #470; Local replays it, and its mismatch has no message | M | [R2CapTokenReplayBilling](real-dynamodb-2026-12-10/R2CapTokenReplayBilling.json.gz), [TxnTokenReplayCapacity](real-dynamodb-2026-12-10/TxnTokenReplayCapacity.json.gz) |
| Mismatched repeat with an unused name or a bad placeholder key (#384) | The name or key ValidationException, before the token lookup. minidyn does the same since #470, for an unused value too (as Local) | M | [TxnTokenMismatchVsUnusedName](real-dynamodb-2026-12-10/TxnTokenMismatchVsUnusedName.json.gz) |
| A token used by name and then by ARN, or the reverse (#392) | A replay: name and ARN are the same parameter. The capacity is reported under the reference written. minidyn replays since #470 and reports the plain name (#348) | M (replay); X (the name in the capacity) | [TxnTokenTableARN](real-dynamodb-2026-12-10/TxnTokenTableARN.json.gz) |
| Table ARN in TransactWriteItems and TransactGetItems (#348) | Accepted | M | [TxnTableARN](real-dynamodb-2026-12-10/TxnTableARN.json.gz) |
| Region, partition and account of a table ARN | Checked, 3/3 each, on GetItem and TransactGetItems. Any other region, valid or not: `Invalid AWS region`. `aws-cn`, `aws-us-gov`: `Invalid AWS partition`. Another account: `AccessDeniedException`. An index or stream ARN: the `Valid ARN format is ...` error. An empty account: `Invalid subscriber ID`. An empty region: the `Valid ARN format is ...` error. Since #470 minidyn answers the partition, the empty region and account and the index or stream ARN as real; it has no region or account of its own, so by decision it accepts any region and any non-empty account | M; X by decision (other region or account) | [R2TableARNRegionAccount](real-dynamodb-2026-12-10/R2TableARNRegionAccount.json.gz), [TxnTableARN](real-dynamodb-2026-12-10/TxnTableARN.json.gz) |

## Table definitions

| Item | Real DynamoDB | Verdict | Record |
|---|---|---|---|
| Order of the attribute definitions (#212, #341) | Sorted by bytes (`B`, `_x`, `a`) on CreateTable, UpdateTable and DescribeTable, on every table. An unused definition is rejected on CreateTable (`Number of attributes in KeySchema does not exactly match ...` or `Some AttributeDefinitions are not used ...`); after an UpdateTable that drops an index, unused ones are dropped. minidyn keeps the declared order until an index-changing UpdateTable | X (order); M (unused rejected, text) | [R2TableAttrDefsSortOrder](real-dynamodb-2026-12-10/R2TableAttrDefsSortOrder.json.gz), [R2TableAttrDefsUnused](real-dynamodb-2026-12-10/R2TableAttrDefsUnused.json.gz), [TableAttributeOrder](real-dynamodb-2026-12-10/TableAttributeOrder.json.gz) |
| Order of the indexes (#454) | Once ACTIVE: the iteration order of a Java `HashMap` holding the index names, inserted in sorted order (16 buckets up to 12 names, 32 up to 24). This reproduces every ACTIVE description: 3 identical tables at ACTIVE, +1 and +10 minutes; colliding names declared in both orders; 18 GSIs; indexes added one by one by UpdateTable. The declared order does not matter. While CREATING the order varies between calls. minidyn sorts alphabetically, which agrees only within a bucket | X | [R2TableIndexOrderThreeTables](real-dynamodb-2026-12-10/R2TableIndexOrderThreeTables.json.gz), [R2TableIndexOrderSwappedPairs](real-dynamodb-2026-12-10/R2TableIndexOrderSwappedPairs.json.gz), [R2TableIndexOrderResize](real-dynamodb-2026-12-10/R2TableIndexOrderResize.json.gz), [R2TableIndexOrderUpdate](real-dynamodb-2026-12-10/R2TableIndexOrderUpdate.json.gz), [TableIndexOrder](real-dynamodb-2026-12-10/TableIndexOrder.json.gz) |
| `null` entry in `GlobalSecondaryIndexes` (#212) | 500 `InternalFailure` with an empty message, 3/3, 60 s apart, a fresh table name each time | L (minidyn's 400 says more) | [R2OrderTwo500s](real-dynamodb-2026-12-10/R2OrderTwo500s.json.gz), [TableDefinitionsLocalFails](real-dynamodb-2026-12-10/TableDefinitionsLocalFails.json.gz) |
| UpdateTable creating a GSI without capacity on a provisioned table (#212) | 400 `One or more parameter values were invalid: Both ReadCapacityUnits and WriteCapacityUnits must be specified for index: fresh` | M (since #472) | [TableDefinitionsLocalFails](real-dynamodb-2026-12-10/TableDefinitionsLocalFails.json.gz) |
| Capacity on a GSI of an on-demand table (#398, #388) | **CreateTable:** minidyn's exact text. It beats an undefined or unused attribute, a table `OnDemandThroughput` of 0, a duplicate index name, the same attribute as hash and range, and INCLUDE without `NonKeyAttributes`. It loses to a too-short index name, a missing `Projection` or `KeySchema`, and a duplicated attribute name (6/6 each, each control failing alone). **UpdateTable:** `Neither ReadCapacityUnits nor WriteCapacityUnits can be specified for index: <name> when BillingMode is PAY_PER_REQUEST`; the other error wins there. **Capacity 0:** the `>= 1` constraint error. minidyn always reports the other error first | M (CreateTable text, and the UpdateTable text of a new index since #472); X (order) | [R2TableOnDemandIndexCapacityOrder](real-dynamodb-2026-12-10/R2TableOnDemandIndexCapacityOrder.json.gz), [TableOnDemandIndexCapacity](real-dynamodb-2026-12-10/TableOnDemandIndexCapacity.json.gz) |
| Back to `PROVISIONED` with a GSI that has no capacity | `One or more parameter values were invalid: ProvisionedThroughput must be specified for index: existing` | M (since #472) | [TableBillingModeValues](real-dynamodb-2026-12-10/TableBillingModeValues.json.gz) |
| `OnDemandThroughput` limits | **Matches minidyn:** one side on UpdateTable keeps the other, an UpdateTable of deletion protection keeps the limits, 0 is rejected. **Differs from minidyn:** CreateTable with one side never shows the other, not even as `-1`. UpdateTable with `-1` echoes `-1` in its response and while the table is UPDATING, then drops that side (and the whole object for `-1`/`-1`); minidyn keeps showing `-1`. `-1` is rejected on CreateTable. **`{}` on UpdateTable:** 500 `InternalFailure`, 3/3, 60 s apart, on a fresh table, as on Local | M / X / L | [R2TableOnDemandCreateOneSide](real-dynamodb-2026-12-10/R2TableOnDemandCreateOneSide.json.gz), [R2TableOnDemandUpdate](real-dynamodb-2026-12-10/R2TableOnDemandUpdate.json.gz), [R2OrderTwo500s](real-dynamodb-2026-12-10/R2OrderTwo500s.json.gz), [TableOnDemandThroughput](real-dynamodb-2026-12-10/TableOnDemandThroughput.json.gz) |

## Expression texts (round 3, #341)

Issue #341 lists the places where DynamoDB Local's answer follows the iteration
order of a Java hash map. In three of them a request with one kind of mistake
gets a text the developer reads, so they were recorded too.

- **When:** 2026-12-11, 00:32 to 00:38 UTC (2026-12-10 local time).
- **Repeats:** 10 per request, and 20 where a random answer was expected. No
  answer was a 5xx or a throttle.
- **Tool version:** the case file was not committed yet, so the records name
  the commit before it.

| Item | Real DynamoDB | Verdict | Record |
|---|---|---|---|
| `attribute_type` with a path as the type (#368) | 400 `Incorrect operand type for operator or function; operator or function: attribute_type, operand type: {S,SS,N,NS,B,BS,BOOL,NULL,L,M,HD,DOUBLE,FLOAT,HDS,FS,DOUBLESET,DICT,DECIMAL,INT,DECIMALSET,INTSET}`. The same text, in the same order, 400 of 400 times: a path, an alias, a nested path, a list element or a missing attribute, on Scan, Query, PutItem, UpdateItem and DeleteItem. The path is never read: the item's `b` held `S`, a valid type name. It is reported before an undefined value in another term. `attribute_type(a, a)` is the distinct-operands error. Local's set changes order between runs. minidyn does the same since #473 | M | [R3TextAttributeType](real-dynamodb-2026-12-10/R3TextAttributeType.json.gz) |
| Unknown type name in `attribute_type` | `Invalid attribute type name found; type: X, valid types: {S,SS,N,NS,B,BS,BOOL,NULL,L,M}` (50/50). minidyn does the same since #473; Local lists `{N,BS,L,B,NULL,M,S,SS,NS,BOOL}` | M | [R3TextAttributeType](real-dynamodb-2026-12-10/R3TextAttributeType.json.gz) |
| Overlapping paths of an update with three or more paths (#164) | Always two paths that overlap, the earlier one of the text as `path one` (10/10 on 25 updates). With several pairs it names the first one found walking from the last path to the first: `SET a, b, a, b` and `SET a, b, b, a` name `[b]`, and `SET a, a.b, a.b.c` names `[a, b]` and `[a, b, c]`. Local sometimes names a path that does not overlap | M | [R3TextOverlap](real-dynamodb-2026-12-10/R3TextOverlap.json.gz) |
| Overlapping paths of a projection with three or more paths (#435) | Always two paths that overlap, in the order of the text, on GetItem, Query and Scan (10/10 on 14 projections each). With several pairs it names the first one found walking from the first path to the last: `a, b, a, b` names `[a]`, `b, a, b, a` names `[b]`, and `a.b.c, a.b, a` names `[a, b, c]` and `[a, b]`. minidyn does the same since #473 | M | [R3TextOverlap](real-dynamodb-2026-12-10/R3TextOverlap.json.gz) |
| Several unused names or values (#242) | All of them are listed, in an order that changes with every request. Six keys came back in 10 different orders in 10 requests, for each of three wire orders, on Scan, Query and UpdateItem. Two keys came back in both orders. Unused names are reported before unused values (10/10). minidyn lists them sorted | ? (minidyn's sorted list is one of the legal answers) | [R3TextPlaceholderKeys](real-dynamodb-2026-12-10/R3TextPlaceholderKeys.json.gz) |
| Several keys that are not placeholders (#242) | One is reported at random, whatever the wire order: `ExpressionAttributeNames contains invalid key: Syntax error; key: "bad"` or the same for `"worse"`, about half each. Of six, five or six different ones were named in 20 requests. A bad name key is reported before a bad value key and before an unused name (10/10). minidyn reports the lowest key | ? | [R3TextPlaceholderKeys](real-dynamodb-2026-12-10/R3TextPlaceholderKeys.json.gz) |
| Several undefined names or values in one expression | The first one of the text, 10/10, in a filter and in an update: `SET #zeta = :v, #alpha = :v` reports `#zeta`, and `SET a = :zeta, b = :alpha` reports `:zeta`. minidyn does the same since #473, reading the targets of an update before its operands; Local reports the last one of an update | M | [R3TextPlaceholderKeys](real-dynamodb-2026-12-10/R3TextPlaceholderKeys.json.gz) |
| Two invalid numbers in one values map (#296) | Either one at random, whatever the wire order. With `abc` used by the update and `abd` by the condition, UpdateItem reported `abc` 14 and 8 times of 20. A Scan filter using both reported it 8 and 8 times of 20. The text names the number and not the key: `The parameter cannot be converted to a numeric value: abc` | ? (which one); M (text, since #472) | [R3TextPlaceholderKeys](real-dynamodb-2026-12-10/R3TextPlaceholderKeys.json.gz) |

## Error texts

Many outcomes match while the text differs.

- **The `1 validation error detected: ` prefix:** the standalone PutItem,
  UpdateItem and DeleteItem put it before their expression errors. The
  transactional ones do not. Since #472 minidyn puts it before the bad number,
  number overflow and long attribute name errors of PutItem and UpdateItem.
  Before the expression errors, an empty attribute name and an empty set it
  keeps Local's text, without the prefix, and an empty set of an UpdateItem
  value keeps the wrapper: recorded differences that #472 left in place
  ([R3TextAttributeType](real-dynamodb-2026-12-10/R3TextAttributeType.json.gz),
  [R3TextOverlap](real-dynamodb-2026-12-10/R3TextOverlap.json.gz),
  [R2OrderUpdateSize](real-dynamodb-2026-12-10/R2OrderUpdateSize.json.gz),
  [ItemConvertReserved](real-dynamodb-2026-12-10/ItemConvertReserved.json.gz),
  [TxnReturnValuesOrder](real-dynamodb-2026-12-10/TxnReturnValuesOrder.json.gz)).
- **A bad number beside a null set member:** in an item it is the bare text,
  with no prefix; in `ExpressionAttributeValues` it keeps the wrapper,
  `ExpressionAttributeValues contains invalid value: The parameter cannot be
  converted to a numeric value: abc for key :v`
  ([ItemNullBinarySet](real-dynamodb-2026-12-10/ItemNullBinarySet.json.gz),
  [R2WriteNullBS](real-dynamodb-2026-12-10/R2WriteNullBS.json.gz)). minidyn
  does the same since #472. The records have the two values side by side in a
  List; minidyn follows them too where both are members of one set, and for a
  number past the range keeps the text it had. That holds for a null in a
  String Set or Number Set: beside one in a Binary Set minidyn reports the null
  member first (#471).
- **Two errors in one message:** several field-level checks are reported
  together as `2 validation errors detected: `.
- **Full texts:** the rows above quote each one.

### Texts #472 took from the record of another case

No record covers these. minidyn gives each the recorded text of the case that
the same code serves.

- A bad number in the `ExpressionAttributeValues` of a PutItem has the prefix,
  as recorded for UpdateItem's values and PutItem's item. A number past the
  range there keeps its wrapper and has no prefix.
- The bare bad-number text, for every operation that takes expression values,
  is recorded for Scan and UpdateItem
  ([R3TextPlaceholderKeys](real-dynamodb-2026-12-10/R3TextPlaceholderKeys.json.gz)).
- A transactional Update of an item a new index left out has the text recorded
  for UpdateItem: in a `ValidationError` reason for a wrong type, and as the
  error of the request for an oversized value.
- A multi-attribute index names the attribute and the index in the format
  recorded for single-attribute indexes. The text for a key over the limit of
  all its attributes together is unchanged.

## What is random on real DynamoDB

These answers vary between identical requests, so minidyn keeps its own fixed
choice (D1 level 3). Tests must not pin the real answer:

- which of two invalid key attributes is reported (#305, #396);
- which entry survives when BatchGetItem names one table both ways (#348);
- a `LastEvaluatedKey` at the end of the partition or index range (#153);
- the order of indexes while they are CREATING (#454);
- the order in which several unused names or values are listed (#242);
- which of several keys that are not placeholders is reported (#242);
- which of two invalid numbers in one values map is reported (#296).

## Follow-up issues

The fixes where real DynamoDB differs from minidyn are tracked separately:

- #463: request enums in DynamoDB's order (fixed)
- #464: billing of reads, ConditionChecks and transactional index writes (fixed)
- #465: `UPDATED_OLD` and `UPDATED_NEW` on nested paths (fixed)
- #466: `LastEvaluatedKey` and `ExclusiveStartKey` at the end of a range, the
  1 MB page and `Limit` values (fixed)
- #467: `CONVERT` as an attribute name
- #468: the 1 MiB expression size limit (fixed: `interpreter.CheckExpressionTotalSize`)
- #469: table descriptions
- #470: table ARNs and token parameters (fixed; any region and account stay
  accepted, by decision)
- #471: the order of key, size and transaction checks
- #472: error texts (fixed, but for the prefix of expression errors)
- #473: four expression error texts of round 3 (fixed)

## Re-running

```bash
go run ./tools/probe-real -list
go run ./tools/probe-real -profile <profile> -region <region> -out <dir> -case '^R2Cap'
go run ./tools/probe-real -engine minidyn -out <dir> -case '^R2'   # in-process, free
go run ./tools/probe-real -out <dir> -case '^R3Text'               # round 3, 6 minutes
go run ./tools/probe-real -slow -case '^R2TableIndexOrderUpdate$'  # index creation, minutes
go run ./tools/probe-real -cleanup                                 # tables left by a crash
```

The probes create pay-per-request tables named `m224-...` and delete them when
they end. Slow cases wait for:

- an index backfill (9 to 43 minutes on 2026-12-10);
- a token to expire (11 minutes);
- descriptions 10 minutes apart.
