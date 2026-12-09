# Key schemas hold ordered lists of hash and range attributes

**Status:** Accepted

## Context

DynamoDB lets a global secondary index have a partition key of up to 4
attributes and a sort key of up to 4 attributes (#239). minidyn's key schema
held exactly one of each, and it did not fail when a request asked for more:
`parseKeySchema` set `HashKey` for each `HASH` element and `RangeKey` for every
other element, so the **last** of each won and no error was returned.

A GSI created on `a, b | c, d` was stored and described as an index on `b | d`.
A `Query` on `a = :a AND b = :b` then failed with `Query condition missed key
schema element`, and one on `b = :b` alone succeeded with the items of every
`a`. #212 made the request fail instead (a `ValidationException` that says
multi-attribute keys are not supported yet), which stops the wrong results and
leaves the feature unmet.

The singular fields were read at about thirty sites of `core` and built in 64
literals of its tests; nothing in `server`, `aws-v2/client`, `capacity` or
`types` reads them, because the front ends only map `KeySchemaElement` lists in
and out. The key condition is analyzed three times per request, by three
functions in the interpreter: `ValidateKeyCondition` takes one hash and one
range attribute name, `KeyConditionHashPlaceholder` only the hash one, and
`KeyConditionPlaceholders` lists the placeholders of every attribute and takes
neither.

DynamoDB Local (the image pinned in `e2e/setup.go`) was probed for this
decision; every case is a parity test in
`e2e/parity_multi_attribute_gsi_test.go` or, for the validation order, in
`e2e/parity_table_definitions_test.go`:

- A GSI key schema is a list of HASH elements (1 to 4) followed by RANGE
  elements (0 to 4), at most 8 in total. A hash-only GSI of 2, 3 or 4
  attributes is valid, and a GSI hash may include the table's own key
  attributes. The elements may have different scalar types.
- The table key and an LSI keep one hash plus at most one range element: three
  elements are `Key Schema too big`.
- Local reads the elements one at a time: for each, its type, its name, whether
  the name came before, and whether a HASH element follows a RANGE one. A
  problem of an element comes before one of the next, whatever its kind: `[c R,
  a H, a H]` is `Invalid key order`, and `[a H, c R, a H, c R]` is `Two keys can
  not have the same name`. After the elements, it reports no HASH element, then
  (for a GSI) more than 4 hash, then more than 4 range elements. The total
  number of elements of a GSI is read before any element: 9 elements are `Key
  Schema too big`, before a nameless element or a HASH after a RANGE.
- A key attribute without a definition is `Attribute b is not defined in
  AttributeDefinitions`, for the first one in schema order, hash or range alike.
  It comes after the counts.
- An `AttributeDefinition` whose type is not `B`, `N` or `S` is `Member must
  satisfy enum value set: [B, N, S]`, whether a key uses the attribute or not.
  A `CreateTable` reads it in the entry, so a repeated name that comes after it
  is not reported; an `UpdateTable` that changes an index reads it after the
  types of all the entries against the table's.
- `DescribeTable` lists a GSI key schema exactly as sent, in order.

**Planned for the second pull request.** The Query, write and paging behavior of
multi-attribute keys was probed against Local in the design of #239 (the
`feature-239-multi-attribute-gsi` branch, `docs/design-239.md`, not merged); the
second pull request repeats the probes it needs as parity tests and decides
them there. The data model of this ADR is chosen for them:

- The stored key of an item in an index is the concatenation, in schema order,
  of the existing typed parts (`appendKeyPart`: #147, #148, #149, #219). Each
  part is prefix-free and order-preserving, and a position of the key always
  has the same attribute type, so keys sort in tuple order and the encoding of
  any leading sequence of key attributes is a prefix of exactly the keys that
  agree with it, as one contiguous run.
- A Query seeks the prefix made of all hash attributes and the leading range
  attributes that have an equality condition.
- The key condition is analyzed once per request into its per-attribute
  conditions and validated against the two lists in Local's order, with the
  multi-attribute texts for a schema that has more than one attribute in a part.
- A write validates the primary key, then each index in turn, one attribute at
  a time in schema order, and only then decides that an item is sparse in an
  index.

## Decision

A key schema is two ordered lists, `Hash` and `Range`, in the order of the
request. A table's primary key and an LSI are validated to one hash and at most
one range attribute (two elements at most); a GSI to at most 4 and 4, 8 in
total. The singular `HashKey` and `RangeKey` fields are removed. The primary
key, which has at most one of each, gets `hashName()` and `rangeName()`
accessors that return `""` when their list is empty, so code that needs "the"
key attribute of the table cannot panic on `Hash[0]` of a zero-value schema;
`attrs()` walks both lists for the code that treats them alike.

`validateKeySchemaShape` is the one place that reads a key schema's shape, for
the table, an LSI and a GSI, in Local's order (above). It was extended, not
replaced by one parser per kind of schema: the split between checking a request
and building a `keySchema` (`parseKeySchema`) already exists.

A global index with more than one attribute in a part is still rejected, with a
`ValidationException` that names the index, so that no key schema is ever
silently reduced to one attribute. The check (`rejectMultiAttribute`) is
minidyn's own, so it is the last thing a `CreateTable` and an `UpdateTable`
report, after the capacity check: a request Local rejects gets Local's error.

The attribute definitions of a request are checked for their type (`B`, `N`,
`S`) as Local does, and the own text for a key attribute of another type is
removed: it can no longer be reached.

The alternatives were considered and rejected:

- **Keep `HashKey` and `RangeKey`, add `ExtraHash` and `ExtraRange` slices.**
  Smallest diff, but every site that is not updated keeps reading one attribute
  and compiles, which is the bug of #239. Removing the fields makes the compiler
  list the sites.
- **Store a synthetic attribute per index, built by joining the values of the
  key attributes.** It breaks the typed order (N would compare as text, or need
  its own join format), `DescribeTable` and projections would show it or have to
  hide it, and a partial prefix would need its own format. The existing
  encoding already solves ordering and delimiting.
- **Length-prefix each part instead of terminating it.** Keys of different
  lengths would sort by length first, which breaks the order of S and B values
  and would replace #148 and #149, for no gain over the terminators that are
  already there.
- **A single ordered `[]keyElement{Name, KeyType}` list, the wire shape.** It
  mirrors `KeySchemaElement` and keeps the request order, but every reader would
  then filter by `KeyType` to find the hash attributes, the table key could hold
  any number of elements, and the invariant "HASH first" would live in a check
  instead of in the type. Two lists make the rules (hash counted and sought
  separately from range, a prefix of the range list) the shape of the data; the
  wire order is rebuilt by `describe()`.
- **A sorted structure of nested maps per index (hash tuple, then range
  tuple).** More code than sorted strings, and it breaks D9: keys stay opaque
  strings that `SortedKeys`, snapshots and `restore` already handle.
- **One `parseTableKeySchema`, `parseLSIKeySchema` and `parseGSIKeySchema` that
  validate and build together.** It would duplicate the walk over the elements
  three times with other limits, or hide the differences behind a shared
  splitter; the existing validator already takes the kind of schema as a
  parameter and one loop reads all three.
- **Reject the guard's schemas at the shape check, as #212 did.** It reports
  the unsupported schema before the problems Local reports, and a request that
  Local rejects would get minidyn's error instead of Local's.
- **Reject multi-attribute GSIs for good.** Smallest change and satisfies "never
  silently reduced", but leaves the feature of #239 unmet. Kept only as the
  temporary guard.

## Consequences

**Positive.** No key schema is silently reduced, and none is rejected for a
reason Local does not give: the limits, the order of the elements, the repeated
attributes and the attribute types follow Local's text and order, for a table, a
local index and a global index, in `CreateTable` and in `UpdateTable`.
`DescribeTable` lists every attribute of a key. The type change lists every site
that assumed one attribute, and the rest of the feature can build on the lists
without another change of the model.

**Negative.**

- minidyn now rejects key schemas it accepted before and that DynamoDB never
  accepted: a GSI with more than 4 hash or 4 range attributes or more than 8
  elements, and an attribute definition with a type other than `B`, `N` or `S`
  that no key uses. A consumer's test using such a schema starts failing. Release
  note.
- Error texts and order change where they differed from Local: the first key
  attribute without a definition, in schema order, is the one named; the order
  of a repeated attribute and a HASH after a RANGE follows Local's
  element-by-element reading; and `... key attribute "x" has invalid type
  "BOOL"; key attributes must be scalar types S, N, or B.` is replaced by
  `Member must satisfy enum value set: [B, N, S]`. Consumers matching the old
  text break.
- Core can build a table with a multi-attribute index through `AddIndexes`
  without `ValidateCreate` (the guard is there). Such an index fails every write
  (`keySchema.getKeyValue`) instead of storing under a cut key.
- The accessors `hashName` and `rangeName` are only correct for a schema with at
  most one attribute in each part. Until the storage reads the lists, the
  guard is what makes that true for a global index.
- A multi-attribute GSI is still not supported: a `CreateTable` or an
  `UpdateTable` that creates one fails. The parity cases that Local accepts
  carry `knownIssue: "#239"` until the next pull request.

**Transition.** The change lands in two pull requests. Until the second one,
`rejectMultiAttribute` rejects a multi-attribute GSI with `Multi-attribute
global secondary index keys are not supported yet (#239)`, so that no schema is
silently reduced at any commit. It is deleted by the second pull request. It is
not an intentional divergence from DynamoDB, so it has no entry in the
divergence list of `e2e/README.md` beyond the one #212 wrote; the
`knownIssue: "#239"` markers on the accepted parity cases track it.

**Neutral.** The front ends (`server`, `aws-v2/client`) and `capacity` do not
change. `server/requests.go` does not change. The own text for an attribute
definition of the wrong type is gone: Local's replaces it.

## References

- `core/key_schema.go` — the key schema type, its accessors and the key of an item
- `core/index.go` — `validateKeySchemaShape`, `rejectMultiAttribute`
- `core/table.go` — `parseKeySchema`, `checkAttributeDefinitions`,
  `validateAttributeDefinition`
- `e2e/parity_multi_attribute_gsi_test.go` — the parity cases of this change
- `docs/architecture.md` — D3 (validation order) and D9 (storage and keys)
- #239, #147, #148, #149, #219, #212, #258
