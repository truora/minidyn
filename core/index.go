package core

import (
	"errors"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/truora/minidyn/types"
)

const (
	msgInvalidGSIName    = "Invalid global secondary index name"
	msgNotAGlobalIndex   = "Cannot delete an index that is not a GlobalSecondaryIndex"
	msgInvalidIndexName  = "Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'"
	msgNoProjection      = "Indexes must have a projection specified"
	msgNoKeySchema       = "No defined key schema.  A key schema containing at least a hash key must be defined for all tables"
	msgKeySchemaTooBig   = "Key Schema too big.  Key Schema must at most consist of the hash and range key of a table"
	msgKeyNotHashOrRange = "One or more keys is not specified as being hash or range."
	msgTwoKeysSameName   = "Two keys can not have the same name"
	msgNoHashKey         = "No Hash Key specified in schema.  All Dynamo DB tables must have exactly one hash key"
	msgTooManyHashKeys   = "Too many hash keys specified.  All Dynamo DB tables must have exactly one hash key"
	// msgMultiAttributeKey is minidyn's own text: DynamoDB Local takes up to four attributes in
	// each part of a global index key, and minidyn does not support that yet (#239).
	msgMultiAttributeKey    = "Multi-attribute global secondary index keys are not supported yet (#239)"
	msgKeyOrder             = "Invalid key order. Hash Key must be specified first in key schema, Range Key must be specifed second"
	msgNoAttributeSchema    = "No Attribute Schema Defined"
	msgDuplicateGSI         = "Two global secondary indices have the same name"
	msgDuplicateLSI         = "Two local secondary indices have the same name"
	msgIndexNameClash       = "Local Secondary Indices AND Global Secondary Indices must have different names"
	msgLSIOnHashTable       = "Local Secondary indices are not allowed on hash tables, only hash and range tables"
	msgLSIHashMismatch      = "Local Secondary indices must have the same hash key as the main table"
	msgLSINoRange           = "Local secondary indices must have a range key"
	msgLSIRangeUndefined    = "Local Secondary Index range key not specified in Attribute Definitions.Type unknown."
	msgUndefinedAttribute   = "Attribute %s is not defined in AttributeDefinitions"
	msgTypeRedefined        = "invalid attribute, SchemaElement redefined should be of same type as previously defined"
	msgEmptyGSIList         = "GSI list is empty/invalid"
	msgKeyAttributeNameSize = "Names of key attributes and attributes projected into an index must be between 1 and 255 characters, inclusive"
	msgNoKeyAttribute       = "Attribute name must be specified."
	msgDuplicateAttribute   = "Cannot have two attributes with the same name"
	msgUnusedAttributes     = "The number of attributes in key schema must match the number of attributes defined in attribute definitions."
	msgNoAttributeType      = "Invalid Attribute value. Must contain exactly one of the supported datatypes."
	msgAttributeTypeEnum    = "Member must satisfy enum value set: [B, N, S]"
	msgNullGSIAction        = "Update global secondary index action is null"
	msgOneUpdatePerName     = "Only one global secondary index update per index is allowed simultaneously."
	msgIndexExists          = "Attempting to create an index which already exists"
	msgNoSuchIndex          = "The table does not have the specified index: "
	msgGSIConsistentRead    = "Consistent reads are not supported on global secondary indexes"
	msgIndexLimit           = "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table"
)

// The messages of the projection of an index (#369), as DynamoDB Local words them. Local's text
// for the count of the projected names speaks of 20 attributes and of local indexes, whatever the
// indexes and the limit are (it counts 100, across all the indexes of the table).
const (
	msgProjectionType    = "Projection type must be INCLUDE, ALL, or KEYS_ONLY"
	msgNonKeyNotInclude  = "No attributes should be specified to be projected unless projection type is INCLUDE"
	msgIncludeNeedsNames = "If Projection type INCLUDE is specified, some non-key attributes to include in the projection must be specified as well"
	msgTooManyProjected  = "No more than 20 attributes per table can be projected into Local Secondary Indices"
	maxProjectedNames    = 100
)

// keyTypeHash and keyTypeRange are the two key types of a key schema element.
const (
	keyTypeHash  = "HASH"
	keyTypeRange = "RANGE"
)

// The billing modes of a table.
const (
	billingProvisioned   = "PROVISIONED"
	billingPayPerRequest = "PAY_PER_REQUEST"
)

// The messages of the table settings (#199), as DynamoDB Local words them.
const (
	msgNothingToUpdate   = "Nothing to update"
	msgSameThroughput    = "The requested throughput value equals the current value"
	msgTableThroughput   = "Table read and write throughput must be at least 1, and cannot be null"
	msgGSIThroughput     = "Global Secondary Index's read and write throughput must be at least 1, and cannot be null"
	msgNoTableThroughput = "No provisioned throughput specified for the table"
	msgNoGSIThroughput   = "No provisioned throughput specified for the global secondary index"
	msgDeletionProtected = "Resource cannot be deleted as it is currently protected against deletion. Disable deletion protection first."
	msgLimitOutsideRange = "One or more parameter values were invalid: Requested %s for OnDemandThroughput for table is outside of valid range"
	msgBadBillingMode    = "1 validation error detected: Value '%s' at 'billingMode' failed to satisfy constraint: Member must satisfy enum value set: [PROVISIONED, PAY_PER_REQUEST]"
	msgIndexOnDemand     = "One or more parameter values were invalid: ProvisionedThroughput should not be specified for index: %s when BillingMode is PAY_PER_REQUEST"
)

// validateIndexName checks the name of an index sent to CreateTable or to UpdateTable. The rules
// are the ones of a table name (ValidateTableName).
func validateIndexName(name *string) error {
	return ValidateTableName(types.StringValue(name))
}

func validNameRune(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' || r == '.'
}

// validateIndexShape checks what every index definition needs, in the order DynamoDB reports it:
// a projection (#369: its type, its names, then the count of the names across the table's indexes,
// projected being the count of the indexes read before this one), then a key schema of the right
// shape (up to four attributes in each part of the key of a global index, #239).
func validateIndexShape(indexName string, projection *types.Projection, keySchema []*types.KeySchemaElement, global bool, projected int) error {
	if projection == nil || types.StringValue(projection.ProjectionType) == "" {
		return validationError(msgNoProjection, "index", indexName)
	}

	if err := validateProjection(indexName, projection, projected); err != nil {
		return err
	}

	return validateKeySchemaShape(keySchema, global, "index", indexName)
}

// validateProjection checks the projection of an index as DynamoDB Local does: the type is one of
// the three, only INCLUDE lists attributes and it lists at least one, each name in order is
// present, 1 to 255 bytes long and not one listed before, and the names of all the indexes of the
// table (an index counts what it lists, a key attribute and a name another index lists too
// included) are at most 100.
func validateProjection(indexName string, projection *types.Projection, projected int) error {
	typ, names := *projection.ProjectionType, projection.NonKeyAttributes

	switch {
	case typ != "INCLUDE" && typ != "ALL" && typ != "KEYS_ONLY":
		return validationError(msgProjectionType, "index", indexName)
	case typ != "INCLUDE" && len(names) > 0:
		return validationError(msgNonKeyNotInclude, "index", indexName)
	case typ == "INCLUDE" && len(names) == 0:
		return validationError(msgIncludeNeedsNames, "index", indexName)
	case typ != "INCLUDE":
		return nil
	}

	seen := make(map[string]struct{}, len(names))

	for _, name := range names {
		if name == nil {
			return validationError(msgNoKeyAttribute, "index", indexName)
		}

		if n := len(*name); n == 0 || n > keyNameLimit {
			return validationError(msgKeyAttributeNameSize, "index", indexName)
		}

		if _, ok := seen[*name]; ok {
			return validationError(msgDuplicateAttribute, "index", indexName)
		}

		seen[*name] = struct{}{}
	}

	if projected+len(names) > maxProjectedNames {
		return validationError(msgTooManyProjected, "index", indexName, "limit", strconv.Itoa(maxProjectedNames))
	}

	return nil
}

// projectedNames counts the attribute names the indexes of the table list in their projections,
// and the ones of the indexes of a CreateTable request read so far (built, not yet in the table).
func (t *Table) projectedNames(built map[string]*index) int {
	count := 0

	for _, indexes := range []map[string]*index{t.Indexes, built} {
		for _, idx := range indexes {
			if idx != nil && idx.projection != nil {
				count += len(idx.projection.NonKeyAttributes)
			}
		}
	}

	return count
}

// checkKeyElementPresent rejects an element with no key type, then one with no name. One sent as an
// empty string, which raw JSON can do (#417), is not one left out: the type is no HASH, so a range
// one, and the name is one that no attribute definition has.
func checkKeyElementPresent(element *types.KeySchemaElement, detail []string) error {
	if element == nil || element.KeyType == "" && !element.KeyTypeEmpty {
		return validationError(msgKeyNotHashOrRange, detail...)
	}

	if element.AttributeName == "" && !element.AttributeNameEmpty {
		return validationError(msgNoKeyAttribute, detail...)
	}

	return nil
}

// The most elements a key schema has: a hash and a range key for the table and a local index, and
// up to four of each, eight in all, for a global index (#239).
const (
	maxKeyElements       = 2
	maxGlobalKeyElements = 8
	maxGlobalKeyPart     = 4

	msgTooManyPartitionKeys = "Too many partition keys. GSI can have at most 4 partition keys"
	msgTooManySortKeys      = "Too many sort keys. GSI can have at most 4 sort keys"
)

// validateKeySchemaShape checks the shape of a key schema in the order DynamoDB Local reports it:
// that it has elements and not more than it takes (a hash and a range key, or eight for a global
// index), then each element in order (its type, then its name, whether the name came before, then,
// for a hash one, whether a range one came before), then that there is a hash key and, as the
// table and a local index take one, not more than one, and for a global index not more than four
// hash and four range ones. A problem of an element comes before one of the next, whatever its
// kind. The detail says what the schema belongs to.
func validateKeySchemaShape(schema []*types.KeySchemaElement, global bool, detail ...string) error {
	if len(schema) == 0 {
		return validationError(msgNoKeySchema, detail...)
	}

	switch {
	case global && len(schema) > maxGlobalKeyElements:
		return validationError(msgKeySchemaTooBig, withReason(detail, len(schema), "elements", maxGlobalKeyElements)...)
	case !global && len(schema) > maxKeyElements:
		return validationError(msgKeySchemaTooBig, detail...)
	}

	names := make(map[string]struct{}, len(schema))
	hashes, ranges := 0, 0

	for _, element := range schema {
		if err := checkKeyElementPresent(element, detail); err != nil {
			return err
		}

		if _, ok := names[element.AttributeName]; ok {
			return validationError(msgTwoKeysSameName, detail...)
		}

		names[element.AttributeName] = struct{}{}

		// as DynamoDB Local does for a table and a global index, any key type but HASH is a
		// range one, an empty one (#417) too; a local index needs a RANGE one
		if element.KeyType != keyTypeHash {
			ranges++

			continue
		}

		if ranges > 0 {
			return validationError(msgKeyOrder, detail...)
		}

		hashes++
	}

	switch {
	case hashes == 0:
		return validationError(msgNoHashKey, detail...)
	case hashes > 1 && !global:
		return validationError(msgTooManyHashKeys, detail...)
	case hashes > maxGlobalKeyPart:
		return validationError(msgTooManyPartitionKeys, withReason(detail, hashes, "hash attributes", maxGlobalKeyPart)...)
	case ranges > maxGlobalKeyPart:
		return validationError(msgTooManySortKeys, withReason(detail, ranges, "range attributes", maxGlobalKeyPart)...)
	}

	return nil
}

// withReason is detail with the count that is over its limit: "5 hash attributes, at most 4".
func withReason(detail []string, count int, what string, limit int) []string {
	reason := strconv.Itoa(count) + " " + what + ", at most " + strconv.Itoa(limit)

	return append(slices.Clone(detail), "reason", reason)
}

// rejectMultiAttribute rejects a global index key with several attributes in a part, which DynamoDB
// Local takes (up to four of each) and minidyn can't key an index by yet (#239). It is minidyn's
// own error, read after everything Local rejects, so that no key is silently cut to one attribute.
func rejectMultiAttribute(ks keySchema, indexName string) error {
	if ks.isMultiAttribute() {
		return validationError(msgMultiAttributeKey, "index", indexName)
	}

	return nil
}

type indexType string

const (
	indexTypeGlobal indexType = "global"
	indexTypeLocal  indexType = "local"
)

type index struct {
	keySchema  keySchema
	sortedKeys []string
	sortedRefs [][2]string // used for searching
	// ordered is every (primary key, index key) pair sorted by index key then primary key,
	// built lazily by the first query (nil until then) and kept in step by setRef, so queries
	// can binary-search it and a write does not discard it.
	ordered    [][2]string
	typ        indexType
	projection *types.Projection
	Table      *Table
	refs       map[string]string
	createdAt  time.Time
	// provisionedThroughput is what the index was created with (nil for on-demand tables).
	provisionedThroughput *types.ProvisionedThroughput
}

func newIndex(t *Table, typ indexType, ks keySchema) *index {
	ks.Secondary = true

	return &index{
		keySchema:  ks,
		sortedKeys: []string{},
		typ:        typ,
		Table:      t,
		refs:       map[string]string{},
	}
}

func (i *index) Clear() {
	i.sortedKeys = []string{}
	i.refs = map[string]string{}
	i.ordered = nil
}

// ProjectItem returns the attributes visible through this index's projection (ALL, KEYS_ONLY, INCLUDE).
// For ALL or unknown types, it returns a full shallow copy of the item.
func (i *index) ProjectItem(item map[string]*types.Item) map[string]*types.Item {
	if i == nil || i.projection == nil {
		return copyItem(item)
	}

	pt := ""
	if i.projection.ProjectionType != nil {
		pt = *i.projection.ProjectionType
	}

	switch pt {
	case "", "ALL":
		return copyItem(item)
	case "KEYS_ONLY":
		return i.projectKeysOnly(item)
	case "INCLUDE":
		return i.projectInclude(item)
	default:
		return copyItem(item)
	}
}

// readItem returns what a Query or Scan reading this index sees of a stored item: its projection,
// except that an LSI reads the attributes it does not project from the table when the request
// asks for ALL_ATTRIBUTES or names attributes in a ProjectionExpression (#202). A GSI never does.
func (i *index) readItem(item map[string]*types.Item, input QueryInput) map[string]*types.Item {
	if i.typ == indexTypeLocal {
		switch {
		case input.Select == selectAllAttributes:
			return copyItem(item)
		case input.ProjectionExpression != "" && input.projection != nil:
			// The caller's ProjectChecked builds a new item and does not mutate this one.
			return item
		case input.ProjectionExpression != "":
			return copyItem(item)
		}
	}

	return i.ProjectItem(item)
}

// fetchesFromTable tells whether a Query of this index reads the item from the table too, which
// DynamoDB bills as a read of the table. An LSI does it when the request needs attributes the
// index may not hold: ALL_ATTRIBUTES, or any ProjectionExpression (one that names only projected
// attributes included). An index that projects everything never does, and neither does a GSI.
func (i *index) fetchesFromTable(input QueryInput) bool {
	if i.typ != indexTypeLocal || i.projectsAll() {
		return false
	}

	return input.Select == selectAllAttributes || input.ProjectionExpression != ""
}

// projectsAll tells whether the index holds every attribute of the item.
func (i *index) projectsAll() bool {
	pt := ""
	if i.projection != nil && i.projection.ProjectionType != nil {
		pt = *i.projection.ProjectionType
	}

	return pt != "KEYS_ONLY" && pt != "INCLUDE"
}

// unprojected returns the attributes among names this index does not project, sorted. It asks
// ProjectItem what survives for an item holding every name, so it follows the projection types.
// Running a probe item through ProjectItem is deliberate: it reuses the one projection
// implementation instead of keeping a parallel attribute-set helper that could drift from it.
func (i *index) unprojected(names []string) []string {
	probe := make(map[string]*types.Item, len(names))
	for _, name := range names {
		probe[name] = &types.Item{}
	}

	projected := i.ProjectItem(probe)

	var missing []string

	for _, name := range names {
		if _, ok := projected[name]; !ok {
			missing = append(missing, name)
		}
	}

	sort.Strings(missing)

	return missing
}

func (i *index) projectKeysOnly(item map[string]*types.Item) map[string]*types.Item {
	out := make(map[string]*types.Item)
	maps.Copy(out, i.Table.KeySchema.getKeyItem(item))
	maps.Copy(out, i.keySchema.getKeyItem(item))

	return out
}

func (i *index) projectInclude(item map[string]*types.Item) map[string]*types.Item {
	out := i.projectKeysOnly(item)

	for _, namePtr := range i.projection.NonKeyAttributes {
		if namePtr == nil {
			continue
		}

		name := *namePtr
		if v, ok := item[name]; ok {
			out[name] = v
		}
	}

	return out
}

// putData indexes item under its index key, moving or dropping the entry an earlier
// version of the item had.
func (i *index) putData(key string, item map[string]*types.Item) error {
	indexKey, err := i.keySchema.GetKey(i.Table.AttributesDef, item)
	if err != nil {
		return err
	}

	i.setRef(key, indexKey)

	return nil
}

// backfill indexes every item of the table, as DynamoDB does when it creates an index on a
// table that already holds items. An item is left out when:
//   - it has no index key attribute (the index is sparse);
//   - its index key is an empty string or binary;
//   - its index key is over the size limit: 2048 bytes for a hash key, 1024 for a range key (#274);
//   - its index key attribute has another data type than the attribute definition
//     (ErrInvalidAtrributeValue).
//
// The developer guide, under "Phases of index creation", says the violating keys are not present
// in the index and do not interfere with its creation. An N value DynamoDB cannot store is not
// among them: every write validates N values (#226), so no stored item holds one.
//
// Any other GetKey error is an invariant failure: for a secondary schema GetKey gives no other.
// It is returned, not skipped, so a bug cannot silently hide an item from the index. The caller
// runs backfill while it builds the index, before the table is touched, so UpdateTable rejects
// the request and changes nothing instead of failing half-applied.
func (i *index) backfill() error {
	for _, key := range i.Table.SortedKeys {
		item := i.Table.Data[key]

		if i.keySchema.hasEmptyOrOversizedKey(i.Table.AttributesDef, item) {
			continue
		}

		indexKey, err := i.keySchema.GetKey(i.Table.AttributesDef, item)
		if err != nil {
			if errors.Is(err, ErrInvalidAtrributeValue) {
				continue
			}

			return err
		}

		i.setRef(key, indexKey)
	}

	return nil
}

// delete drops the entry of the item with primary key key. The entry is found through refs, not
// by encoding the stored item again: an item that violates the index key schema is not indexed
// and has no key to encode (see backfill).
func (i *index) delete(key string) {
	i.setRef(key, "")
}

// setRef points the item with primary key key at indexKey, or drops it from the index
// when indexKey is "" (the item lacks the index key), keeping sortedKeys in step.
func (i *index) setRef(key, indexKey string) {
	old, exists := i.refs[key]
	if exists && old == indexKey {
		return
	}

	// An item that was not indexed and still has no index key changes nothing.
	if !exists && indexKey == "" {
		return
	}

	if exists {
		i.removeOrdered(key, old)
		delete(i.refs, key)

		pos := sort.SearchStrings(i.sortedKeys, old)
		if pos < len(i.sortedKeys) && i.sortedKeys[pos] == old {
			i.sortedKeys = slices.Delete(i.sortedKeys, pos, pos+1)
		}
	}

	if indexKey == "" {
		return
	}

	i.refs[key] = indexKey
	pos := sort.SearchStrings(i.sortedKeys, indexKey)
	i.sortedKeys = slices.Insert(i.sortedKeys, pos, indexKey)

	if i.ordered != nil {
		at := i.orderedPos(key, indexKey)
		i.ordered = slices.Insert(i.ordered, at, [2]string{key, indexKey})
	}
}

// orderedPos is where the pair (key, indexKey) is, or would go, in i.ordered.
func (i *index) orderedPos(key, indexKey string) int {
	return sort.Search(len(i.ordered), func(x int) bool {
		if i.ordered[x][1] != indexKey {
			return i.ordered[x][1] > indexKey
		}

		return i.ordered[x][0] >= key
	})
}

// removeOrdered drops the pair (key, indexKey) from i.ordered when it is built.
func (i *index) removeOrdered(key, indexKey string) {
	if i.ordered == nil {
		return
	}

	at := i.orderedPos(key, indexKey)
	if at < len(i.ordered) && i.ordered[at] == [2]string{key, indexKey} {
		i.ordered = slices.Delete(i.ordered, at, at+1)
	}
}

// orderedRefs returns every (primary key, index key) pair sorted by index key, then primary
// key, rebuilding the order only after the index changed.
func (i *index) orderedRefs() [][2]string {
	if i.ordered != nil {
		return i.ordered
	}

	ordered := make([][2]string, 0, len(i.refs))
	for k, v := range i.refs {
		ordered = append(ordered, [2]string{k, v})
	}

	sort.Slice(ordered, func(x, y int) bool {
		if ordered[x][1] != ordered[y][1] {
			return ordered[x][1] < ordered[y][1]
		}

		return ordered[x][0] < ordered[y][0]
	})

	i.ordered = ordered

	return ordered
}

// startSearch prepares sortedRefs, the (primary key, index key) pairs in search order. With
// onlyPrefix, only index keys starting with prefix are kept (see Table.fetchQueryData), which
// must match the keys the search walks.
func (i *index) startSearch(scanForward bool, prefix string, onlyPrefix bool) {
	refs := i.orderedRefs()

	if onlyPrefix {
		lo := sort.Search(len(refs), func(j int) bool { return refs[j][1] >= prefix })
		n := sort.Search(len(refs)-lo, func(j int) bool { return !strings.HasPrefix(refs[lo+j][1], prefix) })
		refs = refs[lo : lo+n]
	}

	// sortedRefs is consumed by getPrimaryKey, so it gets its own copy.
	i.sortedRefs = make([][2]string, len(refs))

	if scanForward {
		copy(i.sortedRefs, refs)

		return
	}

	for j, r := range refs {
		i.sortedRefs[len(refs)-1-j] = r
	}
}

// skipPast drops the entries of sortedRefs a search resumed after an ExclusiveStartKey does
// not visit, and returns how many there were. The start key is a primary key and an index
// key, and it need not belong to an item (#258).
//
// Entries are ordered by (index key, primary key) and the search resumes right after the
// start key in that order, going either way. This is a D1 level-3 choice: DynamoDB Local
// orders entries that share an index key by an internal rule that can't be matched, so
// minidyn seeks in its own tie order, the one its LastEvaluatedKey comes from. A start key
// inside a run of equal index keys then never repeats or loses an entry.
func (i *index) skipPast(startPK, startIK string, forward bool) int {
	size := len(i.sortedRefs)

	// sortedRefs is in search order: ascending when going forward.
	asc := func(j int) [2]string {
		if forward {
			return i.sortedRefs[j]
		}

		return i.sortedRefs[size-1-j]
	}

	pos := sort.Search(size, func(j int) bool {
		r := asc(j)

		return r[1] > startIK || (r[1] == startIK && r[0] >= startPK)
	})
	exact := pos < size && asc(pos) == [2]string{startPK, startIK}

	n := skipped(pos, exact, size, forward)
	i.sortedRefs = i.sortedRefs[n:]

	return n
}

// skipped returns how many entries a search skips to resume after a start key, of size
// entries in all. pos is where the start key sorts in ascending order and exact tells if an
// entry equals it. Going forward the walk skips what sorts before it and the entry itself;
// going backward, what sorts at or after it.
func skipped(pos int, exact bool, size int, forward bool) int {
	if !forward {
		return size - pos
	}

	if exact {
		return pos + 1
	}

	return pos
}

func (i *index) getPrimaryKey(indexKey string) (string, bool) {
	if len(i.sortedRefs) > 0 {
		key := i.sortedRefs[0]
		pk, ik := key[0], key[1]

		i.sortedRefs = i.sortedRefs[1:len(i.sortedRefs)]

		if indexKey == ik {
			return pk, true
		}
	}

	return "", false
}

func (i *index) count() int64 {
	return int64(len(i.sortedKeys))
}

// ValidateConsistentRead rejects ConsistentRead true on a GSI, which DynamoDB serves from an
// eventually consistent copy. The table and an LSI accept it, and an unknown index is
// ValidateSearchIndex's to report. The error comes right after the unknown index for a Scan,
// so the front ends call it ahead of their pre-check of the expression attributes; a Query
// reports it after the placeholders, where SearchData runs it.
func (t *Table) ValidateConsistentRead(name string, consistentRead bool) error {
	if _, ok := t.globalIndex(name); consistentRead && ok {
		return validationError(msgGSIConsistentRead, "index", name)
	}

	return nil
}
