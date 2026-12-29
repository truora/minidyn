package core

import (
	"bytes"
	"cmp"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/interpreter/language"
	"github.com/truora/minidyn/types"
)

const defaultIndexActivationDelay = 0

// BatchGetKeyLimit is the most keys a BatchGetItem may name, over all its tables.
const BatchGetKeyLimit = 100

// DynamoDB's text for the checks a batch gets before any of its keys or items is looked at.
const (
	msgBatchDuplicateKeys   = "Provided list of item keys contains duplicates"
	msgBatchGetNoRequests   = "BatchGetItem must have some requests set"
	msgBatchGetEmptyKeys    = "The list of keys in RequestItems for BatchGetItem is required: %s has empty list"
	msgBatchWriteNoRequests = "BatchWriteItem cannot have a null or no requests set"
	msgBatchWriteEmptyList  = "The batch write request list for a table cannot be null or empty: %s"
	msgBatchWriteNullValue  = "The supplied Item contains a null AttributeValue"
	msgBatchWriteNullItem   = "Item to put in PutItem cannot be null"

	msgTransactWriteNull    = "Value null at 'transactItems' failed to satisfy constraint: Member must not be null"
	msgTransactWriteEmpty   = "Value [] at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
	msgTransactWriteTooMany = "Member must have length less than or equal to 100"
	msgTransactWriteNoOp    = "Invalid Request: TransactWriteRequest should contain Delete or Put or Update request"
	msgTransactWriteTwoOps  = "TransactItems can only contain one of Check, Put, Update or Delete"

	// DynamoDB Local words an empty TransactGetItems list, and an entry without a Get, as a null
	// one. The over-100 text is TransactWriteItems'.
	msgTransactGetNull = "Value null at 'transactItems' failed to satisfy constraint: Member must not be null"

	msgClientRequestTokenEmpty = "1 validation error detected: Value at 'ClientRequestToken' failed to satisfy constraint: Member must have length greater than or equal to 1" //nolint:gosec // an error text, not a credential
	msgClientRequestToken      = "1 validation error detected: Value at 'ClientRequestToken' failed to satisfy constraint: Member must have length less than or equal to 36"   //nolint:gosec // an error text, not a credential

	// transactWriteItemLimit is the most items a TransactWriteItems or a TransactGetItems may
	// hold.
	transactWriteItemLimit = 100

	// clientRequestTokenLimit is the longest ClientRequestToken of a TransactWriteItems, in
	// UTF-16 code units (Java's String.length, which is what DynamoDB counts).
	clientRequestTokenLimit = 36
)

// QueryInput struct to represent a query input
type QueryInput struct {
	Index                     string
	ExpressionAttributeValues map[string]*types.Item
	Limit                     int64
	ExclusiveStartKey         map[string]*types.Item
	KeyConditionExpression    string
	ConditionExpression       *string
	FilterExpression          string
	ProjectionExpression      string
	// Select is validated against the other fields; the front ends honor COUNT.
	Select string
	// ConsistentRead is the request's flag; a GSI rejects true (see ValidateConsistentRead).
	ConsistentRead   bool
	Aliases          map[string]string
	ScanIndexForward bool
	Scan             bool
	// Segment and TotalSegments select one part of a parallel Scan (see segment.go). They are
	// set together or not at all.
	Segment       *int32
	TotalSegments *int32
	// LimitSet is true when the request sent a Limit. A Limit of 0 is then an error, as DynamoDB
	// rejects it; without it, 0 means no limit. A negative Limit is an error either way.
	LimitSet bool
	// TrackRead makes SearchData report the items it read in SearchResult.ReadItems and
	// FetchedItems, which the engine of internal/frontend bills. A table read keeps the item it already copied
	// and an index read projects one more copy of it, so a request that does not report
	// consumed capacity leaves it off.
	TrackRead bool
	// Legacy is the legacy parameters of the request, which validateSearchRequest rejects (#156).
	Legacy types.LegacyParameters
	// EmptyExpressions holds the key condition, the filter and the projection the request sent as
	// "", which their strings cannot tell from one not sent. Local reads each at its syntax step
	// (#336).
	EmptyExpressions types.ExpressionSet
	// projection is ProjectionExpression, checked and parsed once by SearchData.
	projection *interpreter.CheckedProjection
}

// Table struct to mock a dynamodb table
type Table struct {
	Name          string
	Indexes       map[string]*index
	AttributesDef map[string]string
	// attributeOrder is the order of the attribute definitions of the CreateTable request,
	// which DescribeTable keeps; nil once an index change gives DynamoDB Local a new order.
	attributeOrder []string
	// declaredAttributes are the attribute definitions of the last UpdateTable that changed an
	// index: DynamoDB Local lists them in the description even when no key uses them.
	declaredAttributes map[string]struct{}
	// capacityOnDemandIndex is the first global index of a CreateTable request that has a capacity
	// on an on-demand table, which ValidateCreate rejects once every other check has passed.
	capacityOnDemandIndex string
	SortedKeys            []string
	Data                  map[string]map[string]*types.Item
	KeySchema             keySchema
	BillingMode           *string
	ProvisionedThroughput *types.ProvisionedThroughput
	// deletionProtected makes DeleteTable fail until an UpdateTable clears it.
	deletionProtected bool
	// onDemandThroughput holds the limits of an on-demand table, nil when it has none.
	onDemandThroughput *types.OnDemandThroughput
	// wasPayPerRequest is set once the table has been on demand: DynamoDB keeps reporting a
	// billing mode summary after the table goes back to provisioned.
	wasPayPerRequest     bool
	UseNativeInterpreter bool
	NativeInterpreter    interpreter.Interpreter
	LangInterpreter      *interpreter.Language
	IndexActivationDelay time.Duration
	// undo records the writes of a transaction that is in progress, nil otherwise (see Undo).
	undo *tableUndo
}

// NewTable creates a new Table
func NewTable(name string) *Table {
	return &Table{
		Name:                 name,
		Indexes:              map[string]*index{},
		AttributesDef:        map[string]string{},
		SortedKeys:           []string{},
		Data:                 map[string]map[string]*types.Item{},
		IndexActivationDelay: defaultIndexActivationDelay,
		NativeInterpreter:    interpreter.NewNativeInterpreter(),
		LangInterpreter:      &interpreter.Language{},
	}
}

// IndexKind classifies a secondary index by name: "GSI" for a global secondary index,
// "LSI" for a local one. It returns "" for the primary index or an unknown name. Used to
// place per-index entries when reporting ConsumedCapacity at the INDEXES level.
func (t *Table) IndexKind(name string) string {
	idx, ok := t.Indexes[name]
	if !ok {
		return ""
	}

	if idx.typ == indexTypeLocal {
		return "LSI"
	}

	return "GSI"
}

// globalIndex returns the named global secondary index, if the table has one.
func (t *Table) globalIndex(name string) (*index, bool) {
	idx, ok := t.Indexes[name]
	if !ok || idx.typ != indexTypeGlobal {
		return nil, false
	}

	return idx, true
}

// ValidateSearchIndex rejects the IndexName of a Query or Scan when the table has no such
// index, as DynamoDB does: before anything else of the request is looked at. The primary index
// (an empty name) is always there. SearchData applies it first; the front ends call it ahead
// of their own pre-check of the expression attributes, which DynamoDB runs after it.
func (t *Table) ValidateSearchIndex(name string) error {
	if name == PrimaryIndexName {
		return nil
	}

	if _, ok := t.Indexes[name]; !ok {
		return validationError(msgNoSuchIndex+name, "table", t.Name)
	}

	return nil
}

// IndexWriteDelta is how a write touches one secondary index, used to compute the per-index
// write ConsumedCapacity. Before and After are the item as it sat in the index and as it lands in
// it (honoring the index's ProjectionType); each is nil when the item is not indexed there, which
// is how a sparse index is entered or left. KeyChanged reports that the item stays in the index
// under a different index key, so the old entry is deleted and a new one written.
type IndexWriteDelta struct {
	Name       string
	Kind       string
	Before     map[string]*types.Item
	After      map[string]*types.Item
	KeyChanged bool
}

// sortedIndexNames returns the table's index names in a stable order.
func (t *Table) sortedIndexNames() []string {
	names := make([]string, 0, len(t.Indexes))
	for name := range t.Indexes {
		names = append(names, name)
	}

	slices.Sort(names)

	return names
}

// WriteIndexDeltas returns one IndexWriteDelta per secondary index a write from the item before
// to the item after has to write: an index the item enters, leaves, or stays in with a different
// entry (an index needs a complete index key). Mirroring DynamoDB, which only charges write
// capacity on indexes a write actually changes, an index whose entry comes out the same is
// omitted: the write changed only attributes that are neither index keys nor projected. Either
// item may be nil (a put has no before, a delete no after). Entries are name-sorted for
// deterministic reporting.
func (t *Table) WriteIndexDeltas(before, after map[string]*types.Item) []IndexWriteDelta {
	if (len(before) == 0 && len(after) == 0) || len(t.Indexes) == 0 {
		return nil
	}

	names := t.sortedIndexNames()
	out := make([]IndexWriteDelta, 0, len(names))

	for _, name := range names {
		idx := t.Indexes[name]
		beforeKey := t.indexKeyOf(idx, before)
		afterKey := t.indexKeyOf(idx, after)

		if beforeKey == "" && afterKey == "" {
			continue
		}

		d := IndexWriteDelta{Name: name, Kind: t.IndexKind(name), KeyChanged: beforeKey != "" && afterKey != "" && beforeKey != afterKey}
		if beforeKey != "" {
			d.Before = idx.ProjectItem(before)
		}

		if afterKey != "" {
			d.After = idx.ProjectItem(after)
		}

		// An entry that comes out the same is not written: the item changed only attributes that
		// are neither index keys nor projected into the index.
		if d.Before != nil && d.After != nil && !d.KeyChanged && reflect.DeepEqual(d.Before, d.After) {
			continue
		}

		out = append(out, d)
	}

	return out
}

// indexKeyOf returns the key the item has in the index, or "" when it is not indexed there: it has no
// complete key, or an empty or oversized one.
func (t *Table) indexKeyOf(idx *index, item map[string]*types.Item) string {
	if len(item) == 0 {
		return ""
	}

	// An item the backfill left out of the index for an empty or oversized key is still not in it.
	if idx.keySchema.hasEmptyOrOversizedKey(t.AttributesDef, item) {
		return ""
	}

	key, err := idx.keySchema.GetKey(t.AttributesDef, item)
	if err != nil {
		return ""
	}

	return key
}

// StoredItem returns a copy of the item stored under the primary key of keyOrItem (a key map or
// a whole item), or nil when there is none. It is a copy because an update changes the stored
// item in place; callers use it to measure an item before a write is applied.
func (t *Table) StoredItem(keyOrItem map[string]*types.Item) map[string]*types.Item {
	key, err := t.KeySchema.GetKey(t.AttributesDef, keyOrItem)
	if err != nil {
		return nil
	}

	item, ok := t.Data[key]
	if !ok {
		return nil
	}

	return deepCopyItemMap(item)
}

// ReadItem is the result of reading one key. Stored is the item as stored (nil when there is
// none), not a copy: callers copy what they hand out, and front ends measure it for capacity.
// Projected is the attributes the ProjectionExpression selects, or Stored without one.
type ReadItem struct {
	Stored, Projected map[string]*types.Item
}

// validateReadExpressions is what DynamoDB checks of a read's projection and names once the keys of
// the placeholders are checked (validateExpressionKeys, or checkNameKeys in ReadBatchGet): the
// entries of ExpressionAttributeNames, their 2 MiB, the size of the ProjectionExpression and its
// syntax. It returns the checked projection, which Table.ReadChecked reads with, so the expression
// is parsed once; it is nil when the request sent none. A projection sent as "" (a pointer to "")
// is an error at that step (#336).
func validateReadExpressions(projectionExpr *string, aliases map[string]string) (*CheckedProjection, error) {
	if err := ValidateExpressionNames(aliases); err != nil {
		return nil, err
	}

	if err := validateExpressionAttributesSize(aliases, nil); err != nil {
		return nil, err
	}

	return checkProjection(derefString(projectionExpr), projectionExpr != nil && *projectionExpr == "", aliases)
}

// CheckedProjection is a ProjectionExpression that ValidateReadProjection has parsed and checked.
type CheckedProjection = interpreter.CheckedProjection

// ReadChecked reads the item stored under key with a projection ValidateReadProjection returned,
// for a read whose expressions were checked already. Like GetItem it rejects a bad key.
func (t *Table) ReadChecked(key map[string]*types.Item, checked *CheckedProjection) (ReadItem, error) {
	storageKey, err := t.CheckedKeyOf(key)
	if err != nil {
		return ReadItem{}, err
	}

	return t.readItem(storageKey, checked)
}

// ValidateReadNamesNeedProjection is the check of GetItem and of each table of a BatchGetItem that
// DynamoDB Local runs before it looks the table up: names sent with no projection to use them
// (#243, #446). A GetItem front end calls it ahead of the table lookup; a BatchGetItem front end
// calls ValidateBatchGetNamesNeedProjection, which runs it for each entry. The core needs no
// second call for a GetItem: ValidateReadProjection runs validateExpressionKeys, which holds the
// same check, so core never runs with such a request.
func ValidateReadNamesNeedProjection(projectionExpr *string, aliases map[string]string) error {
	return validateMapsNeedExpression(types.EmptyOf(projectionExpr, types.ProjectionExpr), aliases, nil, derefString(projectionExpr))
}

// GetItem reads the item stored under key. Like DynamoDB's GetItem it rejects a bad
// ProjectionExpression (its syntax, then an undeclared #name) before it looks at the key.
func (t *Table) GetItem(key map[string]*types.Item, projectionExpr *string, aliases map[string]string) (ReadItem, error) {
	checked, err := ValidateReadProjection(projectionExpr, aliases)
	if err != nil {
		return ReadItem{}, err
	}

	return t.ReadChecked(key, checked)
}

// ValidateReadProjection is what DynamoDB checks of the names and the ProjectionExpression of a
// read, in its order (#243): the placeholders of the maps, the projection (validateReadExpressions),
// then the names it does not use. GetItem runs it before the key, a TransactGetItems item before
// its key too; ReadBatchGet runs its parts after the keys of every entry (#446). It returns the checked
// projection, nil when the request sent none.
func ValidateReadProjection(projectionExpr *string, aliases map[string]string) (*CheckedProjection, error) {
	projection := derefString(projectionExpr)

	if err := validateExpressionKeys(types.EmptyOf(projectionExpr, types.ProjectionExpr), aliases, nil, projection); err != nil {
		return nil, err
	}

	return checkReadProjection(projectionExpr, aliases)
}

// checkReadProjection is ValidateReadProjection after the placeholders of the maps: the projection
// and then the names it does not use.
func checkReadProjection(projectionExpr *string, aliases map[string]string) (*CheckedProjection, error) {
	checked, err := validateReadExpressions(projectionExpr, aliases)
	if err != nil {
		return nil, err
	}

	if err := validateUnusedPlaceholders(aliases, nil, []string{derefString(projectionExpr)}, nil); err != nil {
		return nil, err
	}

	return checked, nil
}

// checkedKeysOf validates the keys of one table of a BatchGetItem in order and returns the storage
// key of each.
func (t *Table) checkedKeysOf(keys []map[string]*types.Item) ([]string, error) {
	storageKeys := make([]string, len(keys))

	for i, key := range keys {
		storageKey, err := t.CheckedKeyOf(key)
		if err != nil {
			return nil, err
		}

		storageKeys[i] = storageKey
	}

	return storageKeys, nil
}

// readStorageKeys reads the items under storageKeys with a checked projection, one ReadItem per
// key in order.
func (t *Table) readStorageKeys(storageKeys []string, checked *CheckedProjection) ([]ReadItem, error) {
	items := make([]ReadItem, len(storageKeys))

	for i, storageKey := range storageKeys {
		item, err := t.readItem(storageKey, checked)
		if err != nil {
			return nil, err
		}

		items[i] = item
	}

	return items, nil
}

// BatchGetEntry is one entry of a BatchGetItem for ReadBatchGet: the name of its table, its keys,
// and the ProjectionExpression and ExpressionAttributeNames it sent. ReadBatchGet sets Read, one
// ReadItem per key in order, and keeps what it checks in the entry, so a batch allocates nothing
// but the items. The rest of the exported fields are what a front end's engine reads or sets around
// the read: ReadBatchGet itself does not touch them.
type BatchGetEntry struct {
	Table      string
	Keys       []map[string]*types.Item
	Projection *string
	Names      map[string]string
	Read       []ReadItem

	// AttributesToGet says the entry sent the legacy AttributesToGet, which DynamoDB rejects.
	AttributesToGet bool
	// ConsistentRead is the entry's ConsistentRead, false when it sent none.
	ConsistentRead bool
	// Unprocessed are the indexes, ascending, of the keys that an emulation left out of the answer.
	Unprocessed []int

	table       *Table
	storageKeys []string
}

// ValidateBatchGetNamesNeedProjection is the first thing DynamoDB Local checks of a BatchGetItem,
// ahead of the legacy parameters and of ValidateBatchGetKeys: the names sent with no projection to
// use them, in any entry, in the order of the entries (#446). Only the Projection and Names of the
// entries are read.
func ValidateBatchGetNamesNeedProjection(entries []BatchGetEntry) error {
	for i := range entries {
		if err := ValidateReadNamesNeedProjection(entries[i].Projection, entries[i].Names); err != nil {
			return err
		}
	}

	return nil
}

// ReadBatchGet reads the entries of a BatchGetItem into their Read, and checks them as DynamoDB
// Local does, in two passes over all the entries (#446): first each table, looked up with lookup
// when its entry is reached so that a missing one is reported at its place, and its keys; then,
// entry by entry, the names sent as {}, the keys of the names, the projection and the names it does
// not use. So a missing table or a bad key in any entry is reported ahead of a problem of the
// projection of an earlier one. The checks that come before, the names sent with no projection
// (ValidateBatchGetNamesNeedProjection) and the keys of the request (ValidateBatchGetKeys), are the
// callers' to run first.
func ReadBatchGet(entries []BatchGetEntry, lookup func(name string) (*Table, error)) error {
	for i := range entries {
		entry := &entries[i]

		table, err := lookup(entry.Table)
		if err != nil {
			return err
		}

		keys, err := table.checkedKeysOf(entry.Keys)
		if err != nil {
			return err
		}

		entry.table, entry.storageKeys = table, keys
	}

	for i := range entries {
		entry := &entries[i]

		// The names were checked against the projection by the caller: only the rest is left.
		if err := ValidateEmptyAttributeMaps(EmptyMap(entry.Names), false, entry.Projection != nil); err != nil {
			return err
		}

		if err := checkNameKeys(entry.Names); err != nil {
			return err
		}

		checked, err := checkReadProjection(entry.Projection, entry.Names)
		if err != nil {
			return err
		}

		if entry.Read, err = entry.table.readStorageKeys(entry.storageKeys, checked); err != nil {
			return err
		}
	}

	return nil
}

// batchGetKeyCount is the number of keys a BatchGetItem names, over all its tables.
func batchGetKeyCount(requests map[string][]map[string]*types.Item) int {
	count := 0

	for _, keys := range requests {
		count += len(keys)
	}

	return count
}

// ValidateBatchGetKeys runs the checks DynamoDB makes on a BatchGetItem before it looks at the
// keys' values, the tables or any ProjectionExpression: a request without tables, a table without
// keys, and a key named twice for one table (#246) or more keys than the limit allows. A front end
// calls it after the names sent with no projection (ValidateBatchGetNamesNeedProjection, #446),
// ReturnConsumedCapacity and the emulated failure (D13), as BatchWriteItem does
// ValidateBatchWrite, then ReadBatchGet for the tables. The count stays with the duplicate
// check, not with the shape checks of the front end, because Local reports a duplicate ahead of
// the limit: a batch of 101 keys with a duplicate must say duplicate.
//
// Keys are compared as the request spells them (rawKeyID), so equal numbers written differently,
// like 1 and 1.0, are different keys, and a duplicate is reported even when its key is invalid.
// The exception is a value: Local reads the numbers and the sets of each key before it compares
// the key with the earlier ones, so an invalid number or an empty set is reported ahead of the
// duplicate it makes, ahead of a table that does not exist and ahead of the limit, and after a
// duplicate that comes before it in the request (#294).
// The comparison is on the mapped form of the key, so a key map that maps to nothing, like an
// empty one, equals another one; two such keys are a duplicate. Within a table each key is
// looked up among the keys before it and then counted, so a duplicate is reported ahead of the
// limit, as on Local. DynamoDB Local goes through the tables in the order of the request;
// a Go map carries no order, so minidyn goes by table name (D1 level 3).
func ValidateBatchGetKeys(requests map[string][]map[string]*types.Item) error {
	if len(requests) == 0 {
		return validationError(msgBatchGetNoRequests)
	}

	names := slices.Sorted(maps.Keys(requests))
	count := 0

	for _, name := range names {
		keys := requests[name]
		if len(keys) == 0 {
			return validationError(fmt.Sprintf(msgBatchGetEmptyKeys, name))
		}

		seen := make(map[string]struct{}, len(keys))

		for i, key := range keys {
			id, err := checkBatchGetKey(key, "table", name, "index", strconv.Itoa(i))
			if err != nil {
				return err
			}

			if _, duplicate := seen[id]; duplicate {
				return validationError(msgBatchDuplicateKeys, "table", name, "index", strconv.Itoa(i))
			}

			seen[id] = struct{}{}

			count++
			if count > BatchGetKeyLimit {
				return TooManyItemsError("BatchGetItem", batchGetKeyCount(requests), BatchGetKeyLimit)
			}
		}
	}

	// the names come after every key, as DynamoDB Local reads them, and before any table is looked up
	return validateTableReferences(names)
}

// ValidateBatchGetLists checks the lengths of the lists of a BatchGetItem, by table, as
// ValidateBatchGetKeys does among its checks of the keys: a batch without tables, a table without
// keys and more keys than the limit. They are all that answers ahead of an invalid
// ReturnConsumedCapacity (#463, record R4RequestEnumOrder).
func ValidateBatchGetLists(lengths map[string]int) error {
	if len(lengths) == 0 {
		return validationError(msgBatchGetNoRequests)
	}

	total := 0

	for _, name := range slices.Sorted(maps.Keys(lengths)) {
		if lengths[name] == 0 {
			return validationError(fmt.Sprintf(msgBatchGetEmptyKeys, name))
		}

		total += lengths[name]
	}

	if total > BatchGetKeyLimit {
		return TooManyItemsError("BatchGetItem", total, BatchGetKeyLimit)
	}

	return nil
}

// checkBatchGetKey validates the values of a key of a BatchGetItem (validateKeyValues) and
// returns its rawKeyID, for the duplicate check. Both walk the attribute names in order, sorted
// once.
func checkBatchGetKey(key map[string]*types.Item, detail ...string) (string, error) {
	var buf [4]string

	names := sortedNames(buf[:0], key)

	// A key the fast path accepts passes validateKeyValues (#504).
	if _, ok := itemIsPlainlyValid(key); !ok {
		if err := validateKeyValues(key, names, detail...); err != nil {
			return "", err
		}
	}

	return rawKeyIDOf(key, names), nil
}

// sortedNames appends the attribute names of key to dst, sorted.
func sortedNames(dst []string, key map[string]*types.Item) []string {
	for name := range key {
		dst = append(dst, name)
	}

	slices.Sort(dst)

	return dst
}

// validateKeyValues rejects the first invalid value of a key of a BatchGetItem, by attribute
// name: a number DynamoDB cannot store, with the error a number gets anywhere else
// (ErrInvalidNumber, ErrNumberPrecision, ErrNumberOverflow or ErrNumberUnderflow), or any other
// problem the value walker finds, like an empty set (#294); a null Binary Set member of any
// attribute comes before all of them (#281), and an empty attribute name, top-level or nested,
// before that (#344). A nil value is left to the checks that come after. names are the attribute
// names of key, sorted; detail locates the key in the request.
func validateKeyValues(key map[string]*types.Item, names []string, detail ...string) error {
	// an empty attribute name, at any depth, comes before every other check of the key (#344)
	if err := validateItemNames(key); err != nil {
		return err
	}

	// a null Binary Set member comes first in the whole key, as it does in every other request
	if err := types.ValidateNullBinarySetMembers(key); err != nil {
		return types.NewError("ValidationException", err.Error(), nil)
	}

	for _, name := range names {
		value := key[name]
		if value == nil {
			continue
		}

		err := types.ValidateItemEntry(name, value)
		if err == nil {
			continue
		}

		if value.N != nil {
			if numberErr := types.ValidateNumber(*value.N); numberErr != nil {
				return validationError(types.NumberErrorText(numberErr, *value.N), append(detail, "attribute", name, "number", *value.N)...)
			}
		}

		return types.NewError("ValidationException", err.Error(), nil)
	}

	return nil
}

// readItem reads the item under storageKey and projects it; a nil checked selects everything.
func (t *Table) readItem(storageKey string, checked *interpreter.CheckedProjection) (ReadItem, error) {
	stored := t.Data[storageKey]
	if checked == nil {
		return ReadItem{Stored: stored, Projected: stored}, nil
	}

	projected, err := t.LangInterpreter.ProjectChecked(checked, stored)
	if err != nil {
		return ReadItem{}, types.NewError("ValidationException", err.Error(), nil)
	}

	return ReadItem{Stored: stored, Projected: projected}, nil
}

// checkProjection validates a ProjectionExpression (nil for none) and returns its parse. empty
// says the request sent it as "", which is an error where the request's expressions are read, not
// no projection (#336).
func checkProjection(expr string, empty bool, aliases map[string]string) (*interpreter.CheckedProjection, error) {
	if empty {
		return nil, validationException(interpreter.EmptyExpressionError("ProjectionExpression"))
	}

	if expr == "" {
		return nil, nil
	}

	checked, err := interpreter.CheckProjection(expr, aliases)
	if err != nil {
		return nil, types.NewError("ValidationException", err.Error(), nil)
	}

	return checked, nil
}

// SetAttributeDefinition sets the attribute definitions of a table. It checks all of them first,
// so a malformed entry leaves the table's definitions unchanged. It is a helper for tests and
// direct use of core, and it takes a name that repeats, as DynamoDB Local does in UpdateTable;
// UpdateTable itself reads its definitions with updatedDefinitions.
func (t *Table) SetAttributeDefinition(attrs []*types.AttributeDefinition) error {
	return t.setAttributeDefinitions(attrs, false)
}

// SetCreateAttributeDefinitions sets the attribute definitions of a table in a CreateTable
// request, which rejects a name that repeats. DynamoDB Local reads the entries in order, and each
// one in this order: its name, whether the name came before, then its type.
func (t *Table) SetCreateAttributeDefinitions(attrs []*types.AttributeDefinition) error {
	return t.setAttributeDefinitions(attrs, true)
}

func (t *Table) setAttributeDefinitions(attrs []*types.AttributeDefinition, unique bool) error {
	// a CreateTable request with no definition at all is rejected before any entry is read
	if unique && len(attrs) == 0 {
		return validationError(msgNoAttributeSchema, "table", t.Name)
	}

	if err := t.checkAttributeDefinitions(attrs, unique, nil); err != nil {
		return err
	}

	for _, attr := range attrs {
		t.AttributesDef[*attr.AttributeName] = *attr.AttributeType

		if unique {
			t.attributeOrder = append(t.attributeOrder, *attr.AttributeName)
		}
	}

	return nil
}

// checkAttributeDefinitions reads the entries in order, and each one in this order: its name,
// whether the name came before (when unique), its type. A CreateTable (unique) also checks in the
// entry that its type is a scalar one, B, N or S. An UpdateTable does after all the entries, and
// after it checked that no type is another one than the type known has for the attribute (#239).
func (t *Table) checkAttributeDefinitions(attrs []*types.AttributeDefinition, unique bool, known map[string]string) error {
	var seen map[string]struct{}
	if unique {
		seen = make(map[string]struct{}, len(attrs))
	}

	for _, attr := range attrs {
		if attr == nil || attr.AttributeName == nil {
			return validationError(msgNoKeyAttribute, "table", t.Name)
		}

		if n := len(*attr.AttributeName); n == 0 || n > keyNameLimit {
			return validationError(msgKeyAttributeNameSize, "table", t.Name)
		}

		if unique {
			if _, ok := seen[*attr.AttributeName]; ok {
				return validationError(msgDuplicateAttribute, "attribute", *attr.AttributeName, "table", t.Name)
			}

			seen[*attr.AttributeName] = struct{}{}
		}

		if types.StringValue(attr.AttributeType) == "" {
			return validationError(msgNoAttributeType, "attribute", *attr.AttributeName, "table", t.Name)
		}

		if err := t.checkEntryType(attr, unique); err != nil {
			return err
		}
	}

	if unique {
		return nil
	}

	return t.checkUpdatedTypes(attrs, known)
}

// checkEntryType is the check of the type of a definition that a CreateTable makes in the entry.
func (t *Table) checkEntryType(attr *types.AttributeDefinition, unique bool) error {
	if !unique {
		return nil
	}

	return t.checkAttributeType(attr)
}

// checkUpdatedTypes is what an UpdateTable checks of the types, after reading every entry: that
// none is another one than the type known has for the attribute, then that all are scalar ones.
func (t *Table) checkUpdatedTypes(attrs []*types.AttributeDefinition, known map[string]string) error {
	for _, attr := range attrs {
		if current, ok := known[*attr.AttributeName]; ok && current != *attr.AttributeType {
			return validationError(msgTypeRedefined, "attribute", *attr.AttributeName, "table", t.Name)
		}
	}

	for _, attr := range attrs {
		if err := t.checkAttributeType(attr); err != nil {
			return err
		}
	}

	return nil
}

// checkAttributeType rejects a definition whose type is not B, N or S: any attribute that is
// defined is a scalar one, whether a key uses it or not.
func (t *Table) checkAttributeType(attr *types.AttributeDefinition) error {
	if !isValidKeyAttributeType(*attr.AttributeType) {
		return validationError(msgAttributeTypeEnum, "attribute", *attr.AttributeName, "table", t.Name)
	}

	return nil
}

// validationError builds a ValidationException from DynamoDB's text and, optionally, minidyn-only
// detail as alternating keys and values (see types.WithDetail).
func validationError(message string, detail ...string) types.Error {
	return types.NewError("ValidationException", types.WithDetail(message, detail...), nil)
}

// Messages of errors the front ends raise from core, so both say the same (D2).
const (
	msgTableNotFound         = "Cannot do operations on a non-existent table"
	msgTableInUse            = "Cannot create preexisting table"
	msgTransactDuplicateItem = "Transaction request cannot include multiple operations on one item"
	msgBatchWriteShape       = "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes"
)

// TableNotFoundError is DynamoDB's error for an operation on a table that does not exist.
func TableNotFoundError(table string) types.Error {
	return types.NewError("ResourceNotFoundException", types.WithDetail(msgTableNotFound, "table", table), nil)
}

// TableInUseMessage is the message of the ResourceInUseException of a CreateTable of a table that
// already exists.
func TableInUseMessage(table string) string {
	return types.WithDetail(msgTableInUse, "table", table)
}

// DuplicateTransactItemError is the error of a transaction with two operations on the item of the
// table with the given primary key.
func (t *Table) DuplicateTransactItemError(key map[string]*types.Item) types.Error {
	return validationError(msgTransactDuplicateItem, "table", t.Name, "key", t.keyText(key))
}

// keyText renders the primary key of the item as "name=value" pairs, in schema order (hash key
// first).
func (t *Table) keyText(item map[string]*types.Item) string {
	parts := make([]string, 0, len(t.KeySchema.Hash)+len(t.KeySchema.Range))

	for name := range t.KeySchema.attrs() {
		var value string

		switch v := item[name]; {
		case v == nil:
		case v.S != nil:
			value = *v.S
		case v.N != nil:
			value = *v.N
		case v.B != nil:
			value = base64.StdEncoding.EncodeToString(v.B)
		}

		parts = append(parts, name+"="+value)
	}

	return strings.Join(parts, ", ")
}

// BatchWriteShapeError is the error of the i-th (0-based) write request of a table that sets both
// a put and a delete, or neither.
func BatchWriteShapeError(table string, i int) types.Error {
	return validationError(msgBatchWriteShape, "table", table, "request", strconv.Itoa(i))
}

// TooManyItemsError is the error of a batch of count items for a call that takes at most limit.
// call is the name of the operation.
func TooManyItemsError(call string, count, limit int) types.Error {
	return validationError("Too many items requested for the "+call+" call",
		"count", strconv.Itoa(count), "limit", strconv.Itoa(limit))
}

// conditionalCheckFailed is ConditionalCheckFailed with the table and the condition that failed as
// detail. A transaction reports its own per-item message, so the detail never reaches its reasons.
func (t *Table) conditionalCheckFailed(condition *string, mode *string, item map[string]*types.Item) *types.ConditionalCheckFailedException {
	checkErr := ConditionalCheckFailed(mode, item)
	checkErr.MessageText = types.WithDetail(checkErr.MessageText, "table", t.Name, "condition", types.StringValue(condition))

	return checkErr
}

func validBillingMode(mode string) bool {
	return mode == billingPayPerRequest || mode == billingProvisioned
}

// noLimit is the on-demand limit that means "none".
const noLimit int64 = -1

// UpdateTable applies the changes of an UpdateTable request. DynamoDB Local reads it in this order:
// the entries of the index changes, then, when an index changes, the attribute definitions of the
// request, then, when the table goes back to provisioned and the request changes indexes, the
// indexes it keeps without capacity (#434), then each index to create (its capacity, name,
// projection, key schema and key attributes), and last the settings of the table. Nothing changes
// when a check fails.
func (t *Table) UpdateTable(name string, in *types.UpdateTableInput) (*types.TableDescription, error) {
	return t.updateTable(name, in, true)
}

// updateTable is UpdateTable. Without needDefinitions, an index to create does not need attribute
// definitions in the request: the ones the table has are enough.
func (t *Table) updateTable(name string, in *types.UpdateTableInput, needDefinitions bool) (*types.TableDescription, error) {
	onDemand, err := t.validateTableUpdate(in)
	if err != nil {
		return t.Description(name), err
	}

	definitions, err := t.updatedDefinitions(in, needDefinitions)
	if err != nil {
		return t.Description(name), err
	}

	err = t.validateIndexSet(in, onDemand)
	if err != nil {
		return t.Description(name), err
	}

	created, err := t.buildCreatedIndexes(in.GlobalSecondaryIndexUpdates, definitions, onDemand)
	if err != nil {
		return t.Description(name), err
	}

	if err := t.validateTableSettings(in, onDemand); err != nil {
		return t.Description(name), err
	}

	if err := t.validateCreatedCapacity(in.GlobalSecondaryIndexUpdates, onDemand); err != nil {
		return t.Description(name), err
	}

	previous, previousOrder, previousDeclared := t.AttributesDef, t.attributeOrder, t.declaredAttributes
	if definitions != nil {
		t.AttributesDef, t.attributeOrder, t.declaredAttributes = definitions, nil, declaredNames(in.AttributeDefinitions)
	}

	settings := t.settings()
	t.applySettings(in)

	if err := t.backfillCreatedIndexes(created); err != nil {
		t.AttributesDef, t.attributeOrder, t.declaredAttributes = previous, previousOrder, previousDeclared
		t.restoreSettings(settings)

		return t.Description(name), err
	}

	desc := t.applyIndexChanges(name, in.GlobalSecondaryIndexUpdates, created)

	if definitions != nil && needDefinitions {
		t.forgetUnlistedAttributes()
		desc.AttributeDefinitions = t.attributeDefinitionsDescription()
	}

	return desc, nil
}

// validateCreatedCapacity rejects the first index to create that has a capacity on an on-demand
// table, after every other check of the request.
func (t *Table) validateCreatedCapacity(changes []*types.GlobalSecondaryIndexUpdate, onDemand bool) error {
	if !onDemand {
		return nil
	}

	for _, change := range changes {
		if change.Create != nil && change.Create.ProvisionedThroughput != nil {
			return validationError(fmt.Sprintf(msgUpdateIndexOnDemand, *change.Create.IndexName), "index", *change.Create.IndexName, "table", t.Name)
		}
	}

	return nil
}

// forgetUnlistedAttributes drops the definitions DescribeTable no longer lists, as DynamoDB Local
// does once an UpdateTable has changed an index: a later request can't rely on them, and can
// define them again with another type.
func (t *Table) forgetUnlistedAttributes() {
	listed := t.listedAttributes()

	for attrName := range t.AttributesDef {
		if _, ok := listed[attrName]; !ok {
			delete(t.AttributesDef, attrName)
		}
	}
}

// listedAttributes are the attributes DescribeTable lists: the ones the key schemas of the table
// and its indexes use, and the ones the last index change declared, when they have a definition.
func (t *Table) listedAttributes() map[string]struct{} {
	listed := t.usedAttributes()

	for attrName := range t.declaredAttributes {
		listed[attrName] = struct{}{}
	}

	for attrName := range listed {
		if _, ok := t.AttributesDef[attrName]; !ok {
			delete(listed, attrName)
		}
	}

	return listed
}

func declaredNames(attrs []*types.AttributeDefinition) map[string]struct{} {
	names := make(map[string]struct{}, len(attrs))

	for _, attr := range attrs {
		names[*attr.AttributeName] = struct{}{}
	}

	return names
}

// updatedDefinitions reads the attribute definitions of an UpdateTable request and returns the
// ones the table has afterwards: those DescribeTable lists and the ones of the request. DynamoDB
// Local reads them only when the request changes an index: otherwise it ignores them, with no
// check at all, and keeps none. It forgets the ones no key uses and the request did not declare,
// so they need a definition again, which may give another type. A name the request repeats is accepted (the last entry wins), but the type of an
// attribute the table has can't change, and an index to create needs definitions in its own
// request. The result is nil when the request has none to read.
func (t *Table) updatedDefinitions(in *types.UpdateTableInput, needDefinitions bool) (map[string]string, error) {
	if len(in.GlobalSecondaryIndexUpdates) == 0 {
		return nil, nil
	}

	// ApplyIndexChanges has no request to declare anything: it keeps the definitions of the table
	definitions := maps.Clone(t.AttributesDef)

	if needDefinitions {
		listed := t.listedAttributes()
		definitions = make(map[string]string, len(listed)+len(in.AttributeDefinitions))

		for attrName := range listed {
			definitions[attrName] = t.AttributesDef[attrName]
		}
	}

	// DynamoDB Local reads the name and type of every entry, then the types against the table's,
	// then that every type is B, N or S
	if err := t.checkAttributeDefinitions(in.AttributeDefinitions, false, definitions); err != nil {
		return nil, err
	}

	for _, attr := range in.AttributeDefinitions {
		definitions[*attr.AttributeName] = *attr.AttributeType
	}

	if needDefinitions && len(in.AttributeDefinitions) == 0 && slices.ContainsFunc(in.GlobalSecondaryIndexUpdates, func(c *types.GlobalSecondaryIndexUpdate) bool {
		return c.Create != nil
	}) {
		return nil, validationError(msgNoAttributeSchema, "table", t.Name)
	}

	return definitions, nil
}

// validateTableUpdate checks the first things DynamoDB reads of an UpdateTable request: that it
// changes something, the billing mode, and the entries of the index changes. It returns whether
// the table is on demand once the request applies.
func (t *Table) validateTableUpdate(in *types.UpdateTableInput) (bool, error) {
	if len(in.GlobalSecondaryIndexUpdates) == 0 && in.BillingMode == nil && in.ProvisionedThroughput == nil &&
		in.OnDemandThroughput == nil && in.DeletionProtectionEnabled == nil && !in.UnsupportedChanges {
		return false, validationError(msgNothingToUpdate)
	}

	onDemand := t.isOnDemand()

	if in.BillingMode != nil {
		if !validBillingMode(*in.BillingMode) {
			return false, validationError(fmt.Sprintf(msgBadBillingMode, *in.BillingMode))
		}

		onDemand = *in.BillingMode == billingPayPerRequest
	}

	return onDemand, t.validateIndexChanges(in.GlobalSecondaryIndexUpdates, onDemand)
}

// validateTableSettings checks the capacity and the limits of an UpdateTable request, which
// DynamoDB reads after the indexes to create. When the request changes indexes, the indexes the
// table keeps without capacity were read before (see validateKeptIndexes); without index changes
// they come last, as minidyn's own check.
func (t *Table) validateTableSettings(in *types.UpdateTableInput, onDemand bool) error {
	if err := t.validateTableThroughput(in, onDemand); err != nil {
		return err
	}

	if in.OnDemandThroughput != nil && onDemand {
		return validateLimits(in.OnDemandThroughput)
	}

	return nil
}

// validateTableThroughput checks the capacity of an UpdateTable request. The capacity is checked
// whatever the billing mode, and it must differ from the one the table has.
func (t *Table) validateTableThroughput(in *types.UpdateTableInput, onDemand bool) error {
	if pt := in.ProvisionedThroughput; pt != nil {
		if pt.ReadCapacityUnits < 1 || pt.WriteCapacityUnits < 1 {
			return validationError(msgTableThroughput)
		}

		if sameThroughput(pt, t.ProvisionedThroughput) {
			return validationError(msgSameThroughput)
		}
	} else if !onDemand && t.isOnDemand() {
		return validationError(msgNoTableThroughput)
	}

	// with index changes the kept indexes were read before the table's capacity (see
	// validateKeptIndexes)
	if len(in.GlobalSecondaryIndexUpdates) > 0 {
		return nil
	}

	return t.validateKeptIndexes(in, onDemand)
}

// validateKeptIndexes checks, when the table goes back to provisioned, that every global index
// that stays has capacity. DynamoDB Local reads it when the request changes indexes, after the
// capacity the index updates give, the attribute definitions and the limit of global indexes,
// and before the one of an index to create and the one of the table: it answers with the
// missing-capacity text of CreateTable. Without index changes Local goes straight to the table
// (and answers a 500 when that is fine), so minidyn's check, with the same text and a reason,
// comes last. The index named is the smallest name, so it does not vary.
func (t *Table) validateKeptIndexes(in *types.UpdateTableInput, onDemand bool) error {
	if onDemand || !t.isOnDemand() {
		return nil
	}

	// only the smallest offending name is kept, so a valid switch allocates nothing
	offending := ""

	for indexName, idx := range t.Indexes {
		if idx.typ != indexTypeGlobal || idx.provisionedThroughput != nil {
			continue
		}

		if (offending == "" || indexName < offending) && !gainsThroughput(indexName, in.GlobalSecondaryIndexUpdates) {
			offending = indexName
		}
	}

	if offending == "" {
		return nil
	}

	return validationError(fmt.Sprintf(msgKeptIndexNoCapacity, offending), "reason", "the table goes back to provisioned and the index has no capacity",
		"index", offending, "table", t.Name)
}

// gainsThroughput reports whether the changes give the index capacity, or drop it.
func gainsThroughput(indexName string, changes []*types.GlobalSecondaryIndexUpdate) bool {
	for _, change := range changes {
		switch {
		case change.Update != nil && types.StringValue(change.Update.IndexName) == indexName:
			return change.Update.ProvisionedThroughput != nil
		case change.Delete != nil && types.StringValue(change.Delete.IndexName) == indexName:
			return true
		}
	}

	return false
}

func sameThroughput(a, b *types.ProvisionedThroughput) bool {
	return a != nil && b != nil && a.ReadCapacityUnits == b.ReadCapacityUnits && a.WriteCapacityUnits == b.WriteCapacityUnits
}

// validateLimits checks the on-demand limits of a request that carries them for an on-demand
// table. The API reference says "you must specify MaxReadRequestUnits, MaxWriteRequestUnits, or
// both", and that a limit is at least 1, or -1 to remove it. DynamoDB Local differs: it rejects
// one side on CreateTable, answers a 500 on UpdateTable, and takes 0 and lower values as "no
// limit" on UpdateTable (see e2e/README.md).
func validateLimits(odt *types.OnDemandThroughput) error {
	if odt.MaxReadRequestUnits == nil && odt.MaxWriteRequestUnits == nil {
		return validationError(msgTableThroughput, "reason", "OnDemandThroughput has neither MaxReadRequestUnits nor MaxWriteRequestUnits")
	}

	for _, limit := range []struct {
		name  string
		value *int64
	}{{"MaxReadRequestUnits", odt.MaxReadRequestUnits}, {"MaxWriteRequestUnits", odt.MaxWriteRequestUnits}} {
		if limit.value != nil && (*limit.value == 0 || *limit.value < -1) {
			return validationError(fmt.Sprintf(msgLimitOutsideRange, limit.name))
		}
	}

	return nil
}

// mergeLimits applies the limits of a request to the ones a table has: a side the request gives
// replaces the current one, and -1 removes it; a side it does not give stays. A nil result means
// no limit at all.
func mergeLimits(current, given *types.OnDemandThroughput) *types.OnDemandThroughput {
	merged := &types.OnDemandThroughput{}

	if current != nil {
		merged.MaxReadRequestUnits, merged.MaxWriteRequestUnits = current.MaxReadRequestUnits, current.MaxWriteRequestUnits
	}

	if given != nil {
		if given.MaxReadRequestUnits != nil {
			merged.MaxReadRequestUnits = limitOrNil(given.MaxReadRequestUnits)
		}

		if given.MaxWriteRequestUnits != nil {
			merged.MaxWriteRequestUnits = limitOrNil(given.MaxWriteRequestUnits)
		}
	}

	if merged.MaxReadRequestUnits == nil && merged.MaxWriteRequestUnits == nil {
		return nil
	}

	return merged
}

// limitOrNil copies a limit, or gives nil for -1 (no limit).
func limitOrNil(v *int64) *int64 {
	if *v == noLimit {
		return nil
	}

	return new(*v)
}

// tableSettings is what UpdateTable changes on the table itself, to put it back when the request
// fails after the settings applied.
type tableSettings struct {
	billingMode        *string
	throughput         *types.ProvisionedThroughput
	onDemandThroughput *types.OnDemandThroughput
	deletionProtected  bool
	wasPayPerRequest   bool
}

func (t *Table) settings() tableSettings {
	return tableSettings{t.BillingMode, t.ProvisionedThroughput, t.onDemandThroughput, t.deletionProtected, t.wasPayPerRequest}
}

func (t *Table) restoreSettings(s tableSettings) {
	t.BillingMode, t.ProvisionedThroughput, t.onDemandThroughput = s.billingMode, s.throughput, s.onDemandThroughput
	t.deletionProtected, t.wasPayPerRequest = s.deletionProtected, s.wasPayPerRequest
}

// applySettings applies the settings of a request that validateTableSettings accepted. What a
// request does not mention stays as it is. The capacity belongs to a provisioned table and the
// on-demand limits to an on-demand one, so each goes when the mode changes away from it.
func (t *Table) applySettings(in *types.UpdateTableInput) {
	if in.BillingMode != nil {
		t.BillingMode = new(*in.BillingMode)
	}

	if t.isOnDemand() {
		t.wasPayPerRequest = true
		t.ProvisionedThroughput = nil

		if in.OnDemandThroughput != nil {
			t.onDemandThroughput = mergeLimits(t.onDemandThroughput, in.OnDemandThroughput)
		}
	} else {
		t.onDemandThroughput = nil

		if in.ProvisionedThroughput != nil {
			t.ProvisionedThroughput = new(*in.ProvisionedThroughput)
		}
	}

	if in.DeletionProtectionEnabled != nil {
		t.deletionProtected = *in.DeletionProtectionEnabled
	}
}

// describeLimits reports the limits a table keeps as DynamoDB does: a side without a limit is -1,
// and a table without any has none.
func describeLimits(odt *types.OnDemandThroughput) *types.OnDemandThroughput {
	if odt == nil {
		return nil
	}

	described := &types.OnDemandThroughput{MaxReadRequestUnits: new(noLimit), MaxWriteRequestUnits: new(noLimit)}
	if odt.MaxReadRequestUnits != nil {
		described.MaxReadRequestUnits = new(*odt.MaxReadRequestUnits)
	}

	if odt.MaxWriteRequestUnits != nil {
		described.MaxWriteRequestUnits = new(*odt.MaxWriteRequestUnits)
	}

	return described
}

// CheckDeletable rejects the deletion of a table that has deletion protection. The front ends call
// it before they drop the table.
func (t *Table) CheckDeletable() error {
	if t.deletionProtected {
		return validationError(msgDeletionProtected)
	}

	return nil
}

// validateIndexChanges checks the structure of every entry of an UpdateTable request before any
// of them is applied, as DynamoDB does: a request with one bad entry changes nothing.
//
// DynamoDB allows one index to be created or deleted per request and counts that first, so the
// limit is reported ahead of any problem with an entry. The entries are then checked in order.
func (t *Table) validateIndexChanges(changes []*types.GlobalSecondaryIndexUpdate, onDemand bool) error {
	onlineChanges := 0

	for _, change := range changes {
		if change == nil {
			continue
		}

		if change.Create != nil {
			onlineChanges++
		}

		if change.Delete != nil {
			onlineChanges++
		}
	}

	if onlineChanges > 1 {
		return types.NewError("LimitExceededException", types.WithDetail(msgIndexLimit, "table", t.Name, "changes", strconv.Itoa(onlineChanges)), nil)
	}

	touched := map[string]struct{}{}

	for _, change := range changes {
		if err := t.validateIndexChange(change, touched, onDemand); err != nil {
			return err
		}
	}

	return nil
}

// changedIndexName is the name of the index a change that has an action refers to.
func changedIndexName(change *types.GlobalSecondaryIndexUpdate) string {
	switch {
	case change.Create != nil:
		return types.StringValue(change.Create.IndexName)
	case change.Delete != nil:
		return types.StringValue(change.Delete.IndexName)
	default:
		return types.StringValue(change.Update.IndexName)
	}
}

func (t *Table) validateIndexChange(change *types.GlobalSecondaryIndexUpdate, touched map[string]struct{}, onDemand bool) error {
	if change == nil || (change.Create == nil && change.Delete == nil && change.Update == nil) {
		return validationError(msgNullGSIAction)
	}

	indexName := changedIndexName(change)

	// Local accepts or fails with a 500 on these combinations, the message is minidyn's pick
	if (change.Create != nil && change.Update != nil) || (change.Delete != nil && change.Update != nil) {
		return validationError(msgOneUpdatePerName,
			"reason", "create or delete combined with update in one entry", "index", indexName)
	}

	if indexName == "" {
		return validationError(msgInvalidGSIName)
	}

	if _, ok := touched[indexName]; ok {
		return validationError(msgOneUpdatePerName, "index", indexName)
	}

	touched[indexName] = struct{}{}

	return t.validateIndexAction(change, indexName, onDemand)
}

// validateIndexAction checks the one action of an index change against the indexes of the table.
func (t *Table) validateIndexAction(change *types.GlobalSecondaryIndexUpdate, indexName string, onDemand bool) error {
	_, exists := t.Indexes[indexName]

	switch {
	case change.Create != nil && exists:
		// the rest of the index is read once the attribute definitions have been
		return validationError(msgIndexExists, "index", indexName, "table", t.Name)
	case change.Delete != nil && !exists:
		return types.NewError("ResourceNotFoundException", types.WithDetail("Requested resource not found", "index", indexName, "table", t.Name), nil)
	case change.Delete != nil && !t.isGlobalIndex(indexName):
		// t.Indexes holds the local secondary indexes too, and only a global one can be deleted
		return validationError(msgNotAGlobalIndex, "index", indexName, "table", t.Name)
	case change.Update != nil && !t.isGlobalIndex(indexName):
		// only a global secondary index has a capacity to change: a local one is as unknown as no index
		return validationError(msgInvalidGSIName, "index", indexName, "table", t.Name)
	case change.Update != nil:
		return t.validateIndexThroughput(indexName, change.Update.ProvisionedThroughput, onDemand)
	}

	return nil
}

// isGlobalIndex reports whether the table has a global secondary index with the name.
func (t *Table) isGlobalIndex(name string) bool {
	idx, ok := t.Indexes[name]

	return ok && idx.typ == indexTypeGlobal
}

// invalidIndexCapacity reports whether the capacity of an index has a side below one.
func invalidIndexCapacity(pt *types.ProvisionedThroughput) bool {
	return pt.ReadCapacityUnits < 1 || pt.WriteCapacityUnits < 1
}

// validateIndexThroughput checks the capacity an UpdateTable request gives an index, for the
// billing mode the table has once the request applies. An on-demand table has no capacity to
// change: DynamoDB Local fails with a 500 when it is given one, so the error is minidyn's.
func (t *Table) validateIndexThroughput(indexName string, pt *types.ProvisionedThroughput, onDemand bool) error {
	switch {
	case pt == nil && onDemand:
		return nil
	case pt == nil:
		return validationError(msgNoGSIThroughput, "reason", "the table is provisioned and the index update has no capacity", "index", indexName, "table", t.Name)
	case onDemand:
		return validationError(fmt.Sprintf(msgIndexOnDemand, indexName), "reason", "the table is on demand after this request, so an index has no capacity to change", "index", indexName, "table", t.Name)
	case invalidIndexCapacity(pt):
		return validationError(msgGSIThroughput, "index", indexName, "table", t.Name)
	case sameThroughput(pt, t.Indexes[indexName].provisionedThroughput):
		return validationError(msgSameThroughput, "index", indexName, "table", t.Name)
	}

	return nil
}

// validateGlobalIndexCount rejects the creation of an index on a table that already has the most
// global indexes it can: DynamoDB Local reads it before the capacity, name and key schema of the
// index to create, as a LimitExceededException (CreateTable's ValidationException has another
// text).
func (t *Table) validateGlobalIndexCount(changes []*types.GlobalSecondaryIndexUpdate) error {
	creates := 0

	for _, change := range changes {
		if change.Create != nil {
			creates++
		}
	}

	if creates == 0 {
		return nil
	}

	existing := 0

	for _, idx := range t.Indexes {
		if idx.typ == indexTypeGlobal {
			existing++
		}
	}

	if existing+creates > maxGlobalIndexes {
		return types.NewError("LimitExceededException", types.WithDetail(msgGSILimit, "table", t.Name, "limit", strconv.Itoa(maxGlobalIndexes)), nil)
	}

	return nil
}

// validateIndexSet checks the indexes of the table as the request leaves them, once the attribute
// definitions are read and before any index to create: the number of global indexes, then, when
// the table goes back to provisioned and the request changes indexes, the ones it keeps without
// capacity (#434).
func (t *Table) validateIndexSet(in *types.UpdateTableInput, onDemand bool) error {
	if err := t.validateGlobalIndexCount(in.GlobalSecondaryIndexUpdates); err != nil {
		return err
	}

	if len(in.GlobalSecondaryIndexUpdates) == 0 {
		return nil
	}

	return t.validateKeptIndexes(in, onDemand)
}

// buildCreatedIndexes builds, without registering them, the indexes the changes create, checking
// each one against the attribute definitions the table has once the request applies.
func (t *Table) buildCreatedIndexes(changes []*types.GlobalSecondaryIndexUpdate, definitions map[string]string, onDemand bool) (map[string]*index, error) {
	created := map[string]*index{}

	for _, change := range changes {
		if change.Create == nil {
			continue
		}

		i, err := t.buildGSI(definitions, &types.GlobalSecondaryIndex{
			IndexName:             change.Create.IndexName,
			KeySchema:             change.Create.KeySchema,
			Projection:            change.Create.Projection,
			ProvisionedThroughput: change.Create.ProvisionedThroughput,
		}, nil, onDemand)
		if err != nil {
			return nil, err
		}

		created[*change.Create.IndexName] = i
	}

	return created, nil
}

// backfillCreatedIndexes fills the indexes with the items the table holds, so every error
// applying them could give surfaces before the table is touched.
func (t *Table) backfillCreatedIndexes(created map[string]*index) error {
	for _, i := range created {
		if err := i.backfill(); err != nil {
			return err
		}
	}

	return nil
}

// parseKeySchema reads the hash and range attributes of a key schema that has the shape
// validateKeySchemaShape accepts, each part in the order of the request.
func parseKeySchema(schema []*types.KeySchemaElement) keySchema {
	var ks keySchema

	for _, element := range schema {
		if element.KeyType == keyTypeHash {
			ks.Hash = append(ks.Hash, element.AttributeName)
			continue
		}

		ks.Range = append(ks.Range, element.AttributeName)
	}

	return ks
}

// ValidateCreateKeySchema checks the shape of the key schema of a CreateTable request. DynamoDB
// Local reads it before the attribute definitions, so call it before SetCreateAttributeDefinitions;
// CreatePrimaryIndex checks it again.
func (t *Table) ValidateCreateKeySchema(schema []*types.KeySchemaElement) error {
	return validateKeySchemaShape(schema, false, "table", t.Name)
}

// CreatePrimaryIndex creates the primary index of a table: the billing mode and the key schema
// are checked here, the capacity of the table is stored and checked by ValidateCreate, once the
// indexes are known. The table is only valid once ValidateCreate succeeds: it stores the key
// schema and settings before the capacity is checked, so the caller must discard it on failure.
func (t *Table) CreatePrimaryIndex(input *types.CreateTableInput) error {
	// DynamoDB Local answers a BillingMode outside the enum with a 500; the check is the one of
	// UpdateTable
	if t.BillingMode != nil && !validBillingMode(*t.BillingMode) {
		return validationError(fmt.Sprintf(msgBadBillingMode, *t.BillingMode))
	}

	if err := t.ValidateCreateKeySchema(input.KeySchema); err != nil {
		return err
	}

	ks := parseKeySchema(input.KeySchema)

	if err := t.validateAttributeDefinition(t.AttributesDef, ks, ownerTable); err != nil {
		return err
	}

	t.KeySchema = ks
	t.deletionProtected = input.DeletionProtectionEnabled != nil && *input.DeletionProtectionEnabled
	t.applyCreateSettings(input)

	return nil
}

// ValidateCreate finishes the checks of a CreateTable request that need the indexes: that every
// attribute definition is a key of the table or of an index, then the capacity of the table and
// its on-demand limits. DynamoDB Local reports them in this order, after every problem with
// the key schema and the indexes. Call it after CreatePrimaryIndex and AddIndexes.
func (t *Table) ValidateCreate(input *types.CreateTableInput) error {
	if err := t.validateAttributeDefinitionsUsed(); err != nil {
		return err
	}

	return t.validateCreateCapacity(input)
}

// validateCreateCapacity checks the capacity of the table and its on-demand limits.
func (t *Table) validateCreateCapacity(input *types.CreateTableInput) error {
	if t.isOnDemand() {
		if input.OnDemandThroughput != nil {
			if err := validateLimits(input.OnDemandThroughput); err != nil {
				return err
			}
		}

		if t.capacityOnDemandIndex != "" {
			return t.onDemandCapacityError(t.capacityOnDemandIndex)
		}

		return nil
	}

	if input.ProvisionedThroughput == nil {
		// https://github.com/aws/aws-sdk-go/issues/3140
		return validationError(msgNoTableThroughput)
	}

	if input.ProvisionedThroughput.ReadCapacityUnits < 1 || input.ProvisionedThroughput.WriteCapacityUnits < 1 {
		return validationError(msgTableThroughput)
	}

	return nil
}

// validateAttributeDefinitionsUsed rejects a definition that no key schema of the table or of an
// index uses. DynamoDB Local words it as a mismatch of counts and names nothing: the detail names
// the attributes, sorted by name.
func (t *Table) validateAttributeDefinitionsUsed() error {
	used := t.usedAttributes()
	unused := []string{}

	for name := range t.AttributesDef {
		if _, ok := used[name]; !ok {
			unused = append(unused, name)
		}
	}

	if len(unused) == 0 {
		return nil
	}

	sort.Strings(unused)

	return validationError(msgUnusedAttributes, "table", t.Name, "unused", strings.Join(unused, ", "))
}

// usedAttributes lists the attributes the key schemas of the table and its indexes name.
func (t *Table) usedAttributes() map[string]struct{} {
	used := map[string]struct{}{}

	schemas := []keySchema{t.KeySchema}
	for _, idx := range t.Indexes {
		schemas = append(schemas, idx.keySchema)
	}

	for _, ks := range schemas {
		for attr := range ks.attrs() {
			used[attr] = struct{}{}
		}
	}

	return used
}

// applyCreateSettings stores the capacity of a CreateTable request, or the limits when the table
// is on demand: the request may carry either, and the table keeps the ones of its billing mode.
func (t *Table) applyCreateSettings(input *types.CreateTableInput) {
	if t.isOnDemand() {
		t.wasPayPerRequest = true
		t.onDemandThroughput = mergeLimits(nil, input.OnDemandThroughput)

		return
	}

	t.ProvisionedThroughput = input.ProvisionedThroughput
}

func isValidKeyAttributeType(typ string) bool {
	switch typ {
	case "S", "N", "B":
		return true
	default:
		return false
	}
}

// keyOwner is what a key schema belongs to, which words the error for an attribute it names and
// no definition has.
type keyOwner int

const (
	ownerTable keyOwner = iota
	ownerGlobalIndex
	ownerLocalIndex
)

// validateAttributeDefinition checks that the attributes of a key schema have a definition, and
// reports the first one that has none in schema order, the hash attributes first. The types of the
// definitions were checked when they were read (checkAttributeDefinitions).
func (t *Table) validateAttributeDefinition(definitions map[string]string, ks keySchema, owner keyOwner) error {
	for _, attr := range ks.Hash {
		if _, ok := definitions[attr]; !ok {
			return undefinedKeyError(attr, owner, "Hash")
		}
	}

	for _, attr := range ks.Range {
		if _, ok := definitions[attr]; !ok {
			return undefinedKeyError(attr, owner, "Range")
		}
	}

	return nil
}

// undefinedKeyError is the error for a key attribute with no definition: part is "Hash" or "Range".
// DynamoDB Local words it for the key of the table, of a global index and of a local one.
func undefinedKeyError(name string, owner keyOwner, part string) error {
	switch {
	case owner == ownerGlobalIndex:
		return validationError(fmt.Sprintf(msgUndefinedAttribute, name))
	case owner == ownerLocalIndex && part == "Range":
		return validationError(msgLSIRangeUndefined)
	case owner == ownerLocalIndex:
		return validationError(fmt.Sprintf(msgUndefinedAttribute, name))
	}

	return validationError(part + " Key not specified in Attribute Definitions.  Type unknown.")
}

// onDemandCapacityError is minidyn's rejection of a capacity for a new global secondary index of an
// on-demand table, which the API reference says is not allowed. DynamoDB Local accepts it, so the
// error comes after every check Local makes: a request Local rejects gets Local's error.
func (t *Table) onDemandCapacityError(name string) error {
	return validationError(fmt.Sprintf(msgIndexOnDemand, name), "index", name, "table", t.Name)
}

// validateCreatedIndexThroughput checks the capacity a new global secondary index gets against the
// billing mode of the table: a provisioned table needs a capacity of at least 1 on both sides
// and an on-demand one takes none, which onDemandCapacityError reports last.
func (t *Table) validateCreatedIndexThroughput(gsiInput *types.GlobalSecondaryIndex, onDemand, update bool) error {
	name, pt := types.StringValue(gsiInput.IndexName), gsiInput.ProvisionedThroughput

	switch {
	case onDemand:
		// DynamoDB Local accepts a capacity here, so the request fails only once every other
		// check has passed (see onDemandCapacityError)
		return nil
	case pt == nil && update:
		return validationError(fmt.Sprintf(msgNewIndexNoCapacity, name), "table", t.Name)
	case pt == nil:
		// https://github.com/aws/aws-sdk-go/issues/3140
		return validationError(msgNoGSIThroughput)
	case invalidIndexCapacity(pt):
		return validationError(msgGSIThroughput, "index", name, "table", t.Name)
	}

	return nil
}

// buildGSI checks and builds a global index of a CreateTable or UpdateTable request, in the order
// DynamoDB Local reads it: its capacity, its name, whether the name came before (seen holds the
// indexes built before, nil for UpdateTable), its projection and key schema, then whether its key
// attributes have a definition.
func (t *Table) buildGSI(definitions map[string]string, gsiInput *types.GlobalSecondaryIndex, seen map[string]*index, onDemand bool) (*index, error) {
	if err := t.validateCreatedIndexThroughput(gsiInput, onDemand, seen == nil); err != nil {
		return nil, err
	}

	if err := validateIndexName(gsiInput.IndexName); err != nil {
		return nil, err
	}

	name := *gsiInput.IndexName

	if prev, ok := seen[name]; ok {
		if prev.typ == indexTypeLocal {
			return nil, validationError(msgIndexNameClash, "index", name, "table", t.Name)
		}

		return nil, validationError(msgDuplicateGSI, "index", name, "table", t.Name)
	}

	if err := validateIndexShape(name, gsiInput.Projection, gsiInput.KeySchema, true, t.projectedNames(seen)); err != nil {
		return nil, err
	}

	ks := parseKeySchema(gsiInput.KeySchema)

	if err := t.validateAttributeDefinition(definitions, ks, ownerGlobalIndex); err != nil {
		return nil, err
	}

	i := newIndex(t, indexTypeGlobal, ks)
	i.projection = gsiInput.Projection
	i.provisionedThroughput = gsiInput.ProvisionedThroughput
	i.createdAt = time.Now()

	return i, nil
}

// ApplyIndexChange applies the index change after checking it as UpdateTable does.
func (t *Table) ApplyIndexChange(change *types.GlobalSecondaryIndexUpdate) error {
	_, err := t.ApplyIndexChanges(t.Name, []*types.GlobalSecondaryIndexUpdate{change})

	return err
}

// AddGlobalIndexes adds global indexes to a table
func (t *Table) AddGlobalIndexes(input []*types.GlobalSecondaryIndex) error {
	return t.AddIndexes(input, nil)
}

// AddLocalIndexes adds local indexes to a table
func (t *Table) AddLocalIndexes(input []*types.LocalSecondaryIndex) error {
	return t.AddIndexes(nil, input)
}

// AddIndexes adds the indexes of a CreateTable request, or none of them. DynamoDB Local reads the
// local indexes before the global ones, and each index in order, so the first problem is
// reported: a local index on a table with no range key, then each local index, then the list of
// global indexes being empty, then each global one.
func (t *Table) AddIndexes(gsis []*types.GlobalSecondaryIndex, lsis []*types.LocalSecondaryIndex) error {
	if len(lsis) > 0 && t.KeySchema.rangeName() == "" {
		return validationError(msgLSIOnHashTable, "table", t.Name)
	}

	// DynamoDB Local counts the local indexes before it reads any of them
	if len(lsis) > maxLocalIndexes {
		return validationError(msgTooManyLSIs, "table", t.Name)
	}

	built := map[string]*index{}

	for _, lsi := range lsis {
		name, i, err := t.buildCreateTableLSI(lsi, built)
		if err != nil {
			return err
		}

		built[name] = i
	}

	// DynamoDB Local counts the global indexes once the local ones were read in full
	if len(gsis) > maxGlobalIndexes {
		return validationError(msgTooManyGSIs, "table", t.Name)
	}

	if gsis != nil && len(gsis) == 0 {
		return validationError(msgEmptyGSIList, "table", t.Name)
	}

	capacityIndex := ""

	for _, gsi := range gsis {
		if gsi == nil {
			gsi = &types.GlobalSecondaryIndex{}
		}

		i, err := t.buildGSI(t.AttributesDef, gsi, built, t.isOnDemand())
		if err != nil {
			return err
		}

		if t.isOnDemand() && gsi.ProvisionedThroughput != nil && capacityIndex == "" {
			capacityIndex = *gsi.IndexName
		}

		built[*gsi.IndexName] = i
	}

	maps.Copy(t.Indexes, built)

	// an earlier call's record stays: only a call that commits its indexes can set it
	if capacityIndex != "" && t.capacityOnDemandIndex == "" {
		t.capacityOnDemandIndex = capacityIndex
	}

	return nil
}

// buildCreateTableLSI checks and builds a local index of a CreateTable request. A nil entry is an
// empty index, which has no name. The name comes first, then whether it came before, then the
// projection and key schema, a range key, the hash key being the one of the table, and the
// definition of the range key.
func (t *Table) buildCreateTableLSI(lsi *types.LocalSecondaryIndex, seen map[string]*index) (string, *index, error) {
	if lsi == nil {
		lsi = &types.LocalSecondaryIndex{}
	}

	if err := validateIndexName(lsi.IndexName); err != nil {
		return "", nil, err
	}

	name := *lsi.IndexName

	if _, ok := seen[name]; ok {
		return "", nil, validationError(msgDuplicateLSI, "index", name, "table", t.Name)
	}

	if err := validateIndexShape(name, lsi.Projection, lsi.KeySchema, false, t.projectedNames(seen)); err != nil {
		return "", nil, err
	}

	ks := parseKeySchema(lsi.KeySchema)

	// parseKeySchema reads any key type but HASH as a range key, as DynamoDB Local does for a
	// table and a global index; a local index needs a RANGE one
	switch {
	case !slices.ContainsFunc(lsi.KeySchema, func(e *types.KeySchemaElement) bool { return e.KeyType == keyTypeRange }):
		return "", nil, validationError(msgLSINoRange, "index", name, "table", t.Name)
	case ks.hashName() != t.KeySchema.hashName():
		return "", nil, validationError(msgLSIHashMismatch, "index", name, "table", t.Name)
	}

	if err := t.validateAttributeDefinition(t.AttributesDef, ks, ownerLocalIndex); err != nil {
		return "", nil, err
	}

	i := newIndex(t, indexTypeLocal, ks)
	i.projection = lsi.Projection

	return name, i, nil
}

// validationException wraps a placeholder validation error as DynamoDB's ValidationException.
func validationException(err error) error {
	if err == nil {
		return nil
	}

	return types.NewError("ValidationException", err.Error(), nil)
}

func derefString(s *string) string {
	if s == nil {
		return ""
	}

	return *s
}

// validateWriteExpressions rejects up front any write expression that references a name or
// value placeholder missing from aliases or values, even when the table is empty or the
// condition would never be evaluated. DynamoDB checks the expressions of a write one at a time,
// the update expression in full before the condition (#296).
func validateWriteExpressions(aliases map[string]string, values map[string]*types.Item, exprs ...interpreter.LabeledExpression) error {
	return validationException(interpreter.ValidateExpressionsInOrder(aliases, values, exprs...))
}

// validateConditionExpression applies validateWriteExpressions to an optional condition.
func (t *Table) validateConditionExpression(aliases map[string]string, values map[string]*types.Item, condition *string) error {
	return validateWriteExpressions(aliases, values, t.conditionExpression(condition))
}

// conditionExpression is the labeled ConditionExpression of a write. The text of a native
// matcher is not DynamoDB syntax.
func (t *Table) conditionExpression(condition *string) interpreter.LabeledExpression {
	expression := derefString(condition)

	return interpreter.LabeledExpression{
		Label: "ConditionExpression", Expression: expression,
		SkipSyntax: t.nativeHasMatcher(expression, interpreter.ExpressionTypeConditional),
		// A condition sent as "" is a pointer to "", which a request without one is not (#336).
		Empty: condition != nil && expression == "",
	}
}

// deleteAliases converts the pointer-valued ExpressionAttributeNames of a DeleteItemInput.
func deleteAliases(names map[string]*string) map[string]string {
	aliases := make(map[string]string, len(names))

	for k, v := range names {
		if v != nil {
			aliases[k] = *v
		}
	}

	return aliases
}

// validateKeyCondition rejects up front a Query key condition that does not match the key
// schema of the table, or of the index being queried, as DynamoDB does: even when the table
// is empty, and once per request rather than per item.
func (t *Table) validateKeyCondition(input QueryInput) error {
	if input.Scan || input.KeyConditionExpression == "" {
		return nil
	}

	schema := t.KeySchema

	if input.Index != "" {
		idx, ok := t.Indexes[input.Index]
		if !ok {
			return nil
		}

		schema = idx.keySchema
	}

	if err := interpreter.ValidateKeyCondition(input.KeyConditionExpression, input.Aliases, schema.Hash, schema.Range); err != nil {
		return types.NewError("ValidationException", err.Error(), nil)
	}

	if err := t.validateKeyConditionTypes(input, input.Index, schema); err != nil {
		return types.NewError("ValidationException", err.Error(), nil)
	}

	return nil
}

// validateKeyConditionShape rejects a key condition whose operators, operands or conditions per
// attribute are wrong whatever the key schema, which DynamoDB reports ahead of ConsistentRead on
// a GSI. The key schema is checked later, by validateKeyCondition; the shape only needs it for how
// many conditions are too many.
func (t *Table) validateKeyConditionShape(input QueryInput) error {
	if input.KeyConditionExpression == "" {
		return nil
	}

	schema := t.KeySchema
	if idx, ok := t.Indexes[input.Index]; ok {
		schema = idx.keySchema
	}

	if err := interpreter.ValidateKeyConditionShape(input.KeyConditionExpression, input.Aliases, schema.Hash, schema.Range); err != nil {
		return types.NewError("ValidationException", err.Error(), nil)
	}

	return nil
}

// DynamoDB's texts for an ExclusiveStartKey it rejects, probed against DynamoDB Local (#171).
const (
	msgStartKeySize      = "Exclusive Start Key must have same size as table's key schema"
	msgStartKeyInvalid   = "The provided starting key is invalid"
	msgStartKeyType      = "Type mismatch for attribute to update"
	msgStartKeyPredicate = "The provided starting key does not match the range key predicate"
	msgStartKeyRestart   = "The query can return at most one row and cannot be restarted. "
)

// startKeyAttr is one key attribute an ExclusiveStartKey must hold: Hash when it is the hash key
// of the table or of the index, Index the index it belongs to ("" for the table's own key).
type startKeyAttr struct {
	Name  string
	Hash  bool
	Index string
}

// startKeyAttrs lists the key attributes of an ExclusiveStartKey in the order DynamoDB checks
// them: the table's hash and range key, then those of the index, in schema order, that it adds.
// idx is nil for the table.
func (t *Table) startKeyAttrs(idx *index, indexName string) []startKeyAttr {
	attrs := []startKeyAttr{{Name: t.KeySchema.hashName(), Hash: true}}

	if t.KeySchema.rangeName() != "" {
		attrs = append(attrs, startKeyAttr{Name: t.KeySchema.rangeName()})
	}

	if idx == nil {
		return attrs
	}

	for _, part := range idx.keySchema.parts() {
		for i, name := range part.names {
			if slices.ContainsFunc(attrs, func(a startKeyAttr) bool { return a.Name == name }) {
				continue
			}

			// Only the first hash attribute is "the hash key" of the index: Local words an
			// empty value of any other attribute as an invalid key, not as a query that cannot
			// be restarted.
			attrs = append(attrs, startKeyAttr{Name: name, Hash: part.hash && i == 0, Index: indexName})
		}
	}

	return attrs
}

// validateStartKey rejects an ExclusiveStartKey DynamoDB rejects, before any item is read (#171):
// one that is not a key of the table (or of the index being read), and, for a Query, one that
// does not satisfy the key condition, such as a key of another partition. It need not name an
// existing item (#258). The checks run in the order DynamoDB Local reports them:
//
//  0. a number DynamoDB cannot store, in any attribute;
//  1. the size: for the table and a local index, the number of key attributes (a table's key
//     schema, plus the index key for an LSI); for a global index, simply invalid;
//  2. each key attribute in turn, the table's first: it must be present, and of the declared type;
//  3. an empty S or B value in any of them, in the same order;
//  4. the key condition of a Query, which the start key must match.
//
// A nil ExclusiveStartKey is no start key. An empty map is one without attributes, which
// DynamoDB Local rejects as invalid, whatever it reads (#277), so the front ends must hand over
// the map as they got it.
func (t *Table) validateStartKey(input QueryInput) error {
	start := input.ExclusiveStartKey
	if start == nil {
		return nil
	}

	if len(start) == 0 {
		return validationError(msgStartKeyInvalid, startKeyDetail(input.Index, "reason", "empty")...)
	}

	if err := checkStartKeyNumbers(start); err != nil {
		return err
	}

	idx := t.Indexes[input.Index]
	attrs := t.startKeyAttrs(idx, input.Index)

	if len(start) != len(attrs) {
		msg := msgStartKeySize
		if idx != nil && idx.typ == indexTypeGlobal {
			msg = msgStartKeyInvalid
		}

		return validationError(msg, startKeyDetail(input.Index, "reason", fmt.Sprintf("%d attributes, want %d", len(start), len(attrs)))...)
	}

	for _, attr := range attrs {
		if err := t.checkStartKeyAttr(input.Index, attr, start); err != nil {
			return err
		}
	}

	for _, attr := range attrs {
		kind := emptyValueKind(start[attr.Name])
		if kind == "" {
			continue
		}

		msg := msgStartKeyInvalid + ": " + emptyKeyError(kind, attr.Index, attr.Name).Error()
		if attr.Hash {
			msg = msgStartKeyRestart + msg
		}

		return validationError(msg, startKeyDetail(input.Index, "attribute", attr.Name)...)
	}

	return t.checkStartKeyCondition(input)
}

// startKeyDetail is the detail of a start key error: the index when the search reads one (the
// table has no name to give), then kv.
func startKeyDetail(index string, kv ...string) []string {
	if index == "" {
		return kv
	}

	return append([]string{"index", index}, kv...)
}

// checkStartKeyAttr checks that start holds attr, with the type the table declares for it.
func (t *Table) checkStartKeyAttr(indexName string, attr startKeyAttr, start map[string]*types.Item) error {
	val, ok := start[attr.Name]
	if !ok {
		return validationError(msgStartKeyInvalid, startKeyDetail(indexName, "attribute", attr.Name, "reason", "missing")...)
	}

	if _, ok := getGoValue(val, t.AttributesDef[attr.Name]); !ok {
		return validationError(msgStartKeyType, startKeyDetail(indexName, "attribute", attr.Name,
			"expected", t.AttributesDef[attr.Name], "actual", itemTypeName(val))...)
	}

	return nil
}

// startKeyValueError is err, a problem with a value of the ExclusiveStartKey. A number that is not
// one keeps DynamoDB Local's text there, as the other ExclusiveStartKey errors do (#466): what real
// DynamoDB answers for it is not recorded.
func startKeyValueError(err error) error {
	value, ok := errors.AsType[*types.ValueError](err)
	if !ok || !errors.Is(value.NumberError(), ErrInvalidNumber) {
		return err
	}

	return types.NewError("ValidationException", value.LocalText(), nil)
}

// checkStartKeyNumbers rejects an N value of the ExclusiveStartKey that DynamoDB cannot store, with
// its text. It is checked ahead of the shape: left unreported, an unreadable key would restart the
// walk from the first item, and a client paging until LastEvaluatedKey is empty would never finish.
func checkStartKeyNumbers(start map[string]*types.Item) error {
	for _, name := range slices.Sorted(maps.Keys(start)) {
		if start[name] == nil || start[name].N == nil {
			continue
		}

		if err := types.ValidateNumber(*start[name].N); err != nil {
			return validationError(err.Error(), "attribute", name, "number", *start[name].N)
		}
	}

	return nil
}

// checkStartKeyCondition checks that a Query's ExclusiveStartKey satisfies its key condition, as
// an item would: it must hold the queried partition's hash key and, with a range condition, a
// range key inside it. A Scan has no key condition. The start key is matched as an item, which
// compares numbers by value, with the interpreter minidyn evaluates its own conditions with
// (D6: the parse is cached).
//
// On the table, a start key equal to the inclusive bound the walk ends at is rejected too, in
// the direction of the walk (#153, #466): no page hands it out, and nothing is left to read after
// it. DynamoDB Local and real DynamoDB agree. An index accepts it and gives an empty page.
func (t *Table) checkStartKeyCondition(input QueryInput) error {
	if input.Scan || input.KeyConditionExpression == "" {
		return nil
	}

	matched, err := t.InterpreterMatch(interpreter.MatchInput{
		TableName:      t.Name,
		Expression:     input.KeyConditionExpression,
		ExpressionType: interpreter.ExpressionTypeKey,
		Item:           input.ExclusiveStartKey,
		Aliases:        input.Aliases,
		Attributes:     input.ExpressionAttributeValues,
	})
	if err != nil {
		return types.NewError("ValidationException", err.Error(), nil)
	}

	if !matched || (input.Index == "" && t.endsOnBound(&input, nil, input.ExclusiveStartKey)) {
		return validationError(msgStartKeyPredicate, startKeyDetail(input.Index,
			"key condition", input.KeyConditionExpression)...)
	}

	return nil
}

// msgNestedKeyPath is DynamoDB's rejection of a map lookup or a list index on a key attribute,
// followed by "Key: <attribute>" for a key of the table or "IndexKey: <attribute>" for one of an
// index (#316).
const msgNestedKeyPath = "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: "

// keyAttribute is a key attribute of the table or of one of its indexes, the index being ""
// for the table's own.
type keyAttribute struct {
	name  string
	index string
}

// keyAttributesInCheckOrder lists the key attributes of the table and of every index, read
// or not, in the order DynamoDB Local looks at them: the table's hash and range key, then the
// local indexes and then the global ones, each kind by index name, the key attributes of an index
// in schema order. Local walks a Java HashMap of the names within a kind, which minidyn
// does not copy: the order of several nested keys on indexes of one kind is an intended
// divergence (see "Intentional divergences" in e2e/README.md).
func (t *Table) keyAttributesInCheckOrder() []keyAttribute {
	attrs := make([]keyAttribute, 0, 2+2*len(t.Indexes))

	for _, name := range []string{t.KeySchema.hashName(), t.KeySchema.rangeName()} {
		if name != "" {
			attrs = append(attrs, keyAttribute{name: name})
		}
	}

	for _, typ := range []indexType{indexTypeLocal, indexTypeGlobal} {
		for _, l := range t.listedIndexes(typ) {
			for key := range l.idx.keySchema.attrs() {
				attrs = append(attrs, keyAttribute{name: key, index: l.name})
			}
		}
	}

	return attrs
}

// hasPathSyntax reports whether the filter, projection or key condition has a '.' or a '['.
func (in QueryInput) hasPathSyntax() bool {
	return strings.ContainsAny(in.FilterExpression, ".[") || strings.ContainsAny(in.ProjectionExpression, ".[") ||
		strings.ContainsAny(in.searchKeyCondition(), ".[")
}

// validateNestedKeyPaths rejects a Query or Scan that goes into a key attribute with a map
// lookup or a list index (pk.x, pk[0]) in its FilterExpression, ProjectionExpression or, for
// a Query, KeyConditionExpression, checked in that order (#316). It applies to every key
// attribute of the table and of all its indexes, whichever one is read, and names the first
// of them in keyAttributesInCheckOrder, wherever the path sits in the expression. The syntax
// errors of the expressions are reported before it (validateSearchExpressions); a key condition
// a native matcher handles may still not parse, and only its own paths are skipped.
func (t *Table) validateNestedKeyPaths(input QueryInput) error {
	// A path goes into an attribute only with a '.' or a '[' in the expression (an alias holds a
	// whole attribute name), so a request without one allocates nothing here.
	if !input.hasPathSyntax() {
		return nil
	}

	nested := [][]string{interpreter.FilterNestedRootAttributes(input.FilterExpression, input.Aliases)}

	if input.projection != nil {
		nested = append(nested, input.projection.NestedRootAttributes())
	}

	if !input.Scan && input.KeyConditionExpression != "" {
		roots, ok := interpreter.KeyConditionNestedRootAttributes(input.KeyConditionExpression, input.Aliases)
		if ok {
			nested = append(nested, roots)
		}
	}

	return t.firstNestedKeyError(nested...)
}

// firstNestedKeyError names the first key attribute, in keyAttributesInCheckOrder, that the
// first of the lists of nested roots has, and then the next list, as DynamoDB checks one
// expression at a time. It is nil when none goes into a key.
func (t *Table) firstNestedKeyError(nested ...[]string) error {
	var order []keyAttribute

	for _, roots := range nested {
		if len(roots) == 0 {
			continue
		}

		if order == nil {
			order = t.keyAttributesInCheckOrder()
		}

		for _, key := range order {
			if !slices.Contains(roots, key.name) {
				continue
			}

			if key.index == "" {
				return validationError(msgNestedKeyPath+"Key: "+key.name, "attribute", key.name)
			}

			return validationError(msgNestedKeyPath+"IndexKey: "+key.name, "index", key.index, "attribute", key.name)
		}
	}

	return nil
}

// validateNestedKeyPathsInCondition rejects a write whose ConditionExpression goes into a key
// attribute of the table or of any index with a map lookup or a list index (#322), as
// validateNestedKeyPaths does for a filter. A TransactWriteItems ConditionCheck does not apply
// it: DynamoDB evaluates its condition. It comes after the placeholders and the syntax of the
// expressions and before everything the write evaluates. A condition without a '.' or a '['
// allocates nothing.
func (t *Table) validateNestedKeyPathsInCondition(aliases map[string]string, condition *string) error {
	if condition == nil || !strings.ContainsAny(*condition, ".[") || t.conditionExpression(condition).SkipSyntax {
		return nil
	}

	return t.firstNestedKeyError(interpreter.FilterNestedRootAttributes(*condition, aliases))
}

// validateNestedKeyPathsInUpdate rejects an UpdateExpression that goes into a key attribute with
// a map lookup or a list index in a target or an operand (#322). The nested targets of the
// table's own key are the "part of the key" rejection, which comes before this check, so what
// is left of them is an operand; an index key is named wherever it sits in the expression.
func (t *Table) validateNestedKeyPathsInUpdate(aliases map[string]string, update string) error {
	// The text of a native updater is not DynamoDB syntax.
	if !strings.ContainsAny(update, ".[") || t.nativeHasUpdater(update) {
		return nil
	}

	return t.firstNestedKeyError(interpreter.UpdateNestedRootAttributes(update, aliases))
}

// msgFilterKeyAttribute is DynamoDB's rejection of a Query FilterExpression naming a key attribute.
const msgFilterKeyAttribute = "Filter Expression can only contain non-primary key attributes: Primary key attribute: "

// validateFilterKeyAttributes rejects a Query whose FilterExpression names a key attribute of the
// table, or of the index when it queries one (#255): only the schema being read counts, so on a
// GSI the table's keys are plain attributes. DynamoDB names the first key attribute in key schema
// order (hash, then range), wherever it sits in the filter. A Scan has no such rule. It comes
// after the key condition and the start key, and before the projection checks of #202.
func (t *Table) validateFilterKeyAttributes(input QueryInput) error {
	if input.Scan || input.FilterExpression == "" {
		return nil
	}

	schema := t.KeySchema
	if idx, ok := t.Indexes[input.Index]; ok {
		schema = idx.keySchema
	}

	used := interpreter.FilterRootAttributes(input.FilterExpression, input.Aliases)

	for key := range schema.attrs() {
		if slices.Contains(used, key) {
			detail := []string{"attribute", key}
			if input.Index != "" {
				detail = []string{"index", input.Index, "attribute", key}
			}

			return validationError(msgFilterKeyAttribute+key, detail...)
		}
	}

	return nil
}

// validateFilterProjected rejects a Query on an index whose FilterExpression names attributes the
// index does not project, as DynamoDB does, with the attributes sorted. A Scan has no such rule: its
// filter reads the stored item.
func (t *Table) validateFilterProjected(input QueryInput) error {
	if input.Scan || input.FilterExpression == "" {
		return nil
	}

	idx, ok := t.Indexes[input.Index]
	if !ok {
		return nil
	}

	missing := idx.unprojected(interpreter.FilterRootAttributes(input.FilterExpression, input.Aliases))
	if len(missing) == 0 {
		return nil
	}

	return validationError(
		fmt.Sprintf("One or more parameter values were invalid: Secondary index %s does not project one or more filter attributes: [%s]",
			input.Index, strings.Join(missing, ", ")),
		"index", input.Index,
	)
}

// validateIndexProjection rejects a Query or Scan on a GSI whose ProjectionExpression names
// attributes the index does not project, with the attributes sorted. A GSI cannot read the table, so
// DynamoDB refuses the request, unlike an LSI (see index.readItem). It follows the Select checks.
func (t *Table) validateIndexProjection(input QueryInput) error {
	idx, ok := t.globalIndex(input.Index)
	if !ok || input.projection == nil {
		return nil
	}

	missing := idx.unprojected(input.projection.RootAttributes())
	if len(missing) == 0 {
		return nil
	}

	// DynamoDB Local lists these in Java HashSet order (b, zz gives [zz, b]); minidyn sorts, a D1
	// level-3 choice. The e2e normalizer sorts the list on both sides.
	return validationError(
		fmt.Sprintf("One or more parameter values were invalid: Global secondary index %s does not project [%s]",
			input.Index, strings.Join(missing, ", ")),
		"index", input.Index,
	)
}

// errKeyConditionType is a key condition value whose type differs from the key attribute's.
const errKeyConditionType = "One or more parameter values were invalid: Condition parameter type does not match schema type"

// validateKeyConditionTypes checks the values a (structurally valid) key condition compares
// key attributes to: their types against the ones declared for the attributes, that no range key
// operand is over 1024 bytes (#274) and that none is an empty S or B value. The bounds of a
// BETWEEN, their types and their order, are the walk of the expression's (#164, #368). Missing
// placeholders are left to the evaluation, which reports them.
func (t *Table) validateKeyConditionTypes(input QueryInput, indexName string, schema keySchema) error {
	placeholders := interpreter.KeyConditionPlaceholders(input.KeyConditionExpression, input.Aliases)

	for _, part := range schema.parts() {
		for _, attr := range part.names {
			phs := placeholders[attr]

			// The size of a range key operand is read before its type or whether it is empty. The
			// partition key has no limit here.
			if !part.hash {
				if err := rangeKeyOperandSize(input.ExpressionAttributeValues, phs, indexName, attr); err != nil {
					return err
				}
			}

			values := make([]*types.Item, 0, len(phs))
			for _, ph := range phs {
				values = append(values, input.ExpressionAttributeValues[ph])
			}

			if err := keyConditionValues(values, t.AttributesDef[attr], indexName, attr); err != nil {
				return err
			}
		}
	}

	return nil
}

// keyConditionValues checks the values a key condition compares the key attribute attr, declared
// with type want, to: first their types, then that none is empty.
func keyConditionValues(values []*types.Item, want, indexName, attr string) error {
	for _, v := range values {
		actual := itemTypeName(v)
		if actual != "" && want != "" && actual != want {
			return errors.New(types.WithDetail(errKeyConditionType, "attribute", attr, "expected", want, "actual", actual))
		}
	}

	for _, v := range values {
		if kind := emptyValueKind(v); kind != "" {
			return emptyKeyError(kind, indexName, attr)
		}
	}

	return nil
}

// rangeKeyOperandSize rejects a Query whose key condition compares the range key attr to a value
// of more than 1024 bytes, whatever its type: phs are the placeholders of the operands.
func rangeKeyOperandSize(values map[string]*types.Item, phs []string, indexName, attr string) error {
	for _, ph := range phs {
		if keyBytes(values[ph]) <= maxRangeKeyBytes {
			continue
		}

		detail := []string{"attribute", attr}
		if indexName != PrimaryIndexName {
			detail = append(detail, "index", indexName)
		}

		detail = append(detail, "size", strconv.Itoa(keyBytes(values[ph])))

		return errors.New(types.WithDetail(rangeKeyConditionSizeText, detail...))
	}

	return nil
}

// isKeyType reports whether typ is a type a key attribute can have.
func isKeyType(typ string) bool { return typ == "S" || typ == "N" || typ == "B" }

// parseStartKey encodes the ExclusiveStartKey for schema. validateStartKey has already checked its
// shape and types, so an error here is not expected.
func (t *Table) parseStartKey(schema keySchema, startkeyAttr map[string]*types.Item) (string, error) {
	if len(startkeyAttr) == 0 {
		return "", nil
	}

	startKey, err := schema.GetKey(t.AttributesDef, startkeyAttr)
	if err != nil {
		return "", types.NewError("ValidationException", err.Error(), nil)
	}

	return startKey, nil
}

func getPrimaryKey(index *index, k string) (string, bool) {
	pk, ok := k, true

	if index != nil {
		pk, ok = index.getPrimaryKey(k)
	}

	return pk, ok
}

// fetchQueryData returns the index to search (nil for the table) and its sorted keys. For a
// Query whose key condition pins the partition key, only the keys of that partition are
// returned, so the search is O(log n + partition size) instead of a walk over every key.
// The key condition is still evaluated on each returned key.
//
// seeked reports whether the keys were narrowed to prefix.
func (t *Table) fetchQueryData(input QueryInput) (idx *index, keys []string, prefix string, seeked bool) {
	if input.Index != "" {
		i := t.Indexes[input.Index]
		prefix, ok := t.keyPrefix(input, i.keySchema)
		i.startSearch(input.ScanIndexForward, prefix, ok)

		if ok {
			return i, keysWithPrefix(i.sortedKeys, prefix), prefix, true
		}

		return i, i.sortedKeys, "", false
	}

	if prefix, ok := t.keyPrefix(input, t.KeySchema); ok {
		return nil, keysWithPrefix(t.SortedKeys, prefix), prefix, true
	}

	return nil, t.SortedKeys, "", false
}

// checkSeek keeps a seeked search equivalent to the full walk it replaces: when the
// partition has no keys, the conditions are still evaluated once against the first item the
// walk would have visited, so invalid conditions keep failing whether or not the partition
// holds data.
//
// The key condition's shape and value types are already validated up front by
// validateKeyCondition, so this only surfaces errors that need an evaluation: in the
// FilterExpression, or in the key condition at run time (e.g. an undefined placeholder).
//
// The ExclusiveStartKey is already validated (validateStartKey, #171): it has the key attributes,
// in the queried partition and inside the key condition's range. It need not be an existing item
// (#258), see skipToStartKey.
func (t *Table) checkSeek(input QueryInput, idx *index, keys []string) error {
	if len(keys) != 0 {
		return nil
	}

	probe, ok := t.firstSearchItem(idx)
	if !ok {
		return nil
	}

	if _, _, err := t.matchKey(input, probe); err != nil {
		return types.NewError("ValidationException", err.Error(), nil)
	}

	return nil
}

// firstSearchItem returns the first item a full walk of the table (or index) would visit.
func (t *Table) firstSearchItem(idx *index) (map[string]*types.Item, bool) {
	if idx != nil {
		refs := idx.orderedRefs()
		if len(refs) == 0 {
			return nil, false
		}

		item, ok := t.Data[refs[0][0]]

		return item, ok
	}

	if len(t.SortedKeys) == 0 {
		return nil, false
	}

	item, ok := t.Data[t.SortedKeys[0]]

	return item, ok
}

// keyPrefix returns the encoded leading part (see key_encoding.go) of every key a Query's key
// condition can match, if its partition is one: the hash attributes, then the leading range
// attributes that the condition compares with an equality. It is a prefix of the stored key of
// every item the condition selects and of no other: each encoded attribute is self-delimiting,
// so it can't start another value, and every spelling of a number encodes the same. The keys
// that start with it are one run of the sorted keys. The condition on the range attribute after
// them, if any, is left to the evaluation of each key. Callers use it to skip keys that can't
// match.
func (t *Table) keyPrefix(input QueryInput, schema keySchema) (string, bool) {
	if input.Scan || input.KeyConditionExpression == "" || len(schema.Hash) == 0 {
		return "", false
	}

	prefix := make([]byte, 0, 32)

	for _, part := range schema.parts() {
		for _, attr := range part.names {
			next, ok := t.appendEquality(prefix, input, attr)
			if !ok && part.hash {
				return "", false
			}

			// The first range attribute without an equality ends the prefix.
			if !ok {
				return string(prefix), true
			}

			prefix = next
		}
	}

	return string(prefix), true
}

// appendEquality appends to dst the encoding of the value the key condition requires the key
// attribute attr to equal. It reports false when the condition does not, or when the value
// can't be a key value (the evaluation reports that).
func (t *Table) appendEquality(dst []byte, input QueryInput, attr string) ([]byte, bool) {
	ph, ok := interpreter.KeyConditionEquality(input.KeyConditionExpression, input.Aliases, attr)
	if !ok {
		return nil, false
	}

	val, ok := input.ExpressionAttributeValues[ph]
	if !ok || val == nil {
		return nil, false
	}

	out, ok, err := appendKeyValue(dst, attr, t.AttributesDef[attr], val)
	if !ok || err != nil {
		return nil, false
	}

	return out, true
}

// keysWithPrefix returns the contiguous run of sorted keys that start with prefix.
func keysWithPrefix(keys []string, prefix string) []string {
	lo := sort.SearchStrings(keys, prefix)
	n := sort.Search(len(keys)-lo, func(j int) bool { return !strings.HasPrefix(keys[lo+j], prefix) })

	return keys[lo : lo+n]
}

// startKeySkip returns how many of keys the search skips to resume after the input's
// ExclusiveStartKey: none without one.
func (t *Table) startKeySkip(input QueryInput, idx *index, keys []string) (int, error) {
	startKey, err := t.parseStartKey(t.KeySchema, input.ExclusiveStartKey)
	if err != nil || startKey == "" {
		return 0, err
	}

	startIK := ""

	if idx != nil {
		startIK, err = t.parseStartKey(idx.keySchema, input.ExclusiveStartKey)
		if err != nil {
			return 0, err
		}
	}

	return skipToStartKey(idx, keys, startKey, startIK, input.ScanIndexForward), nil
}

// skipToStartKey returns how many of keys the search skips to resume after the
// ExclusiveStartKey, whose encoded table key is startKey and, for an index search, whose encoded
// index key is startIK (#258). The start key need not belong to an item: the search resumes at
// the first key after it, in the direction of the walk. The encoded keys keep DynamoDB's order,
// so they are compared, never parsed.
//
// validateStartKey has put the start key inside the queried partition, so no key is skipped for
// being outside it.
func skipToStartKey(idx *index, keys []string, startKey, startIK string, forward bool) int {
	if idx != nil {
		return idx.skipPast(startKey, startIK, forward)
	}

	pos := sort.SearchStrings(keys, startKey)

	return skipped(pos, pos < len(keys) && keys[pos] == startKey, len(keys), forward)
}

func (t *Table) getMatchedItemAndCount(input *QueryInput, pk string, idx *index) (map[string]*types.Item, map[string]*types.Item, interpreter.ExpressionType, bool, error) {
	storedItem, ok := t.Data[pk]

	lastMatchExpressionType, matched, err := t.matchKey(*input, storedItem)
	if err != nil {
		return nil, nil, lastMatchExpressionType, false, err
	}

	// keyItem is what the search keeps of the item it read. getLastKey builds a new key from it,
	// so it is the stored item, unless the read report keeps it, which holds a copy.
	keyItem := storedItem
	if readKeepsStored(input, idx) {
		keyItem = copyItem(storedItem)
	}

	if !ok || !matched {
		return nil, keyItem, lastMatchExpressionType, false, nil
	}

	baseItem := storedItem
	if idx != nil {
		baseItem = idx.readItem(storedItem, *input)
	}

	if input.projection != nil {
		projected, err := t.LangInterpreter.ProjectChecked(input.projection, baseItem)
		if err != nil {
			return nil, nil, lastMatchExpressionType, false, err
		}

		return projected, keyItem, lastMatchExpressionType, true, nil
	}

	if idx != nil {
		return baseItem, keyItem, lastMatchExpressionType, true, nil
	}

	// a matched table item is handed out, so it is a copy: the one keyItem holds, if any
	if !readKeepsStored(input, idx) {
		return copyItem(storedItem), keyItem, lastMatchExpressionType, true, nil
	}

	return keyItem, keyItem, lastMatchExpressionType, true, nil
}

func shouldReturnNextKey(item map[string]*types.Item, count, scanned, limit, keysSize int64) bool {
	if len(item) == 0 || limit == 0 {
		return false
	}

	return scanned <= keysSize && limit <= count
}

func shouldCountItem(expressionType interpreter.ExpressionType, matched bool) bool {
	return expressionType == "" || expressionType == interpreter.ExpressionTypeFilter || (expressionType == interpreter.ExpressionTypeKey && matched)
}

func shouldBreakPage(count, limit int64) bool {
	return limit != 0 && limit == count
}

// GetKeyAt returns the key value in a given position
func GetKeyAt(sortedKeys []string, size int64, pos int64, forward bool) string {
	if !forward {
		return sortedKeys[size-1-int64(pos)]
	}

	return sortedKeys[pos]
}

// SearchResult is one page of results from SearchData.
type SearchResult struct {
	Items            []map[string]*types.Item
	LastEvaluatedKey map[string]*types.Item
	// ScannedCount is the number of items read on this page before the filter
	// expression ran: items before the start key, or outside the key condition, are not read.
	ScannedCount int64
	// ReadItems are the items the request read, one per item counted in ScannedCount, when
	// QueryInput.TrackRead is set: the stored items of a table, the entries of the index
	// otherwise (what the index projects of them). They are taken before the FilterExpression
	// and the projection of the request, which is what DynamoDB bills a Query or Scan for.
	ReadItems []map[string]*types.Item
	// FetchedItems are the stored items an LSI Query fetched from the table, when TrackRead is
	// set: it fetches every item it reads, a filter notwithstanding, when the request asks for
	// ALL_ATTRIBUTES or names attributes in a ProjectionExpression and the index does not
	// project every attribute.
	FetchedItems []map[string]*types.Item
}

// checkProjection validates the ProjectionExpression and keeps its parse for the items.
func (in *QueryInput) checkProjection() error {
	projection, err := checkProjection(in.ProjectionExpression, in.EmptyExpressions.Has(types.ProjectionExpr), in.Aliases)
	in.projection = projection

	return err
}

// validateSearch runs the checks DynamoDB makes of a Query or Scan before it reads an item, in
// its order. It keeps the parse of the ProjectionExpression in input and returns the segment of
// a parallel Scan (nil for any other search).
func (t *Table) validateSearch(input *QueryInput) (*segmentRange, error) {
	if err := t.validateSearchRequest(input); err != nil {
		return nil, err
	}

	if err := t.validateKeyCondition(*input); err != nil {
		return nil, err
	}

	// DynamoDB checks the start key right after the key condition, ahead of the index's projection
	// and Select. Its values come first: a number it cannot store, a set with a duplicate member.
	if err := validateItemValues(input.ExclusiveStartKey); err != nil {
		return nil, startKeyValueError(err)
	}

	if err := t.validateStartKey(*input); err != nil {
		return nil, err
	}

	// DynamoDB rejects a filter on a key attribute before it looks at what the index projects.
	if err := t.validateFilterKeyAttributes(*input); err != nil {
		return nil, err
	}

	if err := t.validateFilterProjected(*input); err != nil {
		return nil, err
	}

	// DynamoDB reports Select after the key condition and the filter attributes.
	if err := t.validateSelect(*input); err != nil {
		return nil, err
	}

	// DynamoDB Local checks Segment and TotalSegments (a Scan only) ahead of the index's projection.
	segment, err := t.validateSegment(*input)
	if err != nil {
		return nil, err
	}

	if input.Scan {
		if err := t.validateNestedKeyPaths(*input); err != nil {
			return nil, err
		}
	}

	return segment, t.validateIndexProjection(*input)
}

// SearchData queries the table based on the input.
func (t *Table) SearchData(input QueryInput) (SearchResult, error) { //nolint:gocognit // query loop with paging, filters, and interpreter errors
	segment, err := t.validateSearch(&input)
	if err != nil {
		return SearchResult{}, err
	}

	items := []map[string]*types.Item{}
	limit := input.Limit
	index, sortedKeys, _, seeked := t.fetchQueryData(input)

	if seeked {
		if serr := t.checkSeek(input, index, sortedKeys); serr != nil {
			return SearchResult{}, serr
		}
	}

	skip, err := t.startKeySkip(input, index, sortedKeys)
	if err != nil {
		return SearchResult{}, err
	}

	last := map[string]*types.Item{}
	sortedKeysSize := int64(len(sortedKeys))

	forward := input.ScanIndexForward

	var (
		count   int64
		scanned = int64(skip)
		read    readTrace
		size    int
		more    bool
	)

	for pos := skip; pos < len(sortedKeys); pos++ {
		k := GetKeyAt(sortedKeys, sortedKeysSize, int64(pos), forward)

		pk, ok := getPrimaryKey(index, k)
		if !ok {
			scanned++
			continue
		}

		if t.outsideSegment(segment, pk) {
			// Another segment's item is not read: it is not counted. scanned only decides whether
			// a LastEvaluatedKey is returned, which needs the whole key range to be walked.
			scanned++
			continue
		}

		item, keyItem, expressionType, matched, gerr := t.getMatchedItemAndCount(&input, pk, index)
		if gerr != nil {
			return SearchResult{}, types.NewError("ValidationException", gerr.Error(), nil)
		}

		if matched {
			items = append(items, item)
		}

		scanned++

		// Only evaluated items are read: they count toward Limit and ScannedCount, and can be
		// the LastEvaluatedKey.
		if shouldCountItem(expressionType, matched) {
			count++
			last = keyItem

			if input.TrackRead {
				read.add(&input, index, keyItem)
			}

			size += readSize(&input, index, keyItem)
		}

		if shouldBreakPage(count, limit) {
			break
		}

		if size >= pageSizeLimit {
			more, err = t.itemFollows(input, index, segment, sortedKeys, pos+1)
			if err != nil {
				return SearchResult{}, err
			}

			break
		}
	}

	// A page that Limit stops has a next page, as in DynamoDB Local (#153, #466), except where
	// the last item read ends a table Query's range. One that its size stops has a next page when
	// another item follows.
	var lastKey map[string]*types.Item
	if more || (shouldReturnNextKey(last, count, scanned, limit, sortedKeysSize) && !t.endsOnBound(&input, index, last)) {
		lastKey = t.getLastKey(last, index)
	}

	return SearchResult{
		Items:            items,
		LastEvaluatedKey: lastKey,
		ScannedCount:     count,
		ReadItems:        read.items,
		FetchedItems:     read.fetched,
	}, nil
}

// readTrace collects what a search read for SearchResult.
type readTrace struct {
	items   []map[string]*types.Item
	fetched []map[string]*types.Item
}

// readKeepsStored tells whether the read report of a search keeps the item it read as it is: a
// table read keeps it in ReadItems, and an index read that fetches from the table keeps it in
// FetchedItems. getMatchedItemAndCount copies the item exactly then.
func readKeepsStored(input *QueryInput, idx *index) bool {
	if !input.TrackRead {
		return false
	}

	return idx == nil || (!input.Scan && idx.fetchesFromTable(*input))
}

// add records one item read. stored is the whole stored item, a copy when readKeepsStored.
func (r *readTrace) add(input *QueryInput, idx *index, stored map[string]*types.Item) {
	if idx == nil {
		r.items = append(r.items, stored)
		return
	}

	// An index is read through its entries, a Scan included: the GSI and LSI guides size a read
	// by what the index projects. DynamoDB Local bills a Scan of a KEYS_ONLY or INCLUDE index by
	// the whole table items instead.
	r.items = append(r.items, idx.ProjectItem(stored))

	if readKeepsStored(input, idx) {
		r.fetched = append(r.fetched, stored)
	}
}

// endsOnBound tells whether last, the last item a Query read, sits exactly on the inclusive end
// of its sort key range in the direction of the walk: "<=" or the upper bound of BETWEEN going
// forward, ">=" or the lower bound going backward. DynamoDB Local returns no LastEvaluatedKey
// then, on a table (#153). It returns one in every other case, at the end of a partition and
// at the end of an index range included, and so does minidyn: real DynamoDB answers those at
// random (#466), and Local's omission on an index over the table's sort key loses the items
// tied with the last one. Items of a table have distinct sort keys, so none is left to read.
//
// The values are compared as encoded keys, so 3 and 3.0 are one number.
func (t *Table) endsOnBound(input *QueryInput, idx *index, last map[string]*types.Item) bool {
	rng := t.KeySchema.rangeName()
	// A key condition with one placeholder holds no range.
	if input.Scan || idx != nil || rng == "" || strings.Count(input.KeyConditionExpression, ":") < 2 {
		return false
	}

	ph, ok := interpreter.KeyConditionEnd(input.KeyConditionExpression, input.Aliases, rng, input.ScanIndexForward)
	if !ok {
		return false
	}

	bound, ok, err := appendKeyValue(nil, rng, t.AttributesDef[rng], input.ExpressionAttributeValues[ph])
	if err != nil || !ok {
		return false
	}

	end, ok, err := appendKeyValue(nil, rng, t.AttributesDef[rng], last[rng])

	return err == nil && ok && bytes.Equal(bound, end)
}

// getLastKey is the LastEvaluatedKey for the last item a page read. No next page is an absent
// key, not an empty one: an empty one fed back as ExclusiveStartKey is rejected (#277), which
// the SDK paginators would do.
func (t *Table) getLastKey(item map[string]*types.Item, index *index) map[string]*types.Item {
	key := t.KeySchema.getKeyItem(item)

	if index != nil {
		iKey := index.keySchema.getKeyItem(item)
		maps.Copy(key, iKey)
	}

	return key
}

// nativeHasMatcher reports whether the native interpreter is on and owns the text of the expression.
func (t *Table) nativeHasMatcher(expression string, kind interpreter.ExpressionType) bool {
	lookup, ok := t.NativeInterpreter.(interpreter.MatcherLookup)

	return t.UseNativeInterpreter && ok && lookup.HasMatcher(t.Name, expression, kind)
}

// nativeHasUpdater is nativeHasMatcher for update expressions.
func (t *Table) nativeHasUpdater(expression string) bool {
	lookup, ok := t.NativeInterpreter.(interpreter.UpdaterLookup)

	return t.UseNativeInterpreter && ok && lookup.HasUpdater(t.Name, expression)
}

// ForgetNativeRegistrations drops what the native interpreter holds for this table, when it
// keeps state per table. The front ends call it when they delete the table (#298).
func (t *Table) ForgetNativeRegistrations() {
	if forgetter, ok := t.NativeInterpreter.(interpreter.TableForgetter); ok {
		forgetter.ForgetTable(t.Name)
	}
}

// InterpreterMatch evaluates a match expression against an item
func (t *Table) InterpreterMatch(input interpreter.MatchInput) (bool, error) {
	if t.UseNativeInterpreter {
		matched, err := t.NativeInterpreter.Match(input)
		if err == nil {
			return matched, nil
		}
	}

	matched, err := t.LangInterpreter.Match(input)
	if err != nil {
		return false, err
	}

	return matched, nil
}

// MatchConditionCheck evaluates the condition of a TransactWriteItems ConditionCheck against
// the stored item. It rejects an attribute value DynamoDB does not accept before evaluating: a
// nil value would reach the interpreter's MapToObject otherwise (#268). The front ends have
// already run ValidateWriteValues over the request; checking again here keeps this the one safe
// entry point and costs one walk of the condition's values.
func (t *Table) MatchConditionCheck(expression string, aliases map[string]string, values, stored map[string]*types.Item) (bool, error) {
	if err := validateExpressionValues(values); err != nil {
		return false, err
	}

	if err := validateExpressionAttributesSize(aliases, values); err != nil {
		return false, err
	}

	// The text of a native matcher is not DynamoDB's, and has no 4096-byte limit.
	if !t.nativeHasMatcher(expression, interpreter.ExpressionTypeConditional) {
		if err := interpreter.CheckExpressionSize("ConditionExpression", expression); err != nil {
			return false, validationException(err)
		}

		if err := interpreter.CheckExpressionTotalSize("ConditionExpression", expression, aliases, values); err != nil {
			return false, validationException(err)
		}
	}

	return t.InterpreterMatch(interpreter.MatchInput{
		TableName:      t.Name,
		Expression:     expression,
		ExpressionType: interpreter.ExpressionTypeConditional,
		Item:           stored,
		Aliases:        aliases,
		Attributes:     values,
	})
}

func (t *Table) matchKey(input QueryInput, item map[string]*types.Item) (interpreter.ExpressionType, bool, error) { //nolint:gocognit // key, filter, and conditional expression branches
	var lastMatchExpressionType interpreter.ExpressionType
	matched := input.Scan

	if input.KeyConditionExpression != "" {
		var err error

		matched, err = t.InterpreterMatch(interpreter.MatchInput{
			TableName:      t.Name,
			Expression:     input.KeyConditionExpression,
			ExpressionType: interpreter.ExpressionTypeKey,
			Item:           item,
			Aliases:        input.Aliases,
			Attributes:     input.ExpressionAttributeValues,
		})
		if err != nil {
			return interpreter.ExpressionTypeKey, false, err
		}
		lastMatchExpressionType = interpreter.ExpressionTypeKey
	}

	if input.FilterExpression != "" {
		if matched {
			m, err := t.InterpreterMatch(interpreter.MatchInput{
				TableName:      t.Name,
				Expression:     input.FilterExpression,
				ExpressionType: interpreter.ExpressionTypeFilter,
				Item:           item,
				Aliases:        input.Aliases,
				Attributes:     input.ExpressionAttributeValues,
			})
			if err != nil {
				return interpreter.ExpressionTypeFilter, false, err
			}
			matched = m
			// Only items that passed the key condition were evaluated by the filter: an item
			// that failed it (e.g. another partition sharing the search prefix) must not count
			// toward Limit.
			lastMatchExpressionType = interpreter.ExpressionTypeFilter
		}
	}

	if input.ConditionExpression != nil && *input.ConditionExpression != "" {
		var err error

		matched, err = t.InterpreterMatch(interpreter.MatchInput{
			TableName:      t.Name,
			Expression:     *input.ConditionExpression,
			ExpressionType: interpreter.ExpressionTypeConditional,
			Item:           item,
			Aliases:        input.Aliases,
			Attributes:     input.ExpressionAttributeValues,
		})
		if err != nil {
			return interpreter.ExpressionTypeConditional, false, err
		}
		lastMatchExpressionType = interpreter.ExpressionTypeConditional
	}

	return lastMatchExpressionType, matched, nil
}

func (t *Table) setItem(key string, item map[string]*types.Item) {
	_, exists := t.Data[key]
	t.Data[key] = item

	if !exists {
		pos := sort.SearchStrings(t.SortedKeys, key)
		t.SortedKeys = slices.Insert(t.SortedKeys, pos, key)
	}
}

// indexKeyViolation is the first index key attribute of an item that DynamoDB rejects: an empty S
// or B value (empty is the kind), a value of another type than the index declares (actual is
// that type) or a value over the size limit (size is its bytes, limit the most it can have).
// index is "" when there is none. A part with several attributes also has a limit for all of them
// together (aggregate): attr then lists them, comma separated, size is their bytes and hash tells
// which part it is.
type indexKeyViolation struct {
	index, attr, empty, actual string
	size, limit                int
	aggregate, hash            bool
}

// firstIndexKeyViolation reports the first index key attribute of item that is empty, of the
// wrong type or oversized (#274). DynamoDB Local reports the local secondary indexes before the global ones, and
// the hash key of an index before its range key, checking both problems on an attribute
// together. Within a kind the order is by name: Local's own order among several local indexes is
// unverified, and the table does not keep the declaration order.
//
// An empty value of another type than the index declares is told by the caller's path: an
// update expression reports it as empty (emptyOfAnyType), as a whole item put does not, since
// there it is a type mismatch and only a value of the declared type is empty.
//
// aggregate adds the check of the attributes of a part together. Local makes it for a put (also
// in a batch and a transaction) and not for an update, which stores the item in the index.
func (t *Table) firstIndexKeyViolation(item map[string]*types.Item, emptyOfAnyType, aggregate bool) indexKeyViolation {
	names := t.sortedIndexNames()
	slices.SortStableFunc(names, func(a, b string) int {
		return cmp.Compare(indexKindRank(t.Indexes[a]), indexKindRank(t.Indexes[b]))
	})

	for _, name := range names {
		if v := t.firstViolationOfIndex(name, item, emptyOfAnyType, aggregate); v.index != "" {
			return v
		}
	}

	return indexKeyViolation{}
}

// firstViolationOfIndex is firstIndexKeyViolation for the index called name: its attributes one
// by one in schema order, then, when aggregate, the attributes of each part together, hash part
// first.
func (t *Table) firstViolationOfIndex(name string, item map[string]*types.Item, emptyOfAnyType, aggregate bool) indexKeyViolation {
	ks := t.Indexes[name].keySchema

	for _, part := range ks.parts() {
		for _, attr := range part.names {
			actual := wrongTypeName(item[attr], t.AttributesDef[attr])

			if kind := emptyValueKind(item[attr]); kind != "" && (emptyOfAnyType || actual == "") {
				return indexKeyViolation{index: name, attr: attr, empty: kind}
			}

			if actual != "" {
				return indexKeyViolation{index: name, attr: attr, actual: actual}
			}

			if limit, size := keySizeLimit(part.hash), keyBytes(item[attr]); size > limit {
				return indexKeyViolation{index: name, attr: attr, size: size, limit: limit}
			}
		}
	}

	if !aggregate {
		return indexKeyViolation{}
	}

	for _, part := range ks.parts() {
		if size, limit := aggregateKeySize(part, item), keySizeLimit(part.hash); size > limit {
			return indexKeyViolation{
				index: name, attr: strings.Join(presentAttrs(part, item), ", "), size: size, limit: limit,
				aggregate: true, hash: part.hash,
			}
		}
	}

	return indexKeyViolation{}
}

// indexKindRank orders local indexes before global ones.
func indexKindRank(idx *index) int {
	if idx.typ == indexTypeLocal {
		return 0
	}

	return 1
}

// validateItemKeyValues rejects an item whose primary key or index key attributes hold an
// empty value, one of the wrong type or one over the size limit. DynamoDB Local reports the
// attributes of the primary key one by one, then the index keys (see firstPrimaryKeyViolation
// and firstIndexKeyViolation). An empty value of another type than the key declares is a type
// mismatch, not an empty value. An item that lacks a primary key attribute is left to
// primaryKeyOf, which reports it before the index keys are looked at.
func (t *Table) validateItemKeyValues(item map[string]*types.Item) error {
	missing, err := t.KeySchema.firstPrimaryKeyViolation(t.AttributesDef, item)
	if err != nil || missing != "" {
		return err
	}

	return t.indexKeyViolationError(t.firstIndexKeyViolation(item, false, true))
}

// indexKeyViolationError is the error DynamoDB gives for an item put or updated with the
// index key violation v, or nil when there is none.
func (t *Table) indexKeyViolationError(v indexKeyViolation) error {
	switch {
	case v.index == "":
		return nil
	case v.empty != "":
		return emptyKeyError(v.empty, v.index, v.attr)
	case v.actual != "":
		return indexKeyTypeError(v, t.AttributesDef[v.attr])
	case v.aggregate:
		return indexKeyAggregateError(v)
	}

	return indexKeySizeError(v)
}

// validateUpdatedIndexKeys rejects an updated item whose index key attributes hold an empty
// value, with the message DynamoDB gives for an update expression, one of the wrong type or one
// over the size limit.
func (t *Table) validateUpdatedIndexKeys(item map[string]*types.Item) error {
	v := t.firstIndexKeyViolation(item, true, false)
	if v.empty != "" {
		return errors.New(types.WithDetail(emptyKeyValuePrefix+updateIndexKeyText+fmt.Sprintf(emptyKeyValueText, v.empty),
			"index", v.index, "attribute", v.attr))
	}

	return t.indexKeyViolationError(v)
}

// leftOutKeyError is the error of an update that leaves as it was an index key value a new index
// left the item out for (#274, #472): old is the item before the update. It is nil when the update
// changed the value DynamoDB rejects, and for an empty value, whose text is the same either way. An
// update that writes the same value again counts as leaving it: no record has that case.
func (t *Table) leftOutKeyError(old, item map[string]*types.Item) error {
	v := t.firstIndexKeyViolation(item, true, false)
	if v.index == "" || v.empty != "" || !reflect.DeepEqual(old[v.attr], item[v.attr]) {
		return nil
	}

	switch {
	case v.actual == "":
		return &indexKeyError{cause: ErrIndexKeySize, text: leftOutSizeText +
			types.Detail("index", v.index, "attribute", v.attr, "size", strconv.Itoa(v.size), "limit", strconv.Itoa(v.limit))}
	case isKeyType(v.actual):
		return &indexKeyError{cause: ErrIndexKeyTypeMismatch, text: leftOutTypeText +
			types.Detail("index", v.index, "attribute", v.attr, "expected", t.AttributesDef[v.attr], "actual", v.actual)}
	}

	return nil
}

// indexKeysOf computes the key item has in every secondary index, by index name ("" when it
// is not indexed there). It fails when an index rejects the item, before anything is written.
func (t *Table) indexKeysOf(item map[string]*types.Item) (map[string]string, error) {
	keys := make(map[string]string, len(t.Indexes))

	for _, name := range t.sortedIndexNames() {
		indexKey, err := t.Indexes[name].keySchema.GetKey(t.AttributesDef, item)
		if err != nil {
			return nil, err
		}

		keys[name] = indexKey
	}

	return keys, nil
}

// writeItem stores item under key and points every index at the key indexKeys (from
// indexKeysOf) gives it. It cannot fail.
func (t *Table) writeItem(key string, item map[string]*types.Item, indexKeys map[string]string) {
	t.recordUndo(key, false)
	t.setItem(key, item)

	for name, indexKey := range indexKeys {
		t.Indexes[name].setRef(key, indexKey)
	}
}

func (t *Table) getItem(key string) map[string]*types.Item {
	item, exists := t.Data[key]
	if !exists {
		return map[string]*types.Item{}
	}

	return item
}

// Clear removes data and sorted keys from a table
func (t *Table) Clear() {
	t.SortedKeys = []string{}
	t.Data = map[string]map[string]*types.Item{}
}

// WriteRequest is one put or delete of a batch write. Exactly one of Put (the whole item) and
// Delete (the key) is set. A front end keeps an empty Item or Key as an empty non-nil map, so
// the request is told apart from one that sets neither, which stands for an Item or Key that is
// missing from the request.
type WriteRequest struct {
	Put    map[string]*types.Item
	Delete map[string]*types.Item
}

// WriteValues are one item of a TransactWriteItems request: how many operations it sets and the
// attribute values of its operation.
type WriteValues struct {
	// ReturnValuesOnConditionCheckFailure is the mode of the operation, "" when not sent, and Shape
	// the name DynamoDB gives the operation in its error: "put", "update", "delete" or "conditionCheck".
	ReturnValuesOnConditionCheckFailure, Shape string
	// Null marks a null member of TransactItems, which sets no operation.
	Null bool
	// Operations is how many of Put, Update, Delete and ConditionCheck the item sets. Exactly
	// one is valid.
	Operations int
	// Expression is the operation's ExpressionAttributeValues.
	Expression map[string]*types.Item
	// Expressions are the texts of the operation's expressions, the UpdateExpression of an Update
	// first. Their placeholders say which invalid value is reported first.
	Expressions []string
	// Sized are the operation's expressions with their labels, an UpdateExpression first, whose
	// size is checked before anything else of the item.
	Sized []interpreter.LabeledExpression
	// Item is the Item of a Put and the Key of an Update, a Delete and a ConditionCheck.
	Item map[string]*types.Item
	// Put is true when the item is a Put, whose Item is sized (#320). The Key of the other
	// operations is not.
	Put bool
	// Names is the operation's ExpressionAttributeNames.
	Names map[string]string
	// Update is true when the item is an Update, whose UpdateExpression is sized (#343).
	Update bool
	// UpdateExpression is the UpdateExpression of an Update.
	UpdateExpression string
}

// nativeUpdate reports whether the UpdateExpression of the item is the text of a native updater.
func (op WriteValues) nativeUpdate() bool {
	for _, e := range op.Sized {
		if e.Label == "UpdateExpression" {
			return e.SkipSyntax
		}
	}

	return false
}

// LabeledWriteExpressions are the expressions of a transactional write for WriteValues.Sized: its
// UpdateExpression, when update is not nil, then its ConditionExpression, when condition is not
// nil. An expression a request does not set is left out; one it sets to "" is Empty (#336).
func LabeledWriteExpressions(update, condition *string) []interpreter.LabeledExpression {
	var exprs []interpreter.LabeledExpression

	if update != nil {
		exprs = append(exprs, interpreter.LabeledExpression{Label: "UpdateExpression", Expression: *update, Empty: *update == ""})
	}

	if condition != nil {
		exprs = append(exprs, interpreter.LabeledExpression{Label: "ConditionExpression", Expression: *condition, Empty: *condition == ""})
	}

	return exprs
}

// LabeledWriteExpressionsFor is LabeledWriteExpressions for an item whose table the front end looked
// up (nil when it does not exist): the text of a matcher or an updater registered in the native
// interpreter of the table is a Go function, not DynamoDB syntax, so its syntax is left unchecked,
// as it is when the item is applied.
func LabeledWriteExpressionsFor(t *Table, update, condition *string) []interpreter.LabeledExpression {
	exprs := LabeledWriteExpressions(update, condition)
	if t == nil {
		return exprs
	}

	for i := range exprs {
		if exprs[i].Label == "UpdateExpression" {
			exprs[i].SkipSyntax = t.nativeHasUpdater(exprs[i].Expression)

			continue
		}

		exprs[i].SkipSyntax = t.nativeHasMatcher(exprs[i].Expression, interpreter.ExpressionTypeConditional)
	}

	return exprs
}

// ValidateTransactWriteCount rejects a TransactWriteItems request whose item list is null (null
// is true), empty, or over 100 items. DynamoDB checks it before any item.
func ValidateTransactWriteCount(count int, null bool) error {
	switch {
	case null:
		return validationError(msgTransactWriteNull)
	case count == 0:
		return validationError(msgTransactWriteEmpty)
	case count > transactWriteItemLimit:
		return validationError(msgTransactWriteTooMany, "items", strconv.Itoa(count))
	}

	return nil
}

// ValidateTransactGetCount rejects a TransactGetItems request whose item list is empty (or null,
// which DynamoDB cannot tell from empty: both read "Value null ... must not be null") or over 100
// items. DynamoDB checks it before any item.
func ValidateTransactGetCount(count int) error {
	switch {
	case count == 0:
		return validationError(msgTransactGetNull)
	case count > transactWriteItemLimit:
		return validationError(msgTransactWriteTooMany, "items", strconv.Itoa(count))
	}

	return nil
}

// TransactNullEntryError is the error of the null entry at index of TransactItems (#472).
func TransactNullEntryError(index int) error {
	return validationError("TransactItems can't be null", "index", strconv.Itoa(index))
}

// TransactGetNoGetError is the error of the TransactGetItems entry at index that sets no Get, and
// is not null. DynamoDB Local answers it with the text of
// a null list, at the position of the entry among the table and key checks of the items.
func TransactGetNoGetError(index int) error {
	return validationError(msgTransactGetNull, "index", strconv.Itoa(index), "field", "Get")
}

// ValidateClientRequestToken rejects a TransactWriteItems ClientRequestToken that is set and
// empty or longer than 36 characters. The API reference gives it a length of 1 to 36 (D1);
// DynamoDB Local accepts an empty one. A nil token is no token: the SDK fills one in when the
// caller sets none. DynamoDB counts UTF-16 code units, so an emoji is two. It comes right after
// the item count check, before every other check of the request.
func ValidateClientRequestToken(token *string) error {
	if token == nil {
		return nil
	}

	if *token == "" {
		return validationError(msgClientRequestTokenEmpty)
	}

	units := 0

	for _, r := range *token {
		units++

		if r > 0xFFFF {
			units++
		}

		if units > clientRequestTokenLimit {
			return validationError(msgClientRequestToken, "value", *token)
		}
	}

	return nil
}

// ValidateWriteValues rejects a TransactWriteItems request, before it applies anything, when an
// item does not set exactly one operation or a number in any of its operations is one DynamoDB
// does not store. DynamoDB Local goes item by item, in request order: for each, the number of
// operations, then the numbers (the expression values before the item or key). So an invalid
// number in an item comes before a wrong operation count in a later one.
func ValidateWriteValues(ops []WriteValues) error {
	for i, op := range ops {
		switch {
		case op.Null:
			return TransactNullEntryError(i)
		case op.Operations == 0:
			return validationError(msgTransactWriteNoOp, "index", strconv.Itoa(i))
		case op.Operations > 1:
			return validationError(msgTransactWriteTwoOps, "index", strconv.Itoa(i))
		}

		if err := validateWriteItemEnum(i, op); err != nil {
			return err
		}

		// A names or values map sent as {} next to an expression comes right after it (#336).
		if err := validateWriteItemEmptyMaps(op); err != nil {
			return err
		}

		// DynamoDB Local checks the placeholder keys of an item right after its operation count and
		// before its numbers and sizes (#140).
		if err := validateWriteItemKeys(op); err != nil {
			return err
		}

		if err := validateWriteItemValues(op); err != nil {
			return afterLaterEnums(err, ops, i+1)
		}

		// The item's own expressions, then the names and values they do not use, are checked in the
		// item's turn, ahead of the shape and the numbers of the items after it and of the tables
		// (#243, #444). The walk stops there. A problem of an expression waits for the token lookup; an
		// unused name or value does not (#470).
		if err := op.expressionProblems(); err != nil {
			return err
		}
	}

	return nil
}

// afterLaterEnums is the answer for err, a problem of the values of an item: an item that is too
// large comes after the enum of every item, so of those from next on too (#463).
func afterLaterEnums(err error, ops []WriteValues, next int) error {
	if !isItemSizeError(err) {
		return err
	}

	for i := next; i < len(ops); i++ {
		if enumErr := validateWriteItemEnum(i, ops[i]); enumErr != nil {
			return enumErr
		}
	}

	return err
}

// validateWriteItemEnum checks the ReturnValuesOnConditionCheckFailure of the item at index, in its
// turn and ahead of its expressions, its keys, its table and the token lookup. DynamoDB reads the
// numbers and attribute names of the item first (#463, record R4RequestEnumOrder).
func validateWriteItemEnum(index int, op WriteValues) error {
	if isNoneOrAllOld(op.ReturnValuesOnConditionCheckFailure) {
		return nil
	}

	if op.hasExpression() {
		if err := validateValueNames(op.Expression); err != nil {
			return err
		}

		err := types.ValidateExpressionAttributeValues(op.Expression, func() []string {
			return interpreter.ExpressionValuePlaceholders(op.Expressions...)
		})
		if err != nil {
			return types.NewError("ValidationException", err.Error(), nil)
		}
	}

	if err := validateItemValues(op.Item); err != nil {
		return err
	}

	return ValidateTransactItemReturnValuesOnConditionCheckFailure(index, op.Shape, &op.ReturnValuesOnConditionCheckFailure)
}

// inItemTurn is the error of the expressions of an item of a TransactWriteItems. It ends the walk of
// ValidateWriteValues, and a front end reports it after the ClientRequestToken lookup, not before: a
// repeated token with other parameters is an IdempotentParameterMismatch first, as the API reference
// says (D1), which Local does not do.
type inItemTurn struct{ err error }

func (e inItemTurn) Error() string { return e.err.Error() }

func (e inItemTurn) Unwrap() error { return e.err }

// IsInItemTurn reports whether err, an error of ValidateWriteValues, is a problem of the
// expressions of an item, which the caller reports after the ClientRequestToken lookup (#345).
func IsInItemTurn(err error) bool {
	_, ok := errors.AsType[inItemTurn](err)

	return ok
}

// expressionProblems is what DynamoDB Local finds in an item's own expressions in the item's turn:
// the problems of the expressions themselves (their syntax, the functions and reserved words, the
// placeholders they use that are not declared, the targets of an update that overlap), then the
// names and values no expression uses. The first are inItemTurn. An item with no expression is
// skipped, as for its keys: its names and values are rejected for that, after the numbers of every
// item. A matcher or an updater of the native interpreter is not DynamoDB syntax: the front end marks
// it in Sized (LabeledWriteExpressionsFor). It allocates only to build an error.
func (op WriteValues) expressionProblems() error {
	if !op.hasExpression() {
		return nil
	}

	if err := validateWriteExpressions(op.Names, op.Expression, op.Sized...); err != nil {
		return inItemTurn{err}
	}

	if len(op.Names) == 0 && len(op.Expression) == 0 {
		return nil
	}

	// An item has at most an UpdateExpression and a ConditionExpression. An Update of a caller that
	// lists only Expressions has them there.
	var buf [2]string

	texts := buf[:0]

	for _, e := range op.Sized {
		texts = append(texts, e.Expression)
	}

	if len(texts) == 0 {
		texts = append(texts, op.Expressions...)
	}

	return validateUnusedPlaceholders(op.Names, op.Expression, texts, texts)
}

// validateWriteItemKeys rejects the lowest bad key of the names of an item, then of its values.
// An item with no expression is skipped: Local rejects its names and values for that, after the
// numbers and sizes of every item, and core does the same when the item is applied, except for a
// ConditionCheck, whose missing expression is the required-member error instead
// (RequireConditionCheckExpression).
func validateWriteItemKeys(op WriteValues) error {
	if !op.hasExpression() {
		return nil
	}

	if name, ok := lowestBadKey(maps.Keys(op.Names), true); ok {
		return placeholderKeyError(true, name)
	}

	if name, ok := lowestBadKey(maps.Keys(op.Expression), false); ok {
		return placeholderKeyError(false, name)
	}

	return nil
}

// hasExpression reports whether the item has an expression. Only "" is none: DynamoDB reads a text
// of whitespace as an expression, whose size is checked and whose syntax is wrong (#140). An
// expression sent as "" counts too, since the request did send it (#336).
func (op WriteValues) hasExpression() bool {
	for _, e := range op.Sized {
		if e.Expression != "" || e.Empty {
			return true
		}
	}

	for _, e := range op.Expressions {
		if e != "" {
			return true
		}
	}

	return false
}

// validateWriteItemExpressionValues checks the expression attributes and the expressions of an
// item that has an expression: the numbers of its values, its name entries and the 2 MiB, then the
// size of each expression.
func validateWriteItemExpressionValues(op WriteValues) error {
	if err := validateExpressionValues(op.Expression, op.Expressions...); err != nil {
		return err
	}

	// The entries of ExpressionAttributeNames of an operation come after its expression values
	// and before its item or key (#344).
	if err := ValidateExpressionNames(op.Names); err != nil {
		return err
	}

	if err := validateExpressionAttributesSize(op.Names, op.Expression); err != nil {
		return err
	}

	// Then the size of each expression, ahead of the numbers and the size of the item. The text of a
	// native matcher or updater is a Go function's, with no limit (#449).
	for _, e := range op.Sized {
		if e.SkipSyntax {
			continue
		}

		if err := interpreter.CheckExpressionSize(e.Label, e.Expression); err != nil {
			return validationException(err)
		}
	}

	return nil
}

// validateWriteItemValues is the part of ValidateWriteValues that follows the operation count: the
// expression values, the name entries and the 2 MiB, the size of each expression, then the item.
func validateWriteItemValues(op WriteValues) error {
	// An item with no expression has its expression attributes skipped: Local rejects them for
	// that, later and ahead of their numbers and sizes, and still checks its item or key here.
	if op.hasExpression() {
		if err := validateWriteItemExpressionValues(op); err != nil {
			return err
		}
	}

	// An item over 400 KB is an error of the whole request, not a cancellation (#320).
	if err := validatePutItem(op.Item, op.Put); err != nil {
		return err
	}

	// An Update whose SET and ADD operands are over 400 KB fails the whole request (#343), unless
	// its text is a native updater's, which is not parsed (#449), as in validateUpdateLimits.
	if op.Update && !op.nativeUpdate() {
		if err := validateUpdateOperandsSize(op.UpdateExpression, op.Names, op.Expression); err != nil {
			return err
		}
	}

	return nil
}

// validateBatchValues rejects a missing Item or Key (a request that sets neither Put nor Delete)
// and an invalid number anywhere in a batch write. DynamoDB Local reports them, in request order,
// before any other problem of the batch.
func validateBatchValues(names []string, requests map[string][]WriteRequest) error {
	for _, name := range names {
		for _, req := range requests[name] {
			values := req.Put
			if values == nil {
				values = req.Delete
			}

			if values == nil {
				return validationError(msgBatchWriteNullValue)
			}

			// Each put is sized after its numbers, before the keys of any request (#320).
			if err := validatePutItem(values, req.Put != nil); err != nil {
				return err
			}
		}
	}

	return nil
}

// ValidateBatchWriteLists rejects the first entry of a BatchWriteItem, in the order of the names it
// goes by, that has no request: lengths are the lengths of the lists of the entries, by the
// reference the request writes each with. A front end that merges the entries of one table, named
// by its name and by its ARN, checks them with it first, as Local reports an empty list by its own
// reference.
func ValidateBatchWriteLists(lengths map[string]int) error {
	for _, name := range slices.Sorted(maps.Keys(lengths)) {
		if lengths[name] == 0 {
			return validationError(fmt.Sprintf(msgBatchWriteEmptyList, name))
		}
	}

	return nil
}

// ValidateBatchWrite rejects a whole batch write when any of its requests is invalid, so a
// front end can apply none of them (D8). lookup finds a table by name.
//
// DynamoDB rejects a batch without tables, and a table without requests, before it looks at a
// request. Then, for each table, it validates each request and compares its key with the keys of
// the requests before it, so a key named twice is rejected (#235) whatever the requests are, a
// put and a delete included. Keys are compared as the table stores them: only the key
// attributes count, and equal numbers match. The same key in two tables is fine. The first
// invalid request or duplicate in the order of the requests is the one reported.
//
// Which error wins when a batch has both a missing table and an invalid request is not stable
// in DynamoDB Local: probes got either error depending on the order of the tables on the wire
// and on the table's key schema. minidyn reports invalid requests first, and a missing table
// only when every request of the existing tables is valid. When two existing tables are
// invalid, Local reports the first one in the request; a Go map carries no order, so minidyn
// uses table name order, and the requests of a table in order. Both are minidyn's choices (D1
// level 3), pinned by unit tests.
func ValidateBatchWrite(lookup func(name string) (*Table, bool), requests map[string][]WriteRequest) error {
	lengths := make(map[string]int, len(requests))
	for name, reqs := range requests {
		lengths[name] = len(reqs)
	}

	if err := validateBatchWriteEntries(lengths); err != nil {
		return err
	}

	names := slices.Sorted(maps.Keys(requests))

	var missing error

	if err := validateBatchValues(names, requests); err != nil {
		return err
	}

	// DynamoDB Local checks the name of every table before it looks for any of them
	if err := validateTableReferences(names); err != nil {
		return err
	}

	for _, name := range names {
		table, ok := lookup(name)
		if !ok {
			if missing == nil {
				missing = TableNotFoundError(name)
			}

			continue
		}

		if err := table.validateWriteRequests(requests[name]); err != nil {
			return err
		}
	}

	return missing
}

// validateBatchWriteEntries rejects a batch without tables, or a table without requests.
func validateBatchWriteEntries(lengths map[string]int) error {
	if len(lengths) == 0 {
		return validationError(msgBatchWriteNoRequests)
	}

	return ValidateBatchWriteLists(lengths)
}

// ValidateBatchWriteEntries runs the checks of a BatchWriteItem that answer ahead of an invalid
// ReturnConsumedCapacity (#463): a batch without tables, a table without requests, and a table name
// DynamoDB does not accept. No record has the last one next to an invalid mode: for a BatchGetItem
// with a short name DynamoDB answers one message with both (R4RequestEnumOrder), which minidyn does
// not. lengths are the lengths of the lists by table name.
func ValidateBatchWriteEntries(lengths map[string]int) error {
	if err := validateBatchWriteEntries(lengths); err != nil {
		return err
	}

	return validateTableReferences(slices.Sorted(maps.Keys(lengths)))
}

// validateTableReferences checks the table names of a batch request.
func validateTableReferences(names []string) error {
	for _, name := range names {
		if err := ValidateTableReference(name); err != nil {
			return err
		}
	}

	return nil
}

// validateWriteRequests validates the requests of one table in order, each one before it is
// compared with the keys of the requests before it.
func (t *Table) validateWriteRequests(requests []WriteRequest) error {
	seen := make(map[string]struct{}, len(requests))

	for i, req := range requests {
		var (
			key string
			err error
		)

		// validateBatchValues already rejected a request that sets neither Put nor Delete.
		if req.Put != nil {
			if len(req.Put) == 0 {
				return validationError(msgBatchWriteNullItem)
			}

			key, err = t.validatedPutKey(req.Put)
		} else {
			key, err = t.CheckedKeyOf(req.Delete)
		}

		if err != nil {
			return err
		}

		if _, duplicate := seen[key]; duplicate {
			return validationError(msgBatchDuplicateKeys, "table", t.Name, "request", strconv.Itoa(i))
		}

		seen[key] = struct{}{}
	}

	return nil
}

// validatedPutKey runs the checks Put makes on an item that do not depend on a condition, in
// the same order, and returns the storage key of the item. It changes nothing, so a batch can
// reject an invalid request before it applies any (D8).
func (t *Table) validatedPutKey(item map[string]*types.Item) (string, error) {
	if err := validatePutItem(item, false); err != nil {
		return "", err
	}

	if err := t.checkItemKeyValues(item); err != nil {
		return "", err
	}

	key, err := t.primaryKeyOf(item)
	if err != nil {
		return "", err
	}

	if _, err := t.checkedIndexKeysOf(item); err != nil {
		return "", err
	}

	return key, nil
}

// CheckedKeyOf runs the checks a key gets before it is read or deleted and returns its storage
// key: its values, that it holds exactly the primary key attributes, and that none is missing.
func (t *Table) CheckedKeyOf(key map[string]*types.Item) (string, error) {
	// A key the fast path accepts passes validateItemValues (#504).
	if _, ok := itemIsPlainlyValid(key); !ok {
		if err := validateItemValues(key); err != nil {
			return "", err
		}
	}

	if err := t.checkPrimaryKeyShape(key); err != nil {
		return "", err
	}

	return t.primaryKeyOf(key)
}

// The helpers below are the steps Put, Delete and the Validate* functions have in common. Each
// returns a ValidationException, so a check added to one reaches every path that calls it.

// validateItemValues rejects an attribute value DynamoDB does not accept.
func validateItemValues(m map[string]*types.Item) error {
	if err := validateItemNames(m); err != nil {
		return err
	}

	if err := types.ValidateItemMap(m); err != nil {
		return itemValueError(err)
	}

	return nil
}

// validateExpressionValues rejects an expression attribute value DynamoDB does not accept. When
// several are invalid, it reports the one the expressions name first, those of the first
// expression before those of the next; with no expression, or for the placeholders they do not
// name, the one with the lowest name (DynamoDB Local's own choice is not stable).
func validateExpressionValues(m map[string]*types.Item, exprs ...string) error {
	if err := validateValueNames(m); err != nil {
		return err
	}

	// The numbers and sets come first, the size second. Local has no stable order between them
	// (#341); sizing a value no one has validated would also cost time and memory, a number such
	// as 1e1000000 inside a list being sized as a big.Rat (#320).
	if err := types.ValidateExpressionAttributeValues(m, func() []string { return interpreter.ExpressionValuePlaceholders(exprs...) }); err != nil {
		return expressionValueError(err)
	}

	return validateExpressionValuesSize(m)
}

// checkItemKeyValues rejects an item whose primary key or index key attributes hold an empty value,
// a value of another type than declared, or one over the size limit.
func (t *Table) checkItemKeyValues(item map[string]*types.Item) error {
	if err := t.validateItemKeyValues(item); err != nil {
		return validationFailure(err)
	}

	return nil
}

// checkPrimaryKeyShape rejects a key that does not hold exactly the primary key attributes, or
// whose values are empty, of the wrong type or oversized.
func (t *Table) checkPrimaryKeyShape(key map[string]*types.Item) error {
	if err := t.KeySchema.validatePrimaryKeyMap(t.AttributesDef, key); err != nil {
		return validationFailure(err)
	}

	return nil
}

// primaryKeyOf returns the storage key of an item, or a key, and rejects one that is missing a
// key attribute or has one of the wrong type.
func (t *Table) primaryKeyOf(item map[string]*types.Item) (string, error) {
	key, err := t.KeySchema.GetKey(t.AttributesDef, item)
	if err != nil {
		return "", types.NewError("ValidationException", err.Error(), nil)
	}

	return key, nil
}

// checkedIndexKeysOf is indexKeysOf with its error as a ValidationException.
func (t *Table) checkedIndexKeysOf(item map[string]*types.Item) (map[string]string, error) {
	keys, err := t.indexKeysOf(item)
	if err != nil {
		return nil, types.NewError("ValidationException", err.Error(), nil)
	}

	return keys, nil
}

// Put puts an item into the table. It returns the item it replaced when
// ReturnValues is ALL_OLD, and nil otherwise (or when there was none).
func (t *Table) Put(input *types.PutItemInput) (map[string]*types.Item, error) {
	return t.put(input, true)
}

// PutInTransaction is Put for the Put of a TransactWriteItems, whose item ValidateWriteValues has
// already sized: it does not size it again (#320). Do not call it for a request that has not run
// ValidateWriteValues.
func (t *Table) PutInTransaction(input *types.PutItemInput) (map[string]*types.Item, error) {
	return t.put(input, false)
}

func (t *Table) put(input *types.PutItemInput, sizeItem bool) (map[string]*types.Item, error) { //nolint:gocognit,gocyclo // conditional write, key resolution, GSI updates
	if err := validateWriteEnums(PutItemOperation, input.ReturnValues, input.ReturnValuesOnConditionCheckFailure, input.ReturnConsumedCapacity); err != nil {
		return nil, err
	}

	// Names or values with no condition to use them come right after the enums, ahead of the
	// legacy parameters (#243), which come ahead of the item (#156, #447).
	if err := validateMapsNeedExpression(types.EmptyOf(input.ConditionExpression, types.ConditionExpr), input.ExpressionAttributeNames, input.ExpressionAttributeValues, derefString(input.ConditionExpression)); err != nil {
		return nil, err
	}

	if err := validateWriteLegacyParameters(input.Legacy, "", false, input.ConditionExpression); err != nil {
		return nil, err
	}

	// DynamoDB reports the numbers of the item first, then its size (#320), the values of its key
	// attributes and a key attribute it lacks, and only then the keys of the placeholders
	// and the numbers of the condition values (#243).
	if err := validatePutItem(input.Item, sizeItem); err != nil {
		return nil, err
	}

	if err := t.checkItemKeyValues(input.Item); err != nil {
		return nil, err
	}

	key, keyErr := t.primaryKeyOf(input.Item)
	if keyErr != nil {
		return nil, keyErr
	}

	if err := validatePlaceholderKeys(input.ExpressionAttributeNames, input.ExpressionAttributeValues); err != nil {
		return nil, err
	}

	if err := validateExpressionValues(input.ExpressionAttributeValues); err != nil {
		return nil, err
	}

	// The entries of ExpressionAttributeNames come after the numbers of the values (#344).
	if err := ValidateExpressionNames(input.ExpressionAttributeNames); err != nil {
		return nil, err
	}

	// The 2 MiB of the names and the values come after the entries of the names (#140).
	if err := validateExpressionAttributesSize(input.ExpressionAttributeNames, input.ExpressionAttributeValues); err != nil {
		return nil, err
	}

	if err := t.validateConditionExpression(input.ExpressionAttributeNames, input.ExpressionAttributeValues, input.ConditionExpression); err != nil {
		return nil, err
	}

	// A name or a value no expression uses is reported after the expression's own problems (#243).
	if err := validateUnusedPlaceholders(input.ExpressionAttributeNames, input.ExpressionAttributeValues, []string{derefString(input.ConditionExpression)}, []string{derefString(input.ConditionExpression)}); err != nil {
		return nil, err
	}

	if err := t.validateNestedKeyPathsInCondition(input.ExpressionAttributeNames, input.ConditionExpression); err != nil {
		return nil, err
	}

	item := copyItem(input.Item)
	canonicalizeTopLevelNumbers(item)

	// support conditional writes
	if input.ConditionExpression != nil {
		_, matched, merr := t.matchKey(QueryInput{
			Index:                     PrimaryIndexName,
			ExpressionAttributeValues: input.ExpressionAttributeValues,
			Aliases:                   input.ExpressionAttributeNames,
			Limit:                     1,
			ConditionExpression:       input.ConditionExpression,
		}, t.getItem(key))
		if merr != nil {
			return nil, types.NewError("ValidationException", merr.Error(), nil)
		}

		if !matched {
			return nil, t.conditionalCheckFailed(input.ConditionExpression, input.ReturnValuesOnConditionCheckFailure, t.getItem(key))
		}
	}

	indexKeys, err := t.checkedIndexKeysOf(item)
	if err != nil {
		return nil, err
	}

	old := t.Data[key]

	t.writeItem(key, item, indexKeys)

	if input.ReturnValues == nil || *input.ReturnValues != "ALL_OLD" {
		old = nil
	}

	return old, nil
}

func (t *Table) interpreterUpdate(input interpreter.UpdateInput) error {
	if t.UseNativeInterpreter {
		return t.NativeInterpreter.Update(input)
	}

	return t.LangInterpreter.Update(input)
}

// validateWriteEnums is ValidateRequestEnums for the input of a write.
func validateWriteEnums(op Operation, returnValues, onFailure, capacity *string) error {
	return ValidateRequestEnums(op, RequestEnums{
		ReturnValues:                        derefString(returnValues),
		ReturnValuesOnConditionCheckFailure: derefString(onFailure),
		ReturnConsumedCapacity:              derefString(capacity),
	})
}

// ValidateNoneOrAllOldReturnValues accepts the ReturnValues modes that PutItem
// and DeleteItem support: empty, NONE and ALL_OLD.
func ValidateNoneOrAllOldReturnValues(rv *string) error {
	if rv == nil || isNoneOrAllOld(*rv) {
		return nil
	}

	return types.NewError("ValidationException", invalidReturnValuesMessage(*rv), nil)
}

// invalidReturnValuesMessage is DynamoDB's text for a ReturnValues outside the modes the
// operation supports, the same for PutItem, UpdateItem and DeleteItem.
func invalidReturnValuesMessage(value string) string {
	return types.WithDetail("Return values set to invalid value", "value", value, "field", "ReturnValues")
}

// isNoneOrAllOld reports whether v is a mode of the NONE | ALL_OLD enums (ReturnValues of
// PutItem and DeleteItem, ReturnValuesOnConditionCheckFailure). Empty means the default.
func isNoneOrAllOld(v string) bool {
	switch v {
	case "", "NONE", "ALL_OLD":
		return true
	default:
		return false
	}
}

// isUpdateReturnValue reports whether v is a ReturnValues mode of UpdateItem: the NONE | ALL_OLD
// modes plus UPDATED_OLD, UPDATED_NEW and ALL_NEW. Empty means the default.
func isUpdateReturnValue(v string) bool {
	if isNoneOrAllOld(v) {
		return true
	}

	switch v {
	case "UPDATED_OLD", "UPDATED_NEW", "ALL_NEW":
		return true
	default:
		return false
	}
}

// ValidateUpdateItemReturnValues accepts the ReturnValues modes UpdateItem supports.
func ValidateUpdateItemReturnValues(rv *string) error {
	if rv == nil || isUpdateReturnValue(*rv) {
		return nil
	}

	return types.NewError("ValidationException", invalidReturnValuesMessage(*rv), nil)
}

// writtenAttributes returns a sparse copy of item with only the written paths that resolve in it,
// in the shape of a projection, as real DynamoDB does (#465): the siblings of a nested path are left
// out, and a list holds only the written elements, in list order.
func writtenAttributes(item map[string]*types.Item, paths [][]language.PathElement) map[string]*types.Item {
	out := map[string]*types.Item{}

	var padded []*types.Item

	for _, path := range paths {
		val, ok := language.LookupProjectedPath(item, path)
		if !ok {
			continue
		}

		if val = deepCopyTypesItem(val); len(path) == 1 {
			out[path[0].Key] = val
			continue
		}

		padded = append(padded, language.SetProjectedPath(out, path, *val)...)
	}

	language.CompactPaddedLists(padded)

	return out
}

// buildUpdateItemReturnAttributes builds the UpdateItem Attributes response. UPDATED_OLD and
// UPDATED_NEW return what the update expression writes (paths), whether or not the value changed, as
// it was in oldItem or is in newItem.
func buildUpdateItemReturnAttributes(rv *string, paths [][]language.PathElement,
	oldItem, newItem map[string]*types.Item,
) map[string]*types.Item {
	mode := ""

	if rv != nil {
		mode = *rv
	}

	switch mode {
	case "ALL_NEW":
		return copyItem(newItem)
	case "ALL_OLD":
		return copyItem(oldItem)
	case "UPDATED_OLD":
		return writtenAttributes(oldItem, paths)
	case "UPDATED_NEW":
		return writtenAttributes(newItem, paths)
	default:
		return nil
	}
}

// Update updates an item in the table based on the input
func (t *Table) Update(input *types.UpdateItemInput) (map[string]*types.Item, error) { //nolint:gocognit,gocyclo // conditional writes, interpreter update, GSI updates
	// The enums come first (#463). Then DynamoDB Local reports the names or values sent with no
	// expression to use them, the legacy parameters (#156), the key, the names or values sent as {} next to an expression,
	// the keys of the placeholders, the numbers and sizes of the values, the update expression in
	// full, the condition, and the names and values no expression uses (#243).
	if err := validateWriteEnums(UpdateItemOperation, input.ReturnValues, input.ReturnValuesOnConditionCheckFailure, input.ReturnConsumedCapacity); err != nil {
		return nil, err
	}

	// The update's text is "" when it was not sent, which EmptyExpressions tells from one sent as "".
	if err := validateMapsNeedExpression(input.EmptyExpressions|types.EmptyOf(input.ConditionExpression, types.ConditionExpr),
		input.ExpressionAttributeNames, input.ExpressionAttributeValues, input.UpdateExpression, derefString(input.ConditionExpression)); err != nil {
		return nil, err
	}

	if err := validateWriteLegacyParameters(input.Legacy, input.UpdateExpression, input.EmptyExpressions.Has(types.UpdateExpr), input.ConditionExpression); err != nil {
		return nil, err
	}

	key, keyErr := t.CheckedKeyOf(input.Key)
	if keyErr != nil {
		return nil, keyErr
	}

	// The maps sent as {} next to an expression come after the key (#336).
	if err := ValidateEmptyAttributeMaps(EmptyMap(input.ExpressionAttributeNames), EmptyMap(input.ExpressionAttributeValues),
		input.UpdateExpression != "" || input.EmptyExpressions.Has(types.UpdateExpr) || input.ConditionExpression != nil); err != nil {
		return nil, err
	}

	if err := validatePlaceholderKeys(input.ExpressionAttributeNames, input.ExpressionAttributeValues); err != nil {
		return nil, err
	}

	// The numbers and sizes of the values, the entries of ExpressionAttributeNames and the size of
	// the SET and ADD operands come before the expressions' own problems.
	if err := t.validateUpdateLimits(input); err != nil {
		return nil, err
	}

	// It reports the update expression before the condition.
	if err := validateWriteExpressions(input.ExpressionAttributeNames, input.ExpressionAttributeValues,
		interpreter.LabeledExpression{
			Label: "UpdateExpression", Expression: input.UpdateExpression,
			// The text of a native updater is not DynamoDB syntax.
			SkipSyntax: t.nativeHasUpdater(input.UpdateExpression),
			Empty:      input.EmptyExpressions.Has(types.UpdateExpr),
		},
		t.conditionExpression(input.ConditionExpression),
	); err != nil {
		return nil, err
	}

	// DynamoDB Local reports, after the expressions' own problems: a name or a value no expression
	// uses, a nested key path of the condition, a target on the table's key, then a nested
	// key path of the update (#243, #322).
	expressions := []string{input.UpdateExpression, derefString(input.ConditionExpression)}
	if err := validateUnusedPlaceholders(input.ExpressionAttributeNames, input.ExpressionAttributeValues, expressions, expressions); err != nil {
		return nil, err
	}

	if err := t.validateNestedKeyPathsInCondition(input.ExpressionAttributeNames, input.ConditionExpression); err != nil {
		return nil, err
	}

	// A parse error leaves no paths: the interpreter reports it later.
	writtenPaths := interpreter.UpdateTargetPaths(input.UpdateExpression, input.ExpressionAttributeNames)

	if !t.KeySchema.Secondary {
		if err := language.ValidatePathsDoNotTargetPrimaryKey(
			writtenPaths,
			t.KeySchema.hashName(),
			t.KeySchema.rangeName(),
		); err != nil {
			// Inside a transaction it is the ValidationError cancellation reason of the item.
			return nil, cancellingError{
				inner: types.NewError("ValidationException", err.Error(), nil),
				code:  CancellationReasonCodeValidationError,
			}
		}
	}

	if err := t.validateNestedKeyPathsInUpdate(input.ExpressionAttributeNames, input.UpdateExpression); err != nil {
		return nil, err
	}

	// update primary index
	item, ok := t.Data[key]
	if !ok {
		// it allow the use of attribute_exists to check if the item exists
		item = map[string]*types.Item{}
	}

	// support conditional writes
	if input.ConditionExpression != nil {
		query := QueryInput{
			Index:                     PrimaryIndexName,
			ExpressionAttributeValues: input.ExpressionAttributeValues,
			Limit:                     1,
			ConditionExpression:       input.ConditionExpression,
			Aliases:                   input.ExpressionAttributeNames,
		}

		_, matched, merr := t.matchKey(query, item)
		if merr != nil {
			return nil, types.NewError("ValidationException", merr.Error(), nil)
		}

		if !matched {
			return nil, t.conditionalCheckFailed(input.ConditionExpression, input.ReturnValuesOnConditionCheckFailure, item)
		}
	}

	if !ok {
		// types creates a new item when the item does not exists
		item = copyItem(input.Key)
		canonicalizeTopLevelNumbers(item)
	}

	// An item the update creates has no old item to return.
	oldItem := map[string]*types.Item{}
	if ok {
		oldItem = deepCopyItemMap(item)
	}

	// the update changes the stored item itself
	t.recordUndo(key, true)

	// An update with no UpdateExpression changes nothing: it creates the item with its key or
	// leaves the stored one as it is (#438). A sent empty expression was rejected before.
	var err error
	if input.UpdateExpression != "" {
		err = t.interpreterUpdate(interpreter.UpdateInput{
			TableName:  t.Name,
			Expression: input.UpdateExpression,
			Item:       item,
			Attributes: input.ExpressionAttributeValues,
			Aliases:    input.ExpressionAttributeNames,
		})
	}

	// The size of the result comes after the update has run, and before its index keys (#320).
	if err == nil {
		err = validateUpdatedItemSize(item)
	}

	// a literal attribute name of the expression is stored as written (#344)
	if err == nil {
		err = validateUpdatedNameLengths(interpreter.UpdateStoredTargetPaths(input.UpdateExpression, input.ExpressionAttributeNames))
	}

	if err == nil {
		err = t.validateUpdatedIndexKeys(item)
		if err != nil {
			if leftOut := t.leftOutKeyError(oldItem, item); leftOut != nil {
				err = leftOut
			}
		}
	}

	// Every index key is computed before anything is written, so an index that rejects the
	// item leaves the table and the indexes as they were.
	var indexKeys map[string]string
	if err == nil {
		indexKeys, err = t.indexKeysOf(item)
	}

	if err != nil {
		if ok {
			// the update ran on the stored item: put it back as it was
			clear(item)
			maps.Copy(item, oldItem)
		}

		return nil, validationFailure(err)
	}

	t.writeItem(key, item, indexKeys)

	// the attributes returned are built from the stored item as copies
	return buildUpdateItemReturnAttributes(input.ReturnValues, writtenPaths, oldItem, item), nil
}

// Delete deletes an item in the table based on the input
func (t *Table) Delete(input *types.DeleteItemInput) (map[string]*types.Item, error) { //nolint:gocognit,gocyclo // conditional delete, key resolution, index cleanup
	if err := validateWriteEnums(DeleteItemOperation, input.ReturnValues, input.ReturnValuesOnConditionCheckFailure, input.ReturnConsumedCapacity); err != nil {
		return nil, err
	}

	aliases := deleteAliases(input.ExpressionAttributeNames)

	// DeleteItem reports names or values with no condition to use them, then the legacy parameters
	// (#156, #447), then the key, and then the keys of the placeholders (#243).
	if err := validateMapsNeedExpression(types.EmptyOf(input.ConditionExpression, types.ConditionExpr), aliases, input.ExpressionAttributeValues, derefString(input.ConditionExpression)); err != nil {
		return nil, err
	}

	if err := validateWriteLegacyParameters(input.Legacy, "", false, input.ConditionExpression); err != nil {
		return nil, err
	}

	key, keyErr := t.CheckedKeyOf(input.Key)
	if keyErr != nil {
		return nil, keyErr
	}

	if err := validatePlaceholderKeys(aliases, input.ExpressionAttributeValues); err != nil {
		return nil, err
	}

	if err := validateExpressionValues(input.ExpressionAttributeValues); err != nil {
		return nil, err
	}

	if err := ValidateExpressionNames(aliases); err != nil {
		return nil, err
	}

	if err := validateExpressionAttributesSize(aliases, input.ExpressionAttributeValues); err != nil {
		return nil, err
	}

	if err := t.validateConditionExpression(aliases, input.ExpressionAttributeValues, input.ConditionExpression); err != nil {
		return nil, err
	}

	if err := validateUnusedPlaceholders(aliases, input.ExpressionAttributeValues, []string{derefString(input.ConditionExpression)}, []string{derefString(input.ConditionExpression)}); err != nil {
		return nil, err
	}

	if err := t.validateNestedKeyPathsInCondition(aliases, input.ConditionExpression); err != nil {
		return nil, err
	}

	item, ok := t.Data[key]

	existingForCond := item
	if !ok {
		existingForCond = map[string]*types.Item{}
	}

	if input.ConditionExpression != nil && *input.ConditionExpression != "" {
		_, matched, merr := t.matchKey(QueryInput{
			Index:                     PrimaryIndexName,
			ExpressionAttributeValues: input.ExpressionAttributeValues,
			Aliases:                   aliases,
			Limit:                     1,
			ConditionExpression:       input.ConditionExpression,
		}, existingForCond)
		if merr != nil {
			return nil, types.NewError("ValidationException", merr.Error(), nil)
		}

		if !matched {
			return nil, t.conditionalCheckFailed(input.ConditionExpression, input.ReturnValuesOnConditionCheckFailure, item)
		}
	}

	if !ok {
		return nil, nil
	}

	item = copyItem(item)

	t.removeItem(key)

	return deleteReturnAttributes(input.ReturnValues, item), nil
}

// removeItem removes the item stored under key, which exists, from the data, the sorted keys and
// every index.
func (t *Table) removeItem(key string) {
	t.recordUndo(key, false)
	delete(t.Data, key)

	pos := sort.SearchStrings(t.SortedKeys, key)
	if pos == len(t.SortedKeys) {
		return
	}

	copy(t.SortedKeys[pos:], t.SortedKeys[pos+1:])
	t.SortedKeys[len(t.SortedKeys)-1] = ""
	t.SortedKeys = t.SortedKeys[:len(t.SortedKeys)-1]

	for _, index := range t.Indexes {
		index.delete(key)
	}
}

// PutValidated writes the Put of a batch write whose requests ValidateBatchWrite accepted (D8):
// it stores what Put stores, a copy of the item in canonical form with its index keys, without
// the checks validatedPutKey has made. Do not call it for an item that has not passed them.
func (t *Table) PutValidated(item map[string]*types.Item) error {
	key, err := t.primaryKeyOf(item)
	if err != nil {
		return err
	}

	stored := copyItem(item)
	canonicalizeTopLevelNumbers(stored)

	indexKeys, err := t.checkedIndexKeysOf(stored)
	if err != nil {
		return err
	}

	t.writeItem(key, stored, indexKeys)

	return nil
}

// DeleteValidated removes the item under the key of a Delete of a batch write whose requests
// ValidateBatchWrite accepted (D8), as Delete does, without the checks CheckedKeyOf has made. A
// key with no item is not an error. Do not call it for a key that has not passed them.
func (t *Table) DeleteValidated(keyItem map[string]*types.Item) error {
	key, err := t.primaryKeyOf(keyItem)
	if err != nil {
		return err
	}

	if _, ok := t.Data[key]; ok {
		t.removeItem(key)
	}

	return nil
}

func deleteReturnAttributes(rv *string, old map[string]*types.Item) map[string]*types.Item {
	if rv == nil || *rv != "ALL_OLD" {
		return nil
	}

	return old
}

// Description returns the description of a table
func (t *Table) Description(name string) *types.TableDescription {
	gsi, lsi := t.IndexesDescription()

	// minidyn tables are always ready.
	return &types.TableDescription{
		TableName:                 name,
		TableStatus:               "ACTIVE",
		AttributeDefinitions:      t.attributeDefinitionsDescription(),
		BillingModeSummary:        t.billingModeSummary(),
		ProvisionedThroughput:     t.provisionedThroughputDescription(),
		DeletionProtectionEnabled: new(t.deletionProtected),
		OnDemandThroughput:        t.onDemandThroughputDescription(),
		ItemCount:                 int64(len(t.SortedKeys)),
		KeySchema:                 t.KeySchema.describe(),
		GlobalSecondaryIndexes:    gsi,
		LocalSecondaryIndexes:     lsi,
	}
}

func (t *Table) isOnDemand() bool {
	return types.StringValue(t.BillingMode) == billingPayPerRequest
}

// attributeDefinitionsDescription lists the attributes used by the key schemas of the table
// and its indexes, and the ones the last index change declared, as DynamoDB does: in the order of the CreateTable request, and by name once an
// index change has given DynamoDB Local its own order.
func (t *Table) attributeDefinitionsDescription() []types.AttributeDefinition {
	used := t.listedAttributes()
	names := make([]string, 0, len(used))

	for attrName := range used {
		names = append(names, attrName)
	}

	if t.attributeOrder != nil {
		listed := slices.DeleteFunc(slices.Clone(t.attributeOrder), func(name string) bool {
			_, ok := used[name]

			return !ok
		})

		// a used attribute the request order does not list follows it, by name
		sort.Strings(names)

		unlisted := slices.DeleteFunc(names, func(name string) bool { return slices.Contains(t.attributeOrder, name) })
		names = append(listed, unlisted...) //nolint:gocritic // listed is a clone
	} else {
		sort.Strings(names)
	}

	defs := make([]types.AttributeDefinition, 0, len(names))
	for _, attrName := range names {
		defs = append(defs, types.AttributeDefinition{
			AttributeName: new(attrName),
			AttributeType: new(t.AttributesDef[attrName]),
		})
	}

	return defs
}

// billingModeSummary is reported once the table has been on demand, as DynamoDB Local does.
func (t *Table) billingModeSummary() *types.BillingModeSummary {
	switch {
	case t.isOnDemand():
		return &types.BillingModeSummary{BillingMode: billingPayPerRequest}
	case t.wasPayPerRequest:
		return &types.BillingModeSummary{BillingMode: billingProvisioned}
	}

	return nil
}

func (t *Table) onDemandThroughputDescription() *types.OnDemandThroughput {
	if !t.isOnDemand() {
		return nil
	}

	return describeLimits(t.onDemandThroughput)
}

// provisionedThroughputDescription reports the requested capacity, or 0/0 for on-demand tables
// whatever capacity the request carried.
func (t *Table) provisionedThroughputDescription() *types.ProvisionedThroughput {
	if t.isOnDemand() || t.ProvisionedThroughput == nil {
		return &types.ProvisionedThroughput{}
	}

	throughput := *t.ProvisionedThroughput

	return &throughput
}

// IndexesDescription returns the description of the table indexes: the global ones, then the
// local ones, each kind sorted by index name (see listedIndexes for how this differs from Local).
func (t *Table) IndexesDescription() ([]types.GlobalSecondaryIndexDescription, []types.LocalSecondaryIndexDescription) {
	globals := t.listedIndexes(indexTypeGlobal)
	locals := t.listedIndexes(indexTypeLocal)
	gsi := make([]types.GlobalSecondaryIndexDescription, 0, len(globals))
	lsi := make([]types.LocalSecondaryIndexDescription, 0, len(locals))

	for _, l := range globals {
		gsi = append(gsi, t.globalIndexDescription(l.name, l.idx))
	}

	for _, l := range locals {
		lsi = append(lsi, types.LocalSecondaryIndexDescription{
			IndexName:  new(l.name),
			ItemCount:  l.idx.count(),
			KeySchema:  l.idx.keySchema.describe(),
			Projection: l.idx.projection,
		})
	}

	return gsi, lsi
}

func (t *Table) globalIndexDescription(indexName string, index *index) types.GlobalSecondaryIndexDescription {
	status := "ACTIVE"
	if t.IndexActivationDelay > 0 && time.Since(index.createdAt) < t.IndexActivationDelay {
		status = "CREATING"
	}

	return types.GlobalSecondaryIndexDescription{
		IndexName:             &indexName,
		ItemCount:             index.count(),
		KeySchema:             index.keySchema.describe(),
		Projection:            index.projection,
		IndexStatus:           &status,
		ProvisionedThroughput: index.provisionedThroughput,
	}
}

// ApplyIndexChanges applies the global secondary index changes in order and returns the
// description of the table as DynamoDB reports it in an UpdateTable response: created indexes
// carry their creation markers and deleted ones are still listed, as DELETING. On error the
// description of the table is still returned.
func (t *Table) ApplyIndexChanges(name string, changes []*types.GlobalSecondaryIndexUpdate) (*types.TableDescription, error) {
	return t.updateTable(name, &types.UpdateTableInput{GlobalSecondaryIndexUpdates: changes}, false)
}

// applyIndexChanges applies changes that validateIndexChanges accepted, registering the indexes
// buildCreatedIndexes built for them.
func (t *Table) applyIndexChanges(name string, changes []*types.GlobalSecondaryIndexUpdate, built map[string]*index) *types.TableDescription {
	var created, dropped []string

	for _, change := range changes {
		switch {
		case change.Create != nil:
			indexName := *change.Create.IndexName

			built[indexName].createdAt = time.Now()
			t.Indexes[indexName] = built[indexName]
			created = append(created, indexName)
		case change.Delete != nil:
			// an index being deleted is still listed in its place, as DELETING
			dropped = append(dropped, *change.Delete.IndexName)
		case change.Update != nil && change.Update.ProvisionedThroughput != nil && !t.isOnDemand():
			t.Indexes[*change.Update.IndexName].provisionedThroughput = new(*change.Update.ProvisionedThroughput)
		}
	}

	desc := t.Description(name)
	for i := range desc.GlobalSecondaryIndexes {
		indexName := *desc.GlobalSecondaryIndexes[i].IndexName

		if slices.Contains(created, indexName) {
			t.markIndexCreating(&desc.GlobalSecondaryIndexes[i])
		}

		if slices.Contains(dropped, indexName) {
			desc.GlobalSecondaryIndexes[i].IndexStatus = new("DELETING")
		}
	}

	if len(dropped) == 0 {
		return desc
	}

	for _, indexName := range dropped {
		delete(t.Indexes, indexName)
	}

	// the response still lists a deleted index, as DELETING, but no longer the attributes only it
	// used
	desc.AttributeDefinitions = t.attributeDefinitionsDescription()

	return desc
}

// markIndexCreating sets the fields DynamoDB reports for an index created by UpdateTable.
func (t *Table) markIndexCreating(g *types.GlobalSecondaryIndexDescription) {
	g.Backfilling = new(false)

	if t.isOnDemand() {
		g.OnDemandThroughput = &types.OnDemandThroughput{
			MaxReadRequestUnits:  new(noLimit),
			MaxWriteRequestUnits: new(noLimit),
		}
	}
}

// ValidateReturnValuesOnConditionCheckFailure accepts the modes DynamoDB defines
// for ReturnValuesOnConditionCheckFailure: empty, ALL_OLD and NONE.
//
// Put and Delete reach it through ValidateRequestEnums, ahead of the rest of the request (#463).
func ValidateReturnValuesOnConditionCheckFailure(rv *string) error {
	if rv == nil || isNoneOrAllOld(*rv) {
		return nil
	}

	msg := returnValuesOnConditionCheckFailureMessage(*rv, "returnValuesOnConditionCheckFailure")

	return types.NewError("ValidationException", msg, nil)
}

// ValidateTransactItemReturnValuesOnConditionCheckFailure validates the mode of the Put, Update,
// Delete or ConditionCheck (shape: "put", "update", "delete" or "conditionCheck") at position
// index of TransactWriteItems. DynamoDB Local accepts any value here; minidyn follows the API
// reference ("Valid Values: ALL_OLD | NONE") and rejects the whole request.
func ValidateTransactItemReturnValuesOnConditionCheckFailure(index int, shape string, rv *string) error {
	if rv == nil || isNoneOrAllOld(*rv) {
		return nil
	}

	path := fmt.Sprintf("transactItems.%d.member.%s.returnValuesOnConditionCheckFailure", index+1, shape)

	// DynamoDB's text already names the field and the 1-based item, so no detail is added.
	msg := returnValuesOnConditionCheckFailureMessage(*rv, path)

	return types.NewError("ValidationException", msg, nil)
}

func returnValuesOnConditionCheckFailureMessage(value, path string) string {
	return "1 validation error detected: " + returnValuesOnConditionCheckFailureConstraint(value, path)
}

func returnValuesOnConditionCheckFailureConstraint(value, path string) string {
	return fmt.Sprintf("Value '%s' at '%s' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]", shownEnum(value), path)
}

// ConditionalCheckFailed builds the error of a failed condition. With
// ReturnValuesOnConditionCheckFailure=ALL_OLD it carries the existing item, if there is one.
func ConditionalCheckFailed(mode *string, item map[string]*types.Item) *types.ConditionalCheckFailedException {
	checkErr := &types.ConditionalCheckFailedException{MessageText: ErrConditionalRequestFailed.Error()}

	if mode != nil && *mode == "ALL_OLD" && len(item) > 0 {
		checkErr.Item = deepCopyItemMap(item)
	}

	return checkErr
}
