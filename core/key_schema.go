package core

import (
	"errors"
	"fmt"
	"iter"
	"strconv"

	"github.com/truora/minidyn/types"
)

// errInvalidKeyConditionCount matches DynamoDB ValidationException when the Key map
// does not contain exactly the expected number of attributes (hash + range if defined).
//
//nolint:stylecheck,staticcheck,ST1005 // AWS error message
var errInvalidKeyConditionCount = errors.New("The number of conditions on the keys is invalid")

// keySchema is the key attributes of the table or of one index, in schema order: the partition key
// attributes, at least one, then the sort key attributes, which may be none. The primary key of a
// table and every local index have one partition key attribute and at most one sort key attribute,
// and a global index up to four of each (#239).
type keySchema struct {
	Hash      []string
	Range     []string
	Secondary bool
}

// hashName is the partition key attribute of a primary key or of an index with a single one, and
// "" when there is none, so a zero-value schema can't panic. It means one attribute only where
// the schema has at most one: use Hash for a global index.
func (ks keySchema) hashName() string {
	if len(ks.Hash) == 0 {
		return ""
	}

	return ks.Hash[0]
}

// rangeName is hashName for the sort key attribute.
func (ks keySchema) rangeName() string {
	if len(ks.Range) == 0 {
		return ""
	}

	return ks.Range[0]
}

// attrs lists the key attributes in schema order: the partition key ones, then the sort key ones.
func (ks keySchema) attrs() iter.Seq[string] {
	return func(yield func(string) bool) {
		for _, attr := range ks.Hash {
			if !yield(attr) {
				return
			}
		}

		for _, attr := range ks.Range {
			if !yield(attr) {
				return
			}
		}
	}
}

// validatePrimaryKeyMap ensures Key-shaped maps (GetItem, DeleteItem, UpdateItem)
// contain exactly the hash key and, when applicable, the range key attribute names, then checks
// the values of the key attributes (see firstPrimaryKeyViolation). attrs holds the declared types.
func (ks keySchema) validatePrimaryKeyMap(attrs map[string]string, key map[string]*types.Item) error {
	if ks.Secondary {
		return nil
	}

	want := len(ks.Hash) + len(ks.Range)

	if len(key) != want {
		return fmt.Errorf("%w%s", errInvalidKeyConditionCount,
			types.Detail("expected keys", strconv.Itoa(want), "got keys", strconv.Itoa(len(key))))
	}

	// A key attribute is checked for being there as the walk reaches it: an oversized hash key is
	// reported before a range key that is missing.
	missing, err := ks.firstPrimaryKeyViolation(attrs, key)
	if err != nil {
		return err
	}

	if missing != "" {
		role := "hash key"
		if missing == ks.rangeName() {
			role = "range key"
		}

		return fmt.Errorf("%w%s", errMissingField, types.Detail("missing", role))
	}

	return nil
}

func (ks keySchema) GetKey(attrs map[string]string, item map[string]*types.Item) (string, error) {
	key, err := ks.getKeyValue(attrs, item)
	if ks.Secondary && errors.Is(err, errMissingField) {
		// secondary indexes are sparse
		err = nil
	}

	return key, err
}

// keyAttrValue reads a key attribute, reporting a DynamoDB-style type mismatch
// for primary keys whose value type differs from the declared one. See
// ErrKeyTypeMismatch for why the detail goes after " | ". Values with no
// recognizable type (nil or empty) keep the generic invalid attribute error.
func (ks keySchema) keyAttrValue(attrs map[string]string, item map[string]*types.Item, field string) (any, error) {
	val, err := getItemValue(item, field, attrs[field])
	if err != nil && !ks.Secondary && errors.Is(err, ErrInvalidAtrributeValue) && attrs[field] != "" {
		if actual := itemTypeName(item[field]); actual != "" {
			return nil, primaryKeyTypeError(field, attrs[field], actual)
		}
	}

	return val, err
}

// primaryKeyTypeError is the error for the table key attribute field, declared with type want,
// that holds a value of type actual. DynamoDB words an S, N or B value as a type mismatch and any
// other type (a set, a list, a map, a boolean, a null) as an invalid attribute value (#315), as it
// does for an index key (see indexKeyTypeError).
func primaryKeyTypeError(field, want, actual string) error {
	cause := ErrInvalidAtrributeValue
	if isKeyType(actual) {
		cause = ErrKeyTypeMismatch
	}

	return fmt.Errorf("%w%s", cause, types.Detail("field", field, "expected", want, "actual", actual))
}

func itemTypeName(it *types.Item) string { return it.TypeName() }

// encodeHashKey returns the encoded hash key of item: the prefix shared by every key of its
// partition.
func (ks keySchema) encodeHashKey(attrs map[string]string, item map[string]*types.Item) ([]byte, error) {
	return ks.appendKeyParts(make([]byte, 0, 32), attrs, item, ks.hashAttrs())
}

// noHashAttrs stands for the partition key of a schema that has none (a table that is not created
// yet): no item has an attribute with no name, so a key is missing.
var noHashAttrs = []string{""}

// hashAttrs is the partition key attributes, or noHashAttrs when there are none.
func (ks keySchema) hashAttrs() []string {
	if len(ks.Hash) == 0 {
		return noHashAttrs
	}

	return ks.Hash
}

// getKeyValue returns the encoded key of item (see key_encoding.go): the hash key attributes, in
// schema order, followed by the range key attributes. A key attribute the item lacks is
// errMissingField, so a global index leaves the item out (see GetKey).
func (ks keySchema) getKeyValue(attrs map[string]string, item map[string]*types.Item) (string, error) {
	// most keys fit the buffer, which stays on the stack: the key string is the one allocation
	var buf [64]byte

	key, err := ks.appendKeyParts(buf[:0], attrs, item, ks.hashAttrs())
	if err != nil {
		return "", err
	}

	key, err = ks.appendKeyParts(key, attrs, item, ks.Range)
	if err != nil {
		return "", err
	}

	return string(key), nil
}

// appendKeyParts appends to dst the encoding of each of the key attributes in names, in order:
// the whole hash part, the range part, or a leading run of the key (see Table.keyPrefix).
func (ks keySchema) appendKeyParts(dst []byte, attrs map[string]string, item map[string]*types.Item, names []string) ([]byte, error) {
	for _, name := range names {
		var err error

		dst, err = ks.appendKeyAttr(dst, attrs, item, name)
		if err != nil {
			return nil, err
		}
	}

	return dst, nil
}

// appendKeyAttr appends the encoding of the key attribute name of item: an S, N or B value of
// its declared type. Anything else is keyAttrValue's error. A key attribute can't be declared
// with another type (CreateTable rejects it), so a value that keyAttrValue accepts here is an
// invalid one too.
func (ks keySchema) appendKeyAttr(dst []byte, attrs map[string]string, item map[string]*types.Item, name string) ([]byte, error) {
	out, ok, err := appendKeyValue(dst, name, attrs[name], item[name])
	if ok {
		return out, err
	}

	if _, err := ks.keyAttrValue(attrs, item, name); err != nil {
		return nil, err
	}

	return nil, fmt.Errorf("%w%s", ErrInvalidAtrributeValue, types.Detail("field", name))
}

// describe is the key schema as DescribeTable lists it: one element per attribute, the HASH ones
// first, each part in the order the request gave it. It returns a fresh slice on every call:
// internal/sdkmap points the key names of the SDK description into it instead of copying them, so
// a caller that cached or shared the slice would let a response change it.
func (ks *keySchema) describe() []types.KeySchemaElement {
	desc := make([]types.KeySchemaElement, 0, len(ks.Hash)+len(ks.Range))

	for _, attr := range ks.Hash {
		desc = append(desc, types.KeySchemaElement{AttributeName: attr, KeyType: keyTypeHash})
	}

	for _, attr := range ks.Range {
		desc = append(desc, types.KeySchemaElement{AttributeName: attr, KeyType: keyTypeRange})
	}

	return desc
}

func (ks *keySchema) getKeyItem(item map[string]*types.Item) map[string]*types.Item {
	keyItem := map[string]*types.Item{}

	for attr := range ks.attrs() {
		if v, ok := item[attr]; ok {
			keyItem[attr] = v
		}
	}

	return keyItem
}

// DynamoDB rejects an empty S or B value wherever it is bound to a key attribute of the table
// or of an index. An empty value is fine in any other attribute.
const (
	emptyKeyValuePrefix = "One or more parameter values are not valid. "
	emptyKeyValueText   = "The AttributeValue for a key attribute cannot contain an empty %s value."
	secondaryKeyText    = "A value specified for a secondary index key is not supported. "
	updateIndexKeyText  = "The update expression attempted to update a secondary index key to a value that is not supported. "
)

// emptyValueKind names the kind of empty value DynamoDB reports for it: "string" for an empty
// S, "binary" for an empty B, and "" for any other value.
func emptyValueKind(it *types.Item) string {
	switch {
	case it == nil:
		return ""
	case it.S != nil && *it.S == "":
		return "string"
	case it.B != nil && len(it.B) == 0:
		return "binary"
	}

	return ""
}

// emptyKeyError is the error for an empty value in attribute attr of the table's primary key,
// or of index indexName when it is not "".
func emptyKeyError(kind, indexName, attr string) error {
	text := fmt.Sprintf(emptyKeyValueText, kind)

	if indexName == PrimaryIndexName {
		return errors.New(emptyKeyValuePrefix + text + " Key: " + attr)
	}

	return errors.New(emptyKeyValuePrefix + secondaryKeyText + text + " IndexName: " + indexName + ", IndexKey: " + attr)
}

// wrongTypeName is the type of it when it differs from the declared type want, and "" when it
// is the declared one, has no recognizable type or the attribute has no declared type.
func wrongTypeName(it *types.Item, want string) string {
	actual := itemTypeName(it)
	if actual == "" || want == "" || actual == want {
		return ""
	}

	return actual
}

// DynamoDB limits the value of a partition key to 2048 bytes and of a sort key to 1024, for the
// table and for every index (#274). An S counts its UTF-8 bytes and a B its raw bytes; an N is at
// most 38 digits, far from either limit.
const (
	maxHashKeyBytes  = 2048
	maxRangeKeyBytes = 1024

	// primaryKeySizeText is Local's text for a table key attribute over its limit. Both limits are
	// in it whichever attribute is over, and a value of exactly the limit is accepted.
	primaryKeySizeText = "Hash primary key values must be under 2048 bytes, and range primary key values must be under 1024 bytes"
	// indexKeySizeText starts the text for an index key attribute over its limit.
	indexKeySizeText = "One or more parameter values were invalid: Size limit exceeded"
	// The texts of an update of an item a new index left out, for a value over its limit and for
	// one of another type (#472).
	leftOutSizeText = "The update expression attempted to update the secondary index key beyond allowed size limits"
	leftOutTypeText = "The update expression attempted to update the secondary index key to unsupported type"
	// rangeKeyConditionSizeText is Local's text for a Query whose range key operand is over 1024
	// bytes, on the table or on an index.
	rangeKeyConditionSizeText = "One or more parameter values were invalid: Aggregated size of all range keys has exceeded the size limit of 1024 bytes"
)

var (
	// ErrPrimaryKeySize when a primary key attribute value is over its size limit. Inside a
	// transaction DynamoDB reports it as the ValidationError cancellation reason of the item.
	ErrPrimaryKeySize = errors.New(primaryKeySizeText) //nolint:stylecheck,staticcheck,ST1005 // consistent with AWS SDK errors

	// ErrIndexKeySize when an index key attribute value is over its size limit. Inside a
	// transaction it is an error of the whole request.
	ErrIndexKeySize = errors.New(indexKeySizeText) //nolint:stylecheck,staticcheck,ST1005 // consistent with AWS SDK errors
)

// keySizeLimit is the most bytes a key attribute value can have: hash for a partition key.
func keySizeLimit(hash bool) int {
	if hash {
		return maxHashKeyBytes
	}

	return maxRangeKeyBytes
}

// keyBytes is the size DynamoDB measures a key value by: the UTF-8 bytes of an S and the bytes
// of a B. It is 0 for any other value.
func keyBytes(it *types.Item) int {
	switch {
	case it == nil:
		return 0
	case it.S != nil:
		return len(*it.S)
	}

	return len(it.B)
}

func primaryKeySizeError(attr string, size, limit int) error {
	return fmt.Errorf("%w%s", ErrPrimaryKeySize,
		types.Detail("field", attr, "size", strconv.Itoa(size), "limit", strconv.Itoa(limit)))
}

// firstPrimaryKeyViolation walks the key attributes of key, the hash key then the range key, as
// DynamoDB Local does, and reports the first problem of an attribute: its type, an empty value,
// then its size. A value of another type than the table declares is a type mismatch, and an empty
// or oversized value is only one when it has the declared type. It reaches an attribute only
// when the ones before it are fine, so an oversized hash key comes before a range key that is
// empty, of another type or missing (#274).
//
// A missing attribute ends the walk: missing is its name, and the attributes after it are not
// looked at. The caller reports it where DynamoDB does, after the checks on the attributes that
// came before it. When the walk finds nothing, both are zero.
func (ks keySchema) firstPrimaryKeyViolation(attrs map[string]string, key map[string]*types.Item) (missing string, err error) {
	for _, attr := range []string{ks.hashName(), ks.rangeName()} {
		if attr == "" {
			continue
		}

		value, ok := key[attr]
		if !ok {
			return attr, nil
		}

		if actual := wrongTypeName(value, attrs[attr]); actual != "" {
			return "", primaryKeyTypeError(attr, attrs[attr], actual)
		}

		if kind := emptyValueKind(value); kind != "" {
			return "", emptyKeyError(kind, PrimaryIndexName, attr)
		}

		if size := keyBytes(value); size > keySizeLimit(attr == ks.hashName()) {
			return "", primaryKeySizeError(attr, size, keySizeLimit(attr == ks.hashName()))
		}
	}

	return "", nil
}

// indexKeyTypeError is the error for the index key attribute v, which holds a value of another
// type than want. DynamoDB words an S, N or B value as a type mismatch and any other type as an
// invalid attribute value.
func indexKeyTypeError(v indexKeyViolation, want string) error {
	detail := types.Detail("index", v.index, "attribute", v.attr, "expected", want, "actual", v.actual)
	if !isKeyType(v.actual) {
		return fmt.Errorf("%w%s", ErrInvalidAtrributeValue, detail)
	}

	return fmt.Errorf("%w %s Expected: %s Actual: %s IndexName: %s%s", ErrIndexKeyTypeMismatch, v.attr, want, v.actual, v.index, detail)
}

// indexKeySizeError is the error for the index key attribute v, whose value is over the size limit.
func indexKeySizeError(v indexKeyViolation) error {
	return fmt.Errorf("%w for Index Key %s Actual Size: %d bytes Max Size: %d bytes IndexName: %s%s", ErrIndexKeySize,
		v.attr, v.size, v.limit, v.index,
		types.Detail("index", v.index, "attribute", v.attr, "size", strconv.Itoa(v.size), "limit", strconv.Itoa(v.limit)))
}

// aggregateKeyTextFormat is Local's text for a part of an index key with several attributes whose
// values together are over the limit of the part: the partition key attributes together may take
// 2048 bytes, and the sort key attributes together 1024, each one also within its own limit.
const aggregateKeyTextFormat = "Aggregate size for %s key attributes %s of index %s has exceeded limit %d bytes, with actual size %d bytes"

// aggregateKeySize is the bytes the attributes of part take in item, when the part has several
// attributes, and 0 for a part with one, which only has the limit of its attribute. An S and a B
// count their bytes and an N its size as DynamoDB counts a number (types.NumberBytes), as Local does.
func aggregateKeySize(part keyPart, item map[string]*types.Item) int {
	if len(part.names) < 2 {
		return 0
	}

	size := 0

	for _, attr := range part.names {
		if v := item[attr]; v != nil && v.N != nil {
			size += int(types.NumberBytes(*v.N))

			continue
		}

		size += keyBytes(item[attr])
	}

	return size
}

// presentAttrs is the attributes of part that item has, in schema order: Local names only those
// in an aggregate size error, so an item that lacks one is told without it.
func presentAttrs(part keyPart, item map[string]*types.Item) []string {
	names := make([]string, 0, len(part.names))

	for _, attr := range part.names {
		if item[attr] != nil {
			names = append(names, attr)
		}
	}

	return names
}

// indexKeyError is an index key error whose text does not start with the text of its cause.
type indexKeyError struct {
	text  string
	cause error
}

func (e *indexKeyError) Error() string { return e.text }

func (e *indexKeyError) Unwrap() error { return e.cause }

// indexKeyAggregateError is the error for the part of the index key whose attributes, together,
// are over the limit of the part.
func indexKeyAggregateError(v indexKeyViolation) error {
	kind := "RANGE"
	if v.hash {
		kind = "HASH"
	}

	// It is an ErrIndexKeySize with Local's own text, which names the attributes.
	return &indexKeyError{cause: ErrIndexKeySize, text: fmt.Sprintf(aggregateKeyTextFormat, kind, v.attr, v.index, v.limit, v.size) +
		types.Detail("index", v.index, "attributes", v.attr, "size", strconv.Itoa(v.size), "limit", strconv.Itoa(v.limit))}
}

// hasEmptyOrOversizedKey reports whether item has, in a key attribute of ks, an empty S or B
// value or a value of the declared type over the size limit: the violations DynamoDB leaves an
// item out of a new index for. The attributes of a part together are not one: Local indexes an
// item over the aggregate limit, which only a put checks.
func (ks keySchema) hasEmptyOrOversizedKey(attrs map[string]string, item map[string]*types.Item) bool {
	for _, part := range ks.parts() {
		for _, attr := range part.names {
			value := item[attr]

			if emptyValueKind(value) != "" {
				return true
			}

			if wrongTypeName(value, attrs[attr]) == "" && keyBytes(value) > keySizeLimit(part.hash) {
				return true
			}
		}
	}

	return false
}

// keyPart is the key attributes of one kind, in schema order: the partition key ones when hash is
// true, the sort key ones otherwise.
type keyPart struct {
	names []string
	hash  bool
}

// parts is the hash part of the key, then the range part, for the loops that treat the attributes
// of a part alike. An array, so that a loop over it allocates nothing.
func (ks keySchema) parts() [2]keyPart {
	return [2]keyPart{{names: ks.Hash, hash: true}, {names: ks.Range}}
}
