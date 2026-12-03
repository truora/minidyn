package core

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/truora/minidyn/types"
)

// errInvalidKeyConditionCount matches DynamoDB ValidationException when the Key map
// does not contain exactly the expected number of attributes (hash + range if defined).
//
//nolint:stylecheck,staticcheck,ST1005 // AWS error message
var errInvalidKeyConditionCount = errors.New("The number of conditions on the keys is invalid")

type keySchema struct {
	HashKey   string
	RangeKey  string
	Secondary bool
}

// validatePrimaryKeyMap ensures Key-shaped maps (GetItem, DeleteItem, UpdateItem)
// contain exactly the hash key and, when applicable, the range key attribute names, then checks
// the values of the key attributes (see firstPrimaryKeyViolation). attrs holds the declared types.
func (ks keySchema) validatePrimaryKeyMap(attrs map[string]string, key map[string]*types.Item) error {
	if ks.Secondary {
		return nil
	}

	want := 1
	if ks.RangeKey != "" {
		want = 2
	}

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
		if missing == ks.RangeKey {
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

func itemTypeName(it *types.Item) string {
	switch {
	case it == nil:
		return ""
	case it.S != nil:
		return "S"
	case it.N != nil:
		return "N"
	case it.B != nil:
		return "B"
	case it.BOOL != nil:
		return "BOOL"
	case it.NULL != nil:
		return "NULL"
	case it.SS != nil:
		return "SS"
	case it.NS != nil:
		return "NS"
	case it.BS != nil:
		return "BS"
	case it.L != nil:
		return "L"
	case it.M != nil:
		return "M"
	}

	return ""
}

// encodeHashKey returns the encoded hash key of item: the prefix shared by every key of its
// partition.
func (ks keySchema) encodeHashKey(attrs map[string]string, item map[string]*types.Item) ([]byte, error) {
	val, err := ks.keyAttrValue(attrs, item, ks.HashKey)
	if err != nil {
		return nil, err
	}

	return appendKeyPart(make([]byte, 0, 32), ks.HashKey, attrs[ks.HashKey], val)
}

// getKeyValue returns the encoded key of item (see key_encoding.go): the hash key part,
// followed by the range key part when the schema has one.
func (ks keySchema) getKeyValue(attrs map[string]string, item map[string]*types.Item) (string, error) {
	key, err := ks.encodeHashKey(attrs, item)
	if err != nil {
		return "", err
	}

	if ks.RangeKey != "" {
		val, verr := ks.keyAttrValue(attrs, item, ks.RangeKey)
		if verr != nil {
			return "", verr
		}

		key, err = appendKeyPart(key, ks.RangeKey, attrs[ks.RangeKey], val)
		if err != nil {
			return "", err
		}
	}

	return string(key), nil
}

func (ks *keySchema) describe() []types.KeySchemaElement {
	desc := []types.KeySchemaElement{}

	keySchemaElement := types.KeySchemaElement{
		AttributeName: ks.HashKey,
		KeyType:       "HASH",
	}
	desc = append(desc, keySchemaElement)

	if ks.RangeKey != "" {
		keySchemaElement := types.KeySchemaElement{
			AttributeName: ks.RangeKey,
			KeyType:       "RANGE",
		}
		desc = append(desc, keySchemaElement)
	}

	return desc
}

func (ks *keySchema) getKeyItem(item map[string]*types.Item) map[string]*types.Item {
	keyItem := map[string]*types.Item{}

	if v, ok := item[ks.HashKey]; ok {
		keyItem[ks.HashKey] = v
	}

	if v, ok := item[ks.RangeKey]; ok && ks.RangeKey != "" {
		keyItem[ks.RangeKey] = v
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
	// indexKeySizeText is Local's text for an index key attribute over its limit.
	indexKeySizeText = "One or more parameter values were invalid: Size limit exceeded"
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
	for _, attr := range []string{ks.HashKey, ks.RangeKey} {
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

		if size := keyBytes(value); size > keySizeLimit(attr == ks.HashKey) {
			return "", primaryKeySizeError(attr, size, keySizeLimit(attr == ks.HashKey))
		}
	}

	return "", nil
}

// indexKeyTypeError is the error for the index key attribute v, which holds a value of another
// type than want. DynamoDB words an S, N or B value as a type mismatch and any other type as an
// invalid attribute value.
func indexKeyTypeError(v indexKeyViolation, want string) error {
	cause := ErrInvalidAtrributeValue
	if isKeyType(v.actual) {
		cause = ErrIndexKeyTypeMismatch
	}

	return fmt.Errorf("%w%s", cause,
		types.Detail("index", v.index, "attribute", v.attr, "expected", want, "actual", v.actual))
}

// indexKeySizeError is the error for the index key attribute v, whose value is over the size limit.
func indexKeySizeError(v indexKeyViolation) error {
	return fmt.Errorf("%w%s", ErrIndexKeySize,
		types.Detail("index", v.index, "attribute", v.attr, "size", strconv.Itoa(v.size), "limit", strconv.Itoa(v.limit)))
}

// hasEmptyOrOversizedKey reports whether item has, in a key attribute of ks, an empty S or B
// value or a value of the declared type over the size limit: the violations DynamoDB leaves an
// item out of a new index for.
func (ks keySchema) hasEmptyOrOversizedKey(attrs map[string]string, item map[string]*types.Item) bool {
	for _, attr := range []string{ks.HashKey, ks.RangeKey} {
		if attr == "" {
			continue
		}

		value := item[attr]

		if emptyValueKind(value) != "" {
			return true
		}

		if wrongTypeName(value, attrs[attr]) == "" && keyBytes(value) > keySizeLimit(attr == ks.HashKey) {
			return true
		}
	}

	return false
}
