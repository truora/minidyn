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
// contain exactly the hash key and, when applicable, the range key attribute names.
func (ks keySchema) validatePrimaryKeyMap(key map[string]*types.Item) error {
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

	if _, ok := key[ks.HashKey]; !ok {
		return fmt.Errorf("%w%s", errMissingField, types.Detail("missing", "hash key"))
	}

	if ks.RangeKey != "" {
		if _, ok := key[ks.RangeKey]; !ok {
			return fmt.Errorf("%w%s", errMissingField, types.Detail("missing", "range key"))
		}
	}

	if attr, kind := ks.emptyKeyAttr(key); attr != "" {
		return emptyKeyError(kind, PrimaryIndexName, attr)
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
			return nil, fmt.Errorf("%w%s", ErrKeyTypeMismatch,
				types.Detail("field", field, "expected", attrs[field], "actual", actual))
		}
	}

	return val, err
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

// emptyKeyAttr reports the first key attribute of ks (hash, then range) that is an empty
// value in item, with the kind of the value. attr is "" when there is none.
func (ks keySchema) emptyKeyAttr(item map[string]*types.Item) (attr, kind string) {
	for _, attr := range []string{ks.HashKey, ks.RangeKey} {
		if attr == "" {
			continue
		}

		if kind := emptyValueKind(item[attr]); kind != "" {
			return attr, kind
		}
	}

	return "", ""
}

// declaredEmptyKeyAttr is emptyKeyAttr for an item put: a value is empty only when it has the
// type attrs declares for its attribute, since one of another type is a type mismatch.
func (ks keySchema) declaredEmptyKeyAttr(attrs map[string]string, item map[string]*types.Item) (attr, kind string) {
	for _, attr := range []string{ks.HashKey, ks.RangeKey} {
		if attr == "" {
			continue
		}

		if kind := emptyValueKind(item[attr]); kind != "" && wrongTypeName(item[attr], attrs[attr]) == "" {
			return attr, kind
		}
	}

	return "", ""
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

// primaryTypeMismatch reports the first primary key attribute (hash, then range) of item whose
// type differs from the declared one. A missing attribute is left to GetKey.
func (ks keySchema) primaryTypeMismatch(attrs map[string]string, item map[string]*types.Item) error {
	for _, attr := range []string{ks.HashKey, ks.RangeKey} {
		if attr == "" {
			continue
		}

		if actual := wrongTypeName(item[attr], attrs[attr]); actual != "" {
			return fmt.Errorf("%w%s", ErrKeyTypeMismatch,
				types.Detail("field", attr, "expected", attrs[attr], "actual", actual))
		}
	}

	return nil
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
