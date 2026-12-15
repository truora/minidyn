package core

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"

	"github.com/truora/minidyn/types"
)

var (
	// revive:disable-next-line
	errMissingField = errors.New("One of the required keys was not given a value") //nolint:stylecheck,staticcheck,ST1005 // consistent with AWS SDK errors

	// ErrConditionalRequestFailed when the conditional write is not meet
	ErrConditionalRequestFailed = errors.New("The conditional request failed") //nolint:stylecheck,staticcheck,ST1005 // consistent with AWS SDK errors

	// ErrInvalidAtrributeValue when the attributte value is invalid
	ErrInvalidAtrributeValue = errors.New("Invalid attribute value type") //nolint:stylecheck,staticcheck,ST1005 // consistent with AWS SDK errors

	// ErrInvalidNumber when an N value is not a number DynamoDB can read (DynamoDB Local's text).
	ErrInvalidNumber = types.ErrInvalidNumber

	// ErrNumberOverflow when an N value's magnitude is above 9.99...E+125.
	ErrNumberOverflow = types.ErrNumberOverflow

	// ErrNumberUnderflow when an N value's magnitude is below 1E-130 and not zero.
	ErrNumberUnderflow = types.ErrNumberUnderflow

	// ErrKeyTypeMismatch when a primary key attribute has a different type than
	// the one declared in the table's attribute definitions. Real DynamoDB
	// writes "Type mismatch for key id expected: S actual: N", but DynamoDB Local
	// stops after "Type mismatch for key", so minidyn's detail goes after " | ".
	ErrKeyTypeMismatch = errors.New("One or more parameter values were invalid: Type mismatch for key") //nolint:stylecheck,staticcheck,ST1005 // consistent with AWS SDK errors

	// ErrIndexKeyTypeMismatch when an index key attribute holds an S, N or B value of another
	// type than the index declares. DynamoDB Local stops after "Type mismatch for Index Key"
	// (real DynamoDB adds the attribute, the types and the index), so minidyn's detail goes
	// after " | ". Any other type of value (NULL, BOOL, L, M, the sets) is
	// ErrInvalidAtrributeValue.
	ErrIndexKeyTypeMismatch = errors.New("One or more parameter values were invalid: Type mismatch for Index Key") //nolint:stylecheck,staticcheck,ST1005 // consistent with AWS SDK errors
)

const (
	// PrimaryIndexName default primary index name
	PrimaryIndexName = ""
)

func copyItem(item map[string]*types.Item) map[string]*types.Item {
	copy := map[string]*types.Item{}
	maps.Copy(copy, item)

	return copy
}

func cloneBoolPtr(b *bool) *bool {
	if b == nil {
		return nil
	}

	v := *b

	return &v
}

func cloneStringPtr(s *string) *string {
	if s == nil {
		return nil
	}

	v := *s

	return &v
}

func deepCopyStringPtrSlice(src []*string) []*string {
	if len(src) == 0 {
		return nil
	}

	out := make([]*string, len(src))

	for i, s := range src {
		out[i] = cloneStringPtr(s)
	}

	return out
}

func deepCopyByteSliceSlice(src [][]byte) [][]byte {
	if len(src) == 0 {
		return nil
	}

	out := make([][]byte, len(src))

	for i, b := range src {
		out[i] = bytes.Clone(b)
	}

	return out
}

// deepCopyTypesItem returns a deep copy of a DynamoDB attribute value tree.
func deepCopyTypesItem(it *types.Item) *types.Item {
	if it == nil {
		return nil
	}

	out := &types.Item{
		BOOL: cloneBoolPtr(it.BOOL),
		NULL: cloneBoolPtr(it.NULL),
		S:    cloneStringPtr(it.S),
		N:    cloneStringPtr(it.N),
	}

	if it.B != nil {
		out.B = bytes.Clone(it.B)
	}

	out.BS = deepCopyByteSliceSlice(it.BS)
	out.SS = deepCopyStringPtrSlice(it.SS)
	out.NS = deepCopyStringPtrSlice(it.NS)

	if it.L != nil {
		out.L = make([]*types.Item, len(it.L))

		for i, e := range it.L {
			out.L[i] = deepCopyTypesItem(e)
		}
	}

	out.M = deepCopyItemMap(it.M)

	return out
}

// deepCopyItemMap returns a deep copy of an item attribute map.
func deepCopyItemMap(m map[string]*types.Item) map[string]*types.Item {
	if m == nil {
		return nil
	}

	out := make(map[string]*types.Item, len(m))

	for k, v := range m {
		out[k] = deepCopyTypesItem(v)
	}

	return out
}

func mapSliceType(t reflect.Type) string {
	e := t.Elem()

	if e.Kind() == reflect.Uint8 {
		return "B"
	}

	return "L"
}

func mapToDynamoDBType(v any) string {
	t := reflect.TypeOf(v)
	if t == nil {
		return "NULL"
	}

	switch k := t.Kind(); {
	case k == reflect.String:
		return "S"
	case k == reflect.Bool:
		return "BOOL"
	case (k >= reflect.Int && k <= reflect.Float64):
		return "N"
	case (k == reflect.Map || k == reflect.Struct):
		return "M"
	case k == reflect.Slice:
		return mapSliceType(t)
	}

	return ""
}

func getItemValue(item map[string]*types.Item, field, typ string) (any, error) {
	val, ok := item[field]
	if !ok {
		return nil, fmt.Errorf("%w%s", errMissingField, types.Detail("field", field))
	}

	goVal, ok := getGoValue(val, typ)
	if !ok {
		// revive:disable-next-line
		return nil, fmt.Errorf("%w%s", ErrInvalidAtrributeValue, types.Detail("field", field))
	}

	return goVal, nil
}

func getGoValue(val *types.Item, typ string) (any, bool) {
	if val == nil {
		return nil, false
	}

	switch typ {
	case "S":
		return types.StringValue(val.S), val.S != nil
	case "BOOL":
		return val.BOOL, val.BOOL != nil
	case "N":
		return types.StringValue(val.N), val.N != nil
	}

	return getGoComplexValue(val, typ)
}

func getGoComplexValue(val *types.Item, typ string) (any, bool) {
	switch typ {
	case "B":
		return val.B, val.B != nil
	case "L":
		return val.L, val.L != nil
	case "M":
		return val.M, val.M != nil
	case "BS":
		return val.BS, val.BS != nil
	case "SS":
		return val.SS, val.SS != nil
	case "NS":
		return val.NS, val.NS != nil
	}

	return nil, false
}

// canonicalizeTopLevelNumbers rewrites, in item, each top-level number and number set whose text
// is not the form DynamoDB stores (1.0 is 1, 007 is 7), as DynamoDB and DynamoDB Local do on a
// write. A changed attribute is a new value: item is a copy whose values may be the request's.
// Numbers in lists and maps keep the text they were sent with, as in DynamoDB Local.
func canonicalizeTopLevelNumbers(item map[string]*types.Item) {
	for name, value := range item {
		switch {
		case value == nil:
		case value.N != nil:
			if text, ok := types.NormalizeNumber(*value.N); ok && text != *value.N {
				item[name] = &types.Item{N: new(text)}
			}
		case value.NS != nil:
			if ns, changed := canonicalNumberSet(value.NS); changed {
				item[name] = &types.Item{NS: ns}
			}
		}
	}
}

// canonicalNumberSet is ns with each member in canonical form, and whether any changed. ns is
// returned as it is when none did.
func canonicalNumberSet(ns []*string) ([]*string, bool) {
	var out []*string

	for i, member := range ns {
		if member == nil {
			continue
		}

		text, ok := types.NormalizeNumber(*member)
		if !ok || text == *member {
			continue
		}

		if out == nil {
			out = slices.Clone(ns)
		}

		out[i] = new(text)
	}

	if out == nil {
		return ns, false
	}

	return out, true
}
