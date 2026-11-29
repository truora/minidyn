package types

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ValidateItemAttributeValue walks an attribute value, including nested List (L) and Map (M)
// entries, and returns the first problem DynamoDB rejects, in the order it meets them: an N or
// NS member that is not a number DynamoDB stores (see ValidateNumber), an empty String Set
// (SS), Number Set (NS) or Binary Set (BS), a set with duplicate members, or a nil element of
// an L or value of an M. Every problem is a *ValueError: its text is DynamoDB's, followed by minidyn detail.
// Callers typically wrap the result with NewError("ValidationException", msg, nil).
//
// A set is empty when its slice is non-nil and has no members: a nil slice is an attribute that
// is not a set. A nil av is valid at the top level. NS duplicates are detected by exact wire string equality
// of each element (e.g. "1" and "1.0" are not duplicates). SS uses the same string comparison
// as StringValue. BS duplicates use bytes.Equal (nil and empty slices compare equal).
func ValidateItemAttributeValue(av *Item) error {
	// Not "return validateValue(av)": a nil *ValueError would become a non-nil error.
	if ve := validateValue(av); ve != nil { //nolint:revive // if-return: typed nil
		return ve
	}

	return nil
}

// ValidateItemMap runs ValidateItemAttributeValue on every value in m, naming each attribute in
// the path of a number error. A nil value is rejected as DynamoDB rejects a null
// AttributeValue. Nil or empty maps are valid.
//
// When several attributes are invalid, the one reported is the one with the lowest name, so the
// answer does not depend on the order of the map. Which one DynamoDB Local reports among several
// invalid attributes of an item has not been verified: it is unstable for expression values (see
// ValidateExpressionAttributeValues), and the lowest name is minidyn's own choice.
func ValidateItemMap(m map[string]*Item) error {
	return validateEntries(m, nil, func(_ string, ve *ValueError) error { return ve })
}

// ValidateExpressionAttributeValues is ValidateItemMap for the values of an expression. A
// problem is worded the way DynamoDB Local words it for a placeholder:
// "ExpressionAttributeValues contains invalid value: <text> for key :v". A placeholder that is
// itself null has no attribute to name, so its text is the bare one.
//
// The values are checked in a fixed order: first the keys first lists that m holds, then the
// others by name, so the one reported does not depend on the order of the map. first is called
// only when a value is invalid, so a valid request does not pay for the list; it may be nil.
func ValidateExpressionAttributeValues(m map[string]*Item, first func() []string) error {
	return validateEntries(m, first, func(key string, ve *ValueError) error {
		return &expressionValueError{value: ve, key: key}
	})
}

// validateEntries validates the values of m and returns what wrap makes of the first problem: the
// one of the first key of first() that has one, else the one of the lowest name among the others,
// so the one reported does not depend on the order of the map. first is called only when there is
// a problem.
func validateEntries(m map[string]*Item, first func() []string, wrap func(name string, ve *ValueError) error) error {
	var (
		failed  string
		failure *ValueError
	)

	for name, v := range m {
		if failure != nil && name > failed {
			continue
		}

		if ve := entryError(name, v); ve != nil {
			failed, failure = name, ve
		}
	}

	if failure == nil {
		return nil
	}

	if first != nil {
		for _, name := range first() {
			if v, ok := m[name]; ok {
				if ve := entryError(name, v); ve != nil {
					return wrap(name, ve)
				}
			}
		}
	}

	return wrap(failed, failure)
}

// entryError is the problem with the value of one entry of a map, nil when there is none.
func entryError(name string, v *Item) *ValueError {
	if v == nil {
		return &ValueError{kind: kindNullValue, attribute: name, top: true}
	}

	ve := validateValue(v)
	if ve != nil {
		ve.prependKey(name)
	}

	return ve
}

type valueErrorKind int

const (
	kindNumber valueErrorKind = iota
	kindDuplicate
	kindNullValue
	kindNullElement
	kindEmptySet
)

// Local's texts for an empty set, the double space of the first two included (#294).
const (
	emptyStringSetText = "One or more parameter values were invalid: An string set  may not be empty"
	emptyNumberSetText = "One or more parameter values were invalid: An number set  may not be empty"
	emptyBinarySetText = "One or more parameter values were invalid: Binary sets should not be empty"
)

// nullAttributeValueText is DynamoDB's text for an attribute value that is JSON null. A Go
// caller of the aws-v2 client sends the same shape as a nil AttributeValue (#268).
const nullAttributeValueText = "The supplied Item contains a null AttributeValue"

// ValueError is a problem DynamoDB finds in an attribute value: a number it cannot store, a
// set with a duplicate member, an empty set, or a null. Its text is DynamoDB's followed by
// minidyn detail, and a number error unwraps to the number error (ErrInvalidNumber, ErrNumberOverflow, ...).
type ValueError struct {
	kind valueErrorKind
	// cause is DynamoDB's text of a number, duplicate or empty-set error.
	cause error
	// path locates a number or empty-set error, built on the way out of the walk, only when
	// there is one.
	path   string
	number string
	// attribute is the name of a null value of a map; top is set when it is a value of the
	// map being validated rather than one nested in it.
	attribute string
	top       bool
	// index is the position of a null element of a list.
	index int
	// numberSet and binarySet mark the duplicate of a Number or Binary Set, which Local words
	// differently for the value of an expression.
	numberSet, binarySet bool
}

// message is DynamoDB's text.
func (e *ValueError) message() string {
	switch e.kind {
	case kindNullValue:
		return nullAttributeValueText + ": " + e.attribute + " is null"
	case kindNullElement:
		return nullAttributeValueText
	default:
		return e.cause.Error()
	}
}

// detail is what minidyn adds to the text.
func (e *ValueError) detail() string {
	switch e.kind {
	case kindEmptySet:
		if e.path == "" {
			return ""
		}

		return Detail("path", e.path)
	case kindNumber:
		if e.path == "" {
			return Detail("number", e.number)
		}

		return Detail("path", e.path, "number", e.number)
	case kindNullValue:
		return Detail("attribute", e.attribute)
	case kindNullElement:
		return Detail("reason", "list element "+strconv.Itoa(e.index)+" is nil")
	default:
		return ""
	}
}

func (e *ValueError) Error() string { return e.message() + e.detail() }

func (e *ValueError) Unwrap() error { return e.cause }

// prependKey and prependIndex place the entry the error was found under at the start of its path.
func (e *ValueError) prependKey(key string) { e.path = key + pathSeparator(e.path) + e.path }

func (e *ValueError) prependIndex(i int) {
	e.path = "[" + strconv.Itoa(i) + "]" + pathSeparator(e.path) + e.path
}

func pathSeparator(path string) string {
	if path == "" || path[0] == '[' {
		return ""
	}

	return "."
}

// expressionValueError is a ValueError of the value bound to an expression placeholder.
type expressionValueError struct {
	value *ValueError
	key   string
}

func (e *expressionValueError) Error() string {
	text := e.value.message()

	switch {
	case e.value.kind == kindNullValue && e.value.top:
		text = nullAttributeValueText
	case e.value.kind == kindDuplicate && e.value.numberSet:
		text = "Input collection contains duplicates"
	case e.value.kind == kindDuplicate && e.value.binarySet:
		text = "One or more parameter values were invalid: Input collection of type BS contains duplicates."
	case e.value.kind == kindDuplicate:
		text = strings.TrimSuffix(text, ".")
	}

	return "ExpressionAttributeValues contains invalid value: " + text + " for key " + e.key + e.value.detail()
}

func (e *expressionValueError) Unwrap() error { return e.value }

func checkNumber(s string) *ValueError {
	if err := ValidateNumber(s); err != nil {
		return &ValueError{kind: kindNumber, cause: err, number: s}
	}

	return nil
}

func validateValue(av *Item) *ValueError {
	if av == nil {
		return nil
	}

	if av.N != nil {
		if ve := checkNumber(*av.N); ve != nil {
			return ve
		}
	}

	if ve := validateStringSet(av.SS); ve != nil {
		return ve
	}

	if ve := validateNumberSet(av.NS); ve != nil {
		return ve
	}

	if ve := validateBinarySet(av.BS); ve != nil {
		return ve
	}

	return validateNested(av)
}

// validateNested walks the elements of an L and the values of an M. It builds no path: an error
// gets it as it leaves each level.
func validateNested(av *Item) *ValueError {
	for i, elem := range av.L {
		if elem == nil {
			return &ValueError{kind: kindNullElement, index: i}
		}

		if ve := validateValue(elem); ve != nil {
			ve.prependIndex(i)

			return ve
		}
	}

	for k, v := range av.M {
		if v == nil {
			return &ValueError{kind: kindNullValue, attribute: k}
		}

		if ve := validateValue(v); ve != nil {
			ve.prependKey(k)

			return ve
		}
	}

	return nil
}

func duplicateCollectionError(displayParts []string) *ValueError {
	inner := strings.Join(displayParts, ", ")

	// Wording matches DynamoDB ValidationException; linters prefer generic Go error style.
	//nolint:revive,staticcheck // error-strings / ST1005 — message aligned with AWS.
	return &ValueError{kind: kindDuplicate, cause: fmt.Errorf("One or more parameter values were invalid: Input collection [%s] contains duplicates.", inner)}
}

// emptySetError is the error of a set that has no members.
func emptySetError(text string) *ValueError {
	return &ValueError{kind: kindEmptySet, cause: errors.New(text)}
}

func validateStringSet(ss []*string) *ValueError {
	if ss != nil && len(ss) == 0 {
		return emptySetError(emptyStringSetText)
	}

	if len(ss) < 2 {
		return nil
	}

	parts := make([]string, len(ss))
	for i, p := range ss {
		parts[i] = StringValue(p)
	}

	seen := make(map[string]struct{}, len(parts))
	for _, v := range parts {
		if _, ok := seen[v]; ok {
			return duplicateCollectionError(parts)
		}

		seen[v] = struct{}{}
	}

	return nil
}

// validateNumberSet checks the members in order, as DynamoDB does: each must be a number, and
// the first repeated one is the duplicate. Duplicates follow the exact string sent for each N.
func validateNumberSet(ns []*string) *ValueError {
	if ns != nil && len(ns) == 0 {
		return emptySetError(emptyNumberSetText)
	}

	seen := make(map[string]struct{}, len(ns))

	for _, p := range ns {
		v := StringValue(p)

		if ve := checkNumber(v); ve != nil {
			return ve
		}

		if _, ok := seen[v]; ok {
			parts := make([]string, len(ns))
			for i, q := range ns {
				parts[i] = StringValue(q)
			}

			ve := duplicateCollectionError(parts)
			ve.numberSet = true

			return ve
		}

		seen[v] = struct{}{}
	}

	return nil
}

func validateBinarySet(bs [][]byte) *ValueError {
	if bs != nil && len(bs) == 0 {
		return emptySetError(emptyBinarySetText)
	}

	if len(bs) < 2 {
		return nil
	}

	parts := make([]string, len(bs))
	for i, b := range bs {
		parts[i] = base64.StdEncoding.EncodeToString(b)
	}

	for i := range bs {
		for j := i + 1; j < len(bs); j++ {
			if bytes.Equal(bs[i], bs[j]) {
				ve := duplicateCollectionError(parts)
				ve.binarySet = true

				return ve
			}
		}
	}

	return nil
}
