package types

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// ValidateItemAttributeValue walks an attribute value, including nested List (L) and Map (M)
// entries, and returns the first problem DynamoDB rejects, in the order it meets them: an N or
// NS member that is not a number DynamoDB stores (see ValidateNumber), an empty String Set
// (SS), Number Set (NS) or Binary Set (BS), a set with duplicate members, a nil member of a
// String Set (after its duplicates) or of a Binary Set, or a nil element of an L or value of an
// M. A nil BS member comes first: DynamoDB Local fails on it as it reads the request, ahead of
// every other check, so it is found before the walk starts. A nil NS member is a member that is
// not a number. Every problem is a *ValueError: its text is DynamoDB's, followed by minidyn detail.
// Callers typically wrap the result with NewError("ValidationException", msg, nil).
//
// A set is empty when its slice is non-nil and has no members: a nil slice is an attribute that
// is not a set. NS members are compared by value, as DynamoDB does: "1", "1.0", "01" and "1E0"
// are one number, and so are "0" and "-0". SS uses the same string comparison as StringValue,
// and a null SS member is distinct from "" (two nulls are duplicates, a null and "" are not).
// A null BS member is rejected first, before any duplicate check, so a nil member never reaches
// it; BS duplicates use bytes.Equal, under which an empty member equals another empty one.
// The text of a duplicate is Local's, by the type of the set: an SS lists its members as sent
// (a null one as "null"), an NS and a BS do not.
func ValidateItemAttributeValue(av *Item) error {
	if ve := nilBinaryMember(av); ve != nil {
		return ve
	}

	// Not "return validateValue(av)": a nil *ValueError would become a non-nil error.
	if ve := validateValue(av); ve != nil { //nolint:revive // if-return: typed nil
		return ve
	}

	return nil
}

// ValidateNullBinarySetMembers returns the error of the null member of a Binary Set in the
// lowest-named value of m that has one, nested ones included, or nil. It is the pre-pass of
// ValidateItemMap, for a caller that walks the attributes one by one with ValidateItemEntry.
func ValidateNullBinarySetMembers(m map[string]*Item) error {
	if _, ve := lowestNilBinaryMember(m); ve != nil {
		return ve
	}

	return nil
}

// ValidateItemEntry is ValidateItemMap for the one-entry map name: v, without building the map.
func ValidateItemEntry(name string, v *Item) error {
	if v != nil {
		if ve := nilBinaryMember(v); ve != nil {
			ve.prependKey(name)

			return ve
		}
	}

	// a nil *ValueError must be a nil error, not an error holding nil
	ve := entryError(name, v)
	if ve == nil {
		return nil
	}

	return ve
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
	return validateEntries(m, nil, func(_ string, ve *ValueError) error {
		ve.markBesideNull(m)

		return ve
	})
}

// holdsNullSetMember reports whether any set in the values of m, nested ones included, has a null
// member. It walks m again, so it is for the error path only.
func holdsNullSetMember(m map[string]*Item) bool {
	for _, v := range m {
		if hasNullSetMember(v) {
			return true
		}
	}

	return false
}

func hasNullSetMember(av *Item) bool {
	if av == nil {
		return false
	}

	isNil := func(member *string) bool { return member == nil }

	if slices.ContainsFunc(av.SS, isNil) || slices.ContainsFunc(av.NS, isNil) ||
		slices.ContainsFunc(av.BS, func(member []byte) bool { return member == nil }) {
		return true
	}

	return slices.ContainsFunc(av.L, hasNullSetMember) || holdsNullSetMember(av.M)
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
		ve.markBesideNull(m)

		return &expressionValueError{value: ve, key: key}
	})
}

// validateEntries validates the values of m and returns what wrap makes of the first problem. A
// null member of a Binary Set comes before everything else (Local fails on it as it reads the
// request); among those, as among the other problems, the lowest name is reported. Then the
// problem is the one of the first key of first() that has one, else the one of the lowest name
// among the others, so the one reported does not depend on the order of the map. first is called
// only when there is a problem.
func validateEntries(m map[string]*Item, first func() []string, wrap func(name string, ve *ValueError) error) error {
	if name, ve := lowestNilBinaryMember(m); ve != nil {
		return wrap(name, ve)
	}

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

// lowestNilBinaryMember is the null Binary Set member of the lowest-named entry of m that has one.
func lowestNilBinaryMember(m map[string]*Item) (string, *ValueError) {
	var (
		lowest string
		found  *ValueError
	)

	for name, v := range m {
		if found != nil && name > lowest {
			continue
		}

		if ve := nilBinaryMember(v); ve != nil {
			ve.prependKey(name)
			lowest, found = name, ve
		}
	}

	return lowest, found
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
	kindNullSetMember
)

// Local's texts for an empty set, the double space of the first two included (#294).
const (
	emptyStringSetText = "One or more parameter values were invalid: An string set  may not be empty"
	emptyNumberSetText = "One or more parameter values were invalid: An number set  may not be empty"
	emptyBinarySetText = "One or more parameter values were invalid: Binary sets should not be empty"
)

// The texts for a null member of a set (#281, #472), as real DynamoDB answers them: DynamoDB Local
// answers an InternalFailure for a Binary Set and reads a null of a Number Set as a bad number.
const (
	nullStringSetMemberText = "One or more parameter values were invalid: An string set may not have a null string as a member"
	nullBinarySetMemberText = "One or more parameter values were invalid: Binary sets may not contain null or empty values"
	nullNumberSetMemberText = "One or more parameter values were invalid: Numeric sets may not contain null"
)

// invalidNumberText is real DynamoDB's text for text that is not a number, which follows it (#472).
const invalidNumberText = "The parameter cannot be converted to a numeric value: "

// NumberErrorText is DynamoDB's text for err, the error ValidateNumber returned for the N value s. A
// number whose exponent does not fit in 32 bits keeps DynamoDB Local's text: real DynamoDB answers an
// overflow for a positive one (record ItemHugeNumber), and what it answers for the others is not known.
func NumberErrorText(err error, s string) string {
	if errors.Is(err, ErrInvalidNumber) && !isNumberText(s) {
		return invalidNumberText + s
	}

	return err.Error()
}

// isNumberText reports whether s is written as a number, whatever its exponent.
func isNumberText(s string) bool {
	if s != "" && (s[0] == '-' || s[0] == '+') {
		s = s[1:]
	}

	if i := strings.IndexAny(s, "eE"); i >= 0 {
		exponent := s[i+1:]
		s = s[:i]

		if exponent != "" && (exponent[0] == '-' || exponent[0] == '+') {
			exponent = exponent[1:]
		}

		if exponent == "" || !onlyDigits(exponent) {
			return false
		}
	}

	digits := strings.Replace(s, ".", "", 1)

	return digits != "" && onlyDigits(digits)
}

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
	// index is the position of a null element of a list, or of a null member of a set, which
	// setType (SS, NS or BS) names.
	index   int
	setType string
	// besideNull is set when a set of the validated values has a null member.
	besideNull bool
}

// markBesideNull sets besideNull on a number error of the values m.
func (e *ValueError) markBesideNull(m map[string]*Item) {
	e.besideNull = e.kind == kindNumber && holdsNullSetMember(m)
}

// BesideNullSetMember reports whether a set of the values that were validated has a null member.
// Real DynamoDB then words a bad number as Local does its other problems of a value: with the
// ExpressionAttributeValues wrapper, and with no prefix on a standalone write (#472).
func (e *ValueError) BesideNullSetMember() bool { return e.besideNull }

// message is DynamoDB's text.
func (e *ValueError) message() string {
	switch e.kind {
	case kindNullValue:
		return nullAttributeValueText + ": " + e.attribute + " is null"
	case kindNullElement:
		return nullAttributeValueText
	case kindNumber:
		return NumberErrorText(e.cause, e.number)
	case kindNullSetMember:
		if e.setType == "NS" {
			return nullNumberSetMemberText
		}
	}

	return e.cause.Error()
}

// NumberError is the number error (ErrInvalidNumber, ErrNumberOverflow, ...) of a problem with a
// number, and nil for any other problem.
func (e *ValueError) NumberError() error {
	if e.kind != kindNumber {
		return nil
	}

	return e.cause
}

// NotANumber reports whether the problem is an N value that is no number at all, which real DynamoDB
// words its own way (#472). One that is a number with an exponent too long for 32 bits is not.
func (e *ValueError) NotANumber() bool {
	return errors.Is(e.NumberError(), ErrInvalidNumber) && !isNumberText(e.number)
}

// detail is what minidyn adds to the text.
func (e *ValueError) detail() string {
	switch e.kind {
	case kindEmptySet, kindDuplicate:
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
	case kindNullSetMember:
		reason := e.setType + " member " + strconv.Itoa(e.index) + " is nil"
		if e.path == "" {
			return Detail("reason", reason)
		}

		return Detail("path", e.path, "reason", reason)
	default:
		return ""
	}
}

func (e *ValueError) Error() string { return e.message() + e.detail() }

// LocalText is Error with DynamoDB Local's text of a number error in place of real DynamoDB's.
func (e *ValueError) LocalText() string {
	if e.kind != kindNumber {
		return e.Error()
	}

	return e.cause.Error() + e.detail()
}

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
	// Real DynamoDB names the number and not the key of one that is not a number (#472).
	if e.value.NotANumber() && !e.value.besideNull {
		return e.value.Error()
	}

	text := e.value.message()

	if e.value.kind == kindNullValue && e.value.top {
		text = nullAttributeValueText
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

// nilBinaryMember finds a nil member of a Binary Set in av, including those nested in an L or
// an M, before any other check runs. A member that is empty is not nil: the JSON decoder gives
// it as an empty slice, and the aws-v2 client maps it so.
func nilBinaryMember(av *Item) *ValueError {
	if av == nil {
		return nil
	}

	for i, m := range av.BS {
		if m == nil {
			return nullSetMemberError(nullBinarySetMemberText, "BS", i)
		}
	}

	for i, elem := range av.L {
		if ve := nilBinaryMember(elem); ve != nil {
			ve.prependIndex(i)

			return ve
		}
	}

	// The lowest name reports, as at the top level; a name that sorts after it is not looked at.
	var (
		lowest string
		found  *ValueError
	)

	for k, v := range av.M {
		if found != nil && k > lowest {
			continue
		}

		if ve := nilBinaryMember(v); ve != nil {
			ve.prependKey(k)
			lowest, found = k, ve
		}
	}

	return found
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

	// The lowest name reports, as at the top level; a name that sorts after it is not looked at.
	var (
		lowest string
		found  *ValueError
	)

	for k, v := range av.M {
		if found != nil && k > lowest {
			continue
		}

		if v == nil {
			lowest, found = k, &ValueError{kind: kindNullValue, attribute: k}

			continue
		}

		if ve := validateValue(v); ve != nil {
			ve.prependKey(k)
			lowest, found = k, ve
		}
	}

	return found
}

// Local's texts for a duplicate member of a Number or Binary Set. A String Set lists its members.
var (
	errDuplicateNumberSet = errors.New("Input collection contains duplicates")                                                        //nolint:staticcheck,revive // consistent with AWS SDK errors
	errDuplicateBinarySet = errors.New("One or more parameter values were invalid: Input collection of type BS contains duplicates.") //nolint:staticcheck,revive // consistent with AWS SDK errors
)

// duplicateStringSetError is the error of a String Set with a repeated member. Local lists the
// members as sent, a null one as null, and ends the text without a period.
func duplicateStringSetError(ss []*string) *ValueError {
	parts := make([]string, len(ss))
	for i, p := range ss {
		if p == nil {
			parts[i] = "null"

			continue
		}

		parts[i] = *p
	}

	// Wording matches DynamoDB ValidationException; linters prefer generic Go error style.
	//nolint:revive,staticcheck // error-strings / ST1005 — message aligned with AWS.
	return &ValueError{kind: kindDuplicate, cause: fmt.Errorf("One or more parameter values were invalid: Input collection [%s] contains duplicates", strings.Join(parts, ", "))}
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
		return nullStringSetMember(ss)
	}

	// Local looks for duplicates in the whole set before it looks at a member, and a null is
	// not an empty string, though it is a duplicate of another null.
	seen := make(map[string]struct{}, len(ss))
	seenNull := false

	for _, p := range ss {
		if p == nil {
			if seenNull {
				return duplicateStringSetError(ss)
			}

			seenNull = true

			continue
		}

		if _, ok := seen[*p]; ok {
			return duplicateStringSetError(ss)
		}

		seen[*p] = struct{}{}
	}

	return nullStringSetMember(ss)
}

// nullSetMemberError is the error of the null member at index of a set of type setType (SS, NS or BS).
func nullSetMemberError(text, setType string, index int) *ValueError {
	return &ValueError{kind: kindNullSetMember, cause: errors.New(text), setType: setType, index: index}
}

// nullStringSetMember is the error of the first null member of a String Set.
func nullStringSetMember(ss []*string) *ValueError {
	for i, p := range ss {
		if p == nil {
			return nullSetMemberError(nullStringSetMemberText, "SS", i)
		}
	}

	return nil
}

// validateNumberSet checks the members in order, as DynamoDB does: each must be a number, and
// the first repeated one is the duplicate. Members are the same when they are the same number,
// whatever their spelling (#283).
func validateNumberSet(ns []*string) *ValueError {
	if ns != nil && len(ns) == 0 {
		return emptySetError(emptyNumberSetText)
	}

	seen := make(map[string]struct{}, len(ns))

	for i, p := range ns {
		if p == nil {
			return &ValueError{kind: kindNullSetMember, cause: ErrInvalidNumber, setType: "NS", index: i}
		}

		if ve := checkNumber(*p); ve != nil {
			return ve
		}

		// checkNumber accepted it, so it normalizes.
		v, _ := NormalizeNumber(*p)

		if _, ok := seen[v]; ok {
			return &ValueError{kind: kindDuplicate, cause: errDuplicateNumberSet}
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

	for i := range bs {
		for j := i + 1; j < len(bs); j++ {
			if bytes.Equal(bs[i], bs[j]) {
				return &ValueError{kind: kindDuplicate, cause: errDuplicateBinarySet}
			}
		}
	}

	return nil
}
