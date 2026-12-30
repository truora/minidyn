package types

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A JSON null member of a String, Number or Binary Set is rejected (#281). Local words the SS
// and NS ones itself (the NS one is its text for a member that is not a number) and answers an
// InternalFailure to the BS one, for which minidyn picks a ValidationException (D1, level 3).
const (
	textNullStringMember = "One or more parameter values were invalid: An string set may not have a null string as a member"
	textNullBinaryMember = "One or more parameter values were invalid: Binary sets may not contain null or empty values"
	textNullNumberMember = "One or more parameter values were invalid: Numeric sets may not contain null"
)

func nullMemberSets() map[string]struct {
	item *Item
	text string
} {
	return map[string]struct {
		item *Item
		text string
	}{
		"SS": {&Item{SS: []*string{new("a"), nil}}, textNullStringMember},
		"NS": {&Item{NS: []*string{new("1"), nil}}, textNullNumberMember},
		"BS": {&Item{BS: [][]byte{[]byte("a"), nil}}, textNullBinaryMember},
	}
}

func TestValidateItemAttributeValue_nullSetMembers(t *testing.T) {
	t.Parallel()

	for kind, ns := range nullMemberSets() {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			err := ValidateItemAttributeValue(ns.item)
			require.Error(t, err)
			require.True(t, strings.HasPrefix(err.Error(), ns.text), err.Error())

			nested := map[string]struct {
				item *Item
				path string
			}{
				"list": {&Item{L: []*Item{{S: new("a")}, ns.item}}, "[1]"},
				"map":  {&Item{M: map[string]*Item{"k": ns.item}}, "k"},
				"deep": {&Item{L: []*Item{{M: map[string]*Item{"k": {L: []*Item{ns.item}}}}}}, "[0].k[0]"},
			}

			for name, n := range nested {
				nestedErr := ValidateItemAttributeValue(n.item)
				require.Error(t, nestedErr, name)
				require.True(t, strings.HasPrefix(nestedErr.Error(), ns.text), name+": "+nestedErr.Error())
				require.Contains(t, nestedErr.Error(), "path: "+n.path, name)
			}

			err = ValidateItemMap(map[string]*Item{"x": ns.item})
			require.Error(t, err)
			require.True(t, strings.HasPrefix(err.Error(), ns.text), err.Error())
			require.Contains(t, err.Error(), "path: x")
		})
	}
}

// The text carries the position of the member as minidyn detail, after DynamoDB's text.
func TestValidateItemAttributeValue_nullSetMemberDetail(t *testing.T) {
	t.Parallel()

	err := ValidateItemAttributeValue(&Item{SS: []*string{new("a"), nil}})
	require.EqualError(t, err, textNullStringMember+" | reason: SS member 1 is nil")

	err = ValidateItemAttributeValue(&Item{BS: [][]byte{nil}})
	require.EqualError(t, err, textNullBinaryMember+" | reason: BS member 0 is nil")

	err = ValidateItemAttributeValue(&Item{NS: []*string{new("1"), nil}})
	require.EqualError(t, err, textNullNumberMember+" | reason: NS member 1 is nil")
	require.ErrorIs(t, err, ErrInvalidNumber)
}

func TestValidateExpressionAttributeValues_nullSetMembers(t *testing.T) {
	t.Parallel()

	const prefix = "ExpressionAttributeValues contains invalid value: "

	for kind, ns := range nullMemberSets() {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			err := ValidateExpressionAttributeValues((map[string]*Item{":v": ns.item}), nil)
			require.Error(t, err)
			require.True(t, strings.HasPrefix(err.Error(), prefix+ns.text+" for key :v"), err.Error())

			err = ValidateExpressionAttributeValues((map[string]*Item{":w": {L: []*Item{ns.item}}}), nil)
			require.Error(t, err)
			require.True(t, strings.HasPrefix(err.Error(), prefix+ns.text+" for key :w"), err.Error())
		})
	}
}

// Local checks a String Set for duplicates as a whole before it looks at a member, and a Number
// Set member by member in order. A null is not an empty string. A null Binary Set member is
// found before any other problem of the value: Local fails on it as it reads the request.
func TestValidateItemAttributeValue_nullSetMemberOrder(t *testing.T) {
	t.Parallel()

	// no members is an empty set, which a nil variadic slice would not be
	ss := func(m ...*string) *Item { return &Item{SS: append([]*string{}, m...)} }
	ns := func(m ...*string) *Item { return &Item{NS: append([]*string{}, m...)} }
	bs := func(m ...[]byte) *Item { return &Item{BS: append([][]byte{}, m...)} }
	list := func(v ...*Item) *Item { return &Item{L: v} }
	a, one := new("a"), new("1")

	tests := []struct {
		name string
		item *Item
		want string
	}{
		{"SS two nulls are duplicates", ss(nil, nil), "contains duplicates"},
		{"SS duplicate then null", ss(a, a, nil), "contains duplicates"},
		{"SS null then duplicate", ss(nil, a, a), "contains duplicates"},
		{"SS empty and null are not duplicates", ss(new(""), nil), textNullStringMember},
		{"SS null and empty are not duplicates", ss(nil, new("")), textNullStringMember},
		{"NS null then duplicate", ns(nil, one, one), textNullNumberMember},
		{"NS duplicate then null", ns(one, one, nil), "contains duplicates"},
		{"NS two nulls", ns(nil, nil), textNullNumberMember},
		{"NS null then bad number", ns(nil, new("abc")), textNullNumberMember},
		{"NS bad number then null", ns(new("abc"), nil), textInvalidNumber},
		{"list null SS then empty SS", list(ss(nil), ss()), textNullStringMember},
		{"list empty SS then null SS", list(ss(), ss(nil)), textEmptyStringSet},
		{"list null SS then bad number", list(ss(nil), numItem("abc")), textNullStringMember},
		{"list bad number then null SS", list(numItem("abc"), ss(nil)), textInvalidNumber},
		{"list null SS then duplicate SS", list(ss(nil), ss(a, a)), textNullStringMember},
		{"list duplicate SS then null SS", list(ss(a, a), ss(nil)), "contains duplicates"},
		{"list null NS then null SS", list(ns(nil), ss(nil)), textNullNumberMember},
		{"list null SS then null NS", list(ss(nil), ns(nil)), textNullStringMember},
		{"BS null in two nulls", bs(nil, nil), textNullBinaryMember},
		{"BS duplicate then null", bs([]byte("a"), []byte("a"), nil), textNullBinaryMember},
		{"BS null then duplicate", bs(nil, []byte("a"), []byte("a")), textNullBinaryMember},
		{"BS empty member is not null", bs([]byte{}, nil), textNullBinaryMember},
		{"list bad number then null BS", list(numItem("abc"), bs(nil)), textNullBinaryMember},
		{"list null BS then bad number", list(bs(nil), numItem("abc")), textNullBinaryMember},
		{"list empty SS then null BS", list(ss(), bs(nil)), textNullBinaryMember},
		{"list duplicate SS then null BS", list(ss(a, a), bs(nil)), textNullBinaryMember},
		{"list null SS then null BS", list(ss(nil), bs(nil)), textNullBinaryMember},
		{"list null NS then null BS", list(ns(nil), bs(nil)), textNullBinaryMember},
		{"map bad number then null BS", &Item{M: map[string]*Item{"k": list(numItem("abc"), bs(nil))}}, textNullBinaryMember},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := ValidateItemAttributeValue(tt.item)
			require.Error(t, err)
			require.Contains(t, err.Error(), tt.want)
		})
	}
}

// A member that is empty is valid, and so is a set with members only.
func TestValidateItemAttributeValue_nullSetMemberLookalikes(t *testing.T) {
	t.Parallel()

	for name, item := range map[string]*Item{
		"SS empty member": {SS: []*string{new("")}},
		"BS empty member": {BS: [][]byte{{}}},
		"BS members":      {BS: [][]byte{[]byte("a"), []byte("b")}},
		"SS members":      {SS: []*string{new("a"), new("b")}},
		"NS members":      {NS: []*string{new("1"), new("2")}},
	} {
		require.NoError(t, ValidateItemAttributeValue(item), name)
	}
}

func TestValidateNullBinarySetMembers(t *testing.T) {
	t.Parallel()

	abc := "abc"

	require.NoError(t, ValidateNullBinarySetMembers(nil))
	require.NoError(t, ValidateNullBinarySetMembers(map[string]*Item{"a": nil, "b": {N: &abc}, "c": {BS: [][]byte{{}}}}))

	err := ValidateNullBinarySetMembers(map[string]*Item{"a": {N: &abc}, "b": {L: []*Item{{BS: [][]byte{nil}}}}})
	require.ErrorContains(t, err, "Binary sets may not contain null or empty values")
	require.ErrorContains(t, err, "b")
}
