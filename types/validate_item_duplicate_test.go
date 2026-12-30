package types

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Local's texts for a set with a duplicate member (#284). A String Set lists its members as sent,
// a null one as "null", and has no closing period; a Number Set has no members; a Binary Set
// names its type and keeps the period. A Number Set compares its members by value (#283).
const (
	textDuplicateNumberSet = "Input collection contains duplicates"
	textDuplicateBinarySet = "One or more parameter values were invalid: Input collection of type BS contains duplicates."
)

func TestValidateItemAttributeValue_duplicateText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		av   *Item
		want string
	}{
		{"SS", &Item{SS: []*string{new("a"), new("a")}}, "One or more parameter values were invalid: Input collection [a, a] contains duplicates"},
		{"SS a, b, a", &Item{SS: []*string{new("a"), new("b"), new("a")}}, "One or more parameter values were invalid: Input collection [a, b, a] contains duplicates"},
		{"SS two nulls", &Item{SS: []*string{nil, nil}}, "One or more parameter values were invalid: Input collection [null, null] contains duplicates"},
		{"SS duplicate then null", &Item{SS: []*string{new("a"), new("a"), nil}}, "One or more parameter values were invalid: Input collection [a, a, null] contains duplicates"},
		{"SS null between", &Item{SS: []*string{new("a"), nil, new("a")}}, "One or more parameter values were invalid: Input collection [a, null, a] contains duplicates"},
		{"SS empty strings", &Item{SS: []*string{new(""), new(""), new("")}}, "One or more parameter values were invalid: Input collection [, , ] contains duplicates"},
		{"SS the word null is a string", &Item{SS: []*string{new("null"), new("null")}}, "One or more parameter values were invalid: Input collection [null, null] contains duplicates"},
		{"NS", &Item{NS: []*string{new("1"), new("1.0")}}, textDuplicateNumberSet},
		{"NS then null", &Item{NS: []*string{new("1"), new("1"), nil}}, textDuplicateNumberSet},
		{"BS", &Item{BS: [][]byte{{1}, {2}, {1}}}, textDuplicateBinarySet},
		{"BS empty members", &Item{BS: [][]byte{{}, {}}}, textDuplicateBinarySet},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := ValidateItemAttributeValue(tt.av)
			require.EqualError(t, err, tt.want)

			err = ValidateExpressionAttributeValues(map[string]*Item{":v": tt.av}, nil)
			require.EqualError(t, err, "ExpressionAttributeValues contains invalid value: "+tt.want+" for key :v | path: :v")
		})
	}
}

// The attribute path is minidyn's detail, after " | " (D4): the text before it is Local's.
func TestValidateItemMap_duplicateDetail(t *testing.T) {
	t.Parallel()

	ss := func() *Item { return &Item{SS: []*string{new("a"), new("a")}} }
	ns := func() *Item { return &Item{NS: []*string{new("1"), new("1.0")}} }
	bs := func() *Item { return &Item{BS: [][]byte{{1}, {1}}} }

	tests := []struct {
		name string
		item map[string]*Item
		want string
	}{
		{"SS", map[string]*Item{"tags": ss()}, "One or more parameter values were invalid: Input collection [a, a] contains duplicates | path: tags"},
		{"NS", map[string]*Item{"n": ns()}, textDuplicateNumberSet + " | path: n"},
		{"BS", map[string]*Item{"b": bs()}, textDuplicateBinarySet + " | path: b"},
		{"nested", map[string]*Item{"m": {M: map[string]*Item{"l": {L: []*Item{{S: new("x")}, ss()}}}}}, "One or more parameter values were invalid: Input collection [a, a] contains duplicates | path: m.l[1]"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.EqualError(t, ValidateItemMap(tt.item), tt.want)
		})
	}
}

// An invalid number is still found before a duplicate in a later member, and the first repeated
// member decides: a Number Set is read in order.
func TestValidateNumberSet_orderOfChecks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		ns   []*string
		want string
	}{
		{"duplicate then bad number", []*string{new("1"), new("1.0"), new("abc")}, textDuplicateNumberSet},
		{"bad number then duplicate", []*string{new("1"), new("abc"), new("1")}, "The parameter cannot be converted to a numeric value: abc"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.ErrorContains(t, ValidateItemAttributeValue(&Item{NS: tt.ns}), tt.want)
		})
	}
}
