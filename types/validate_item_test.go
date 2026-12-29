package types

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateItemAttributeValue_nil(t *testing.T) {
	t.Parallel()

	require.NoError(t, ValidateItemAttributeValue(nil))
}

func TestValidateItemAttributeValue_nilElements(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func() error
		want string
	}{
		{
			name: "nil list element",
			run:  func() error { return ValidateItemAttributeValue(&Item{L: []*Item{{S: new("a")}, nil}}) },
			want: "The supplied Item contains a null AttributeValue | reason: list element 1 is nil",
		},
		{
			name: "nil map value",
			run:  func() error { return ValidateItemAttributeValue(&Item{M: map[string]*Item{"k": nil}}) },
			want: "The supplied Item contains a null AttributeValue: k is null | attribute: k",
		},
		{
			name: "nil value nested in a list of maps",
			run: func() error {
				return ValidateItemAttributeValue(&Item{L: []*Item{{M: map[string]*Item{"k": nil}}}})
			},
			want: "The supplied Item contains a null AttributeValue: k is null | attribute: k",
		},
		{
			name: "nil value of an item map",
			run:  func() error { return ValidateItemMap(map[string]*Item{"x": nil}) },
			want: "The supplied Item contains a null AttributeValue: x is null | attribute: x",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.EqualError(t, tt.run(), tt.want)
		})
	}
}

func TestValidateItemAttributeValue_stringSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		item    *Item
		wantErr string
	}{
		{
			name: "unique SS",
			item: &Item{SS: []*string{new("a"), new("b")}},
		},
		{
			name:    "empty SS",
			item:    &Item{SS: []*string{}},
			wantErr: textEmptyStringSet,
		},
		{
			name: "nil SS slice",
			item: &Item{SS: nil},
		},
		{
			name:    "duplicate SS top-level",
			item:    &Item{SS: []*string{new("x"), new("y"), new("x")}},
			wantErr: "One or more parameter values were invalid: Input collection [x, y, x] contains duplicates",
		},
		{
			name:    "duplicate SS via nil pointers (empty string)",
			item:    &Item{SS: []*string{nil, nil}},
			wantErr: "One or more parameter values were invalid: Input collection [null, null] contains duplicates",
		},
		{
			name: "nested duplicate SS inside M",
			item: &Item{M: map[string]*Item{
				"inner": {SS: []*string{new("p"), new("p")}},
			}},
			wantErr: "One or more parameter values were invalid: Input collection [p, p] contains duplicates | path: inner",
		},
		{
			name: "nested duplicate SS inside L",
			item: &Item{L: []*Item{
				{S: new("skip")},
				{SS: []*string{new("a"), new("b"), new("a")}},
			}},
			wantErr: "One or more parameter values were invalid: Input collection [a, b, a] contains duplicates | path: [1]",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := ValidateItemAttributeValue(tt.item)
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			require.Equal(t, tt.wantErr, err.Error())
		})
	}
}

func TestValidateItemAttributeValue_numberSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		item    *Item
		wantErr string
	}{
		{
			name: "unique NS values",
			item: &Item{NS: []*string{new("1"), new("2"), new("1.5")}},
		},
		{
			name:    "duplicate NS",
			item:    &Item{NS: []*string{new("42"), new("42")}},
			wantErr: textDuplicateNumberSet,
		},
		{
			name:    "NS members of the same value in another spelling",
			item:    &Item{NS: []*string{new("1"), new("1.0")}},
			wantErr: textDuplicateNumberSet,
		},
		{
			name:    "NS exponent spelling",
			item:    &Item{NS: []*string{new("100"), new("1E+2")}},
			wantErr: textDuplicateNumberSet,
		},
		{
			name:    "NS leading zero",
			item:    &Item{NS: []*string{new("1"), new("01")}},
			wantErr: textDuplicateNumberSet,
		},
		{
			name:    "NS zero and negative zero",
			item:    &Item{NS: []*string{new("0"), new("-0")}},
			wantErr: textDuplicateNumberSet,
		},
		{
			name:    "NS negative trailing zero",
			item:    &Item{NS: []*string{new("-1"), new("-1.0")}},
			wantErr: textDuplicateNumberSet,
		},
		{
			name: "NS opposite signs are different",
			item: &Item{NS: []*string{new("1"), new("-1")}},
		},
		{
			name: "absent NS",
			item: &Item{NS: nil},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := ValidateItemAttributeValue(tt.item)
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			require.Equal(t, tt.wantErr, err.Error())
		})
	}
}

func TestValidateItemAttributeValue_binarySet(t *testing.T) {
	t.Parallel()

	dup := []byte{1, 2, 3}

	tests := []struct {
		name    string
		item    *Item
		wantErr string
	}{
		{
			name: "unique BS",
			item: &Item{BS: [][]byte{{1}, {2}}},
		},
		{
			name:    "duplicate BS same bytes",
			item:    &Item{BS: [][]byte{dup, {9}, dup}},
			wantErr: "One or more parameter values were invalid: Input collection of type BS contains duplicates.",
		},
		{
			name:    "empty BS",
			item:    &Item{BS: [][]byte{}},
			wantErr: textEmptyBinarySet,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := ValidateItemAttributeValue(tt.item)
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			require.Equal(t, tt.wantErr, err.Error())
		})
	}
}

func TestValidateItemMap(t *testing.T) {
	t.Parallel()

	require.NoError(t, ValidateItemMap(nil))
	require.NoError(t, ValidateItemMap(map[string]*Item{}))
	require.NoError(t, ValidateItemMap(map[string]*Item{
		"k": {SS: []*string{new("only")}},
	}))

	err := ValidateItemMap(map[string]*Item{
		"colors": {SS: []*string{new("red"), new("red")}},
	})
	require.Error(t, err)
	require.Equal(t,
		"One or more parameter values were invalid: Input collection [red, red] contains duplicates | path: colors",
		err.Error())
}

// Of several invalid expression values, the one reported does not depend on the order of the map:
// the first named placeholder that is invalid, else the invalid one with the lowest name (#296).
func TestValidateExpressionAttributeValuesReportsInAFixedOrder(t *testing.T) {
	t.Parallel()

	bad := func() *Item { return &Item{N: new("not-a-number")} }
	good := &Item{S: new("x")}

	tests := map[string]struct {
		values map[string]*Item
		first  []string
		want   string
	}{
		"lowest name without a list":           {map[string]*Item{":b": bad(), ":a": bad(), ":c": bad()}, nil, ":a"},
		"first listed that is invalid":         {map[string]*Item{":b": bad(), ":a": bad(), ":c": bad()}, []string{":c", ":b"}, ":c"},
		"valid and unknown listed are skipped": {map[string]*Item{":b": bad(), ":a": good, ":c": bad()}, []string{":a", ":zz", ":c", ":c"}, ":c"},
		"unlisted ones by name":                {map[string]*Item{":b": bad(), ":a": good, ":c": bad(), ":d": bad()}, []string{":a"}, ":b"},
		"a null value":                         {map[string]*Item{":b": bad(), ":a": nil}, nil, ":a"},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			for range 20 {
				err := ValidateExpressionAttributeValues(tt.values, func() []string { return tt.first })
				require.Error(t, err)

				// A value that is not a number is named by its path, a null one by its key (#472).
				want := "path: " + tt.want + ";"
				if name == "a null value" {
					want = "for key " + tt.want
				}

				require.ErrorContains(t, err, want)
			}
		})
	}
}

// Of several invalid values in a nested map, the one reported is the lowest-named at each level,
// as at the top level (#500).
func TestValidateItemMapReportsTheLowestNameInNestedMaps(t *testing.T) {
	t.Parallel()

	badNumber := func() *Item { return &Item{N: new("x")} }
	emptySet := func() *Item { return &Item{SS: []*string{}} }

	tests := map[string]struct {
		item map[string]*Item
		want string
	}{
		"map": {
			item: map[string]*Item{"attr": {M: map[string]*Item{"a": badNumber(), "b": emptySet(), "c": badNumber()}}},
			want: "path: attr.a",
		},
		"null binary set member": {
			item: map[string]*Item{"attr": {M: map[string]*Item{"a": {BS: [][]byte{nil}}, "b": {BS: [][]byte{nil}}, "c": {BS: [][]byte{nil}}}}},
			want: "path: attr.a",
		},
		"map in a list": {
			item: map[string]*Item{"attr": {L: []*Item{{M: map[string]*Item{"b": emptySet(), "a": badNumber(), "c": emptySet()}}}}},
			want: "path: attr[0].a",
		},
		"three levels": {
			item: map[string]*Item{"top": {M: map[string]*Item{
				"z": badNumber(),
				"m": {M: map[string]*Item{
					"y": badNumber(),
					"k": {M: map[string]*Item{"q": emptySet(), "d": badNumber(), "r": emptySet()}},
				}},
				"n": {M: map[string]*Item{"a": badNumber()}},
			}}},
			want: "path: top.m.k.d",
		},
		"a null value": {
			item: map[string]*Item{"attr": {M: map[string]*Item{"b": badNumber(), "a": nil, "c": nil}}},
			want: "a is null",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			for range 200 {
				err := ValidateItemMap(tt.item)
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.want)
			}
		})
	}
}
