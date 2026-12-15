package types

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// ValidateItemEntry is ValidateItemMap of the one-entry map name: v, error for error.
func TestValidateItemEntryMatchesValidateItemMap(t *testing.T) {
	values := map[string]*Item{
		"Valid":            {S: new("x")},
		"Null":             nil,
		"BadNumber":        {N: new("1e999")},
		"EmptySet":         {SS: []*string{}},
		"DuplicateSet":     {SS: []*string{new("a"), new("a")}},
		"NullBinaryMember": {BS: [][]byte{nil}},
		"NestedBadNumber":  {M: map[string]*Item{"in": {L: []*Item{{N: new("x")}}}}},
		"NestedNullBinary": {L: []*Item{{BS: [][]byte{[]byte("a"), nil}}}},
		// the null binary member wins over an earlier problem, as the pre-pass makes it
		"NullBinaryAfterBadNumber": {L: []*Item{{N: new("x")}, {BS: [][]byte{nil}}}},
	}

	for name, v := range values {
		t.Run(name, func(t *testing.T) {
			want := ValidateItemMap(map[string]*Item{"attr": v})
			got := ValidateItemEntry("attr", v)

			if want == nil {
				require.NoError(t, got)

				return
			}

			require.EqualError(t, got, want.Error())
			require.Equal(t, want, got)
		})
	}
}
