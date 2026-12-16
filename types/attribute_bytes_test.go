package types

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// AttributeBytes counts the content of a value: the text of a string or string set member, the
// encoded size of a number or number set member (NumberBytes), the bytes of a binary, one for a
// boolean or a null, and a list's elements and a map's names and values, with no overhead for the
// container. The exhaustive number cases are in core/number_size_test.go.
func TestAttributeBytes(t *testing.T) {
	tests := []struct {
		name string
		v    *Item
		want int64
	}{
		{"nil", nil, 0},
		{"empty", &Item{}, 0},
		{"S", &Item{S: new("abc")}, 3},
		{"N", &Item{N: new("-12.5")}, 4},
		{"N38", &Item{N: new("12345678901234567890123456789012345678")}, 20},
		{"B", &Item{B: []byte{1, 2, 3, 4}}, 4},
		{"BOOL", &Item{BOOL: new(false)}, 1},
		{"NULL", &Item{NULL: new(true)}, 1},
		{"SS", &Item{SS: []*string{new("ab"), new("c"), nil}}, 3},
		{"NS", &Item{NS: []*string{new("10"), new("2.5"), nil}}, 5},
		{"BS", &Item{BS: [][]byte{{1, 2}, {3}}}, 3},
		{"L", &Item{L: []*Item{{S: new("ab")}, {N: new("7")}, {BOOL: new(true)}, nil}}, 5},
		{"M", &Item{M: map[string]*Item{"ab": {S: new("c")}, "d": {NULL: new(true)}}}, 5},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, AttributeBytes(tt.v))
		})
	}
}

func TestNumberBytes(t *testing.T) {
	tests := []struct {
		n    string
		want int64
	}{
		{"0", 1},
		{"-0.0", 1},
		{"123", 3},
		{"1.5", 3},
		{"12.5", 3},
		{"-1.5", 4},
		{"1e2", 2},
		{"1.2e-3", 2},
		{"+1E+2", 2},
		{"-12345678901234567890123456789012345678", 21},
		{"1e99999999999999999999", 2},
		// text that is not a number counts by its length
		{"", 0},
		{"abc", 3},
		{".", 1},
		{"1e", 2},
		{"1e+", 3},
		{"1ex", 3},
		{"1e5x", 4},
		{"1.2.3", 5},
	}

	for _, tt := range tests {
		t.Run(tt.n, func(t *testing.T) {
			require.Equal(t, tt.want, NumberBytes(tt.n))
		})
	}

	require.Equal(t, int64(2), NumberBytes("0."+strings.Repeat("0", 1999)+"12e2001"))
	require.Zero(t, testing.AllocsPerRun(100, func() { _ = NumberBytes("-1234.5678e-20") }))
}
