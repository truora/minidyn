//go:build !race && !tinygo

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// Encoding a key allocates only the string it returns, whatever the type of its attributes. A
// number with a fraction costs one more, in types.ParseNumber, which joins its digits.
func TestGetKeyAllocatesOnlyTheKey(t *testing.T) {
	ks := newKeySchema("pk", "sk")

	tests := []struct {
		name  string
		attrs map[string]string
		item  map[string]*types.Item
	}{
		{"StringNumber", map[string]string{"pk": "S", "sk": "N"}, map[string]*types.Item{"pk": {S: new("user#1")}, "sk": {N: new("42")}}},
		{"BinaryString", map[string]string{"pk": "B", "sk": "S"}, map[string]*types.Item{"pk": {B: []byte{0, 1, 2}}, "sk": {S: new("a")}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(100, func() {
				_, err := ks.GetKey(tt.attrs, tt.item)
				require.NoError(t, err)
			})

			require.Equal(t, 1.0, allocs)
		})
	}
}

// Validating a key of a BatchGetItem and naming it for the duplicate check allocates only the
// name.
func TestBatchGetKeyCheckAllocatesOnlyItsID(t *testing.T) {
	key := map[string]*types.Item{"pk": {S: new("user#1")}, "sk": {N: new("42")}}

	allocs := testing.AllocsPerRun(100, func() {
		_, err := checkBatchGetKey(key, "table", "t", "index", "0")
		require.NoError(t, err)
	})

	require.Equal(t, 1.0, allocs)
}
