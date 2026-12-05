package types

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestItemTypeName(t *testing.T) {
	s := "a"
	b := true

	for want, it := range map[string]*Item{
		"S": {S: &s}, "N": {N: &s}, "B": {B: []byte("a")}, "BOOL": {BOOL: &b}, "NULL": {NULL: &b},
		"SS": {SS: []*string{&s}}, "NS": {NS: []*string{&s}}, "BS": {BS: [][]byte{[]byte("a")}},
		"L": {L: []*Item{}}, "M": {M: map[string]*Item{}},
		"": {},
	} {
		require.Equal(t, want, it.TypeName(), want)
	}

	var none *Item

	require.Empty(t, none.TypeName())
}
