package sdkmap

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The copies keep nil and empty apart, which core does (#498).
func TestCloneBinaryKeepsNilAndEmptyApart(t *testing.T) {
	require.Nil(t, CloneBinary(nil))

	empty := CloneBinary([]byte{})
	require.NotNil(t, empty)
	require.Empty(t, empty)

	b := []byte("one")
	c := CloneBinary(b)
	c[0] = 'X'
	require.Equal(t, []byte("one"), b)
}

func TestCloneBinarySetKeepsNilAndEmptyApart(t *testing.T) {
	require.Nil(t, CloneBinarySet(nil))

	empty := CloneBinarySet([][]byte{})
	require.NotNil(t, empty)
	require.Empty(t, empty)

	bs := [][]byte{[]byte("one"), nil, {}}
	c := CloneBinarySet(bs)
	require.Nil(t, c[1])
	require.NotNil(t, c[2])
	require.Empty(t, c[2])

	c[0][0] = 'X'
	require.Equal(t, []byte("one"), bs[0])
}
