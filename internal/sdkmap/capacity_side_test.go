package sdkmap

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/capacity"
)

func TestSideUnits(t *testing.T) {
	units := 3.0

	read, write := SideUnits(units, capacity.SideNone)
	require.Nil(t, read)
	require.Nil(t, write)

	read, write = SideUnits(units, capacity.SideRead)
	require.Equal(t, &units, read)
	require.Nil(t, write)

	read, write = SideUnits(units, capacity.SideWrite)
	require.Nil(t, read)
	require.Equal(t, &units, write)
}
