//go:build !tinygo

package core

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/types"
)

// The checks of a valid request, the common case, allocate nothing (D6).
func TestValidateEmptyAttributeMapsAllocs(t *testing.T) {
	text := "a = :v"
	names := map[string]string{"#a": "a"}

	allocs := testing.AllocsPerRun(100, func() {
		err := ValidateEmptyAttributeMaps(EmptyMap(names), EmptyMap[string](nil), AnySent(&text, nil))
		if err != nil {
			t.Fatal(err)
		}
	})

	require.Zero(t, allocs)

	op := WriteValues{Operations: 1, Sized: LabeledWriteExpressions(nil, &text)}

	allocs = testing.AllocsPerRun(100, func() {
		if err := validateWriteItemEmptyMaps(op); err != nil {
			t.Fatal(err)
		}
	})

	require.Zero(t, allocs)

	allocs = testing.AllocsPerRun(100, func() {
		if types.EmptyOf(&text, types.ConditionExpr) != 0 {
			t.Fatal("not empty")
		}
	})

	require.Zero(t, allocs)
}
