//go:build !tinygo

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The check of a valid request, the common case, allocates nothing (D6).
func TestValidateExpressionsPresentAllocs(t *testing.T) {
	text := "a = :v"
	names := map[string]string{"#a": "a"}

	allocs := testing.AllocsPerRun(100, func() {
		err := ValidateExpressionsPresent(EmptyMap(names), EmptyMap[string](nil),
			PresentExpression{Label: "UpdateExpression", Expression: &text},
			PresentExpression{Label: "ConditionExpression"},
		)
		if err != nil {
			t.Fatal(err)
		}
	})

	require.Zero(t, allocs)

	op := WriteValues{Operations: 1, Sized: LabeledWriteExpressions(nil, &text)}

	allocs = testing.AllocsPerRun(100, func() {
		if err := validateWriteItemPresent(op); err != nil {
			t.Fatal(err)
		}
	})

	require.Zero(t, allocs)
}
