//go:build !race && !tinygo

package language

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The syntax check of a short text lexes into a buffer on the stack: it allocates nothing when the
// text is valid.
func TestCheckSyntaxOfAShortTextAllocatesNothing(t *testing.T) {
	cases := map[SyntaxKind]string{
		ConditionSyntax:  "attribute_exists(#pk) AND #n >= :z",
		UpdateSyntax:     "SET #n = #n + :one, #st = :st REMOVE a[2]",
		ProjectionSyntax: "#st, tags, info.#nm",
	}

	for kind, input := range cases {
		require.Zero(t, testing.AllocsPerRun(100, func() { CheckSyntax(kind, input) }), input)
	}
}

// A scan of a short text allocates only the array its placeholders are returned in, and nothing
// when it has none.
func TestScanExpressionAllocatesOnlyItsResult(t *testing.T) {
	require.Equal(t, 1.0, testing.AllocsPerRun(100, func() {
		ScanExpression("SET #n = #n + :one, #st = :st, a[1] = :one")
	}))
	require.Zero(t, testing.AllocsPerRun(100, func() { ScanExpression("a.b[2], c") }))
}
