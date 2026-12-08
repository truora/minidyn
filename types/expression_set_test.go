package types

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEmptyOf(t *testing.T) {
	t.Parallel()

	empty, text := "", "a = b"

	require.Equal(t, ConditionExpr, EmptyOf(&empty, ConditionExpr), "sent as an empty string")
	require.Equal(t, ExpressionSet(0), EmptyOf(nil, ConditionExpr), "not sent")
	require.Equal(t, ExpressionSet(0), EmptyOf(&text, ConditionExpr), "sent with a text")
}

func TestExpressionSetHas(t *testing.T) {
	t.Parallel()

	set := UpdateExpr | FilterExpr

	require.True(t, set.Has(UpdateExpr))
	require.True(t, set.Has(FilterExpr))
	require.False(t, set.Has(ConditionExpr))
	require.False(t, set.Has(KeyConditionExpr))
	require.False(t, set.Has(ProjectionExpr))
	require.False(t, ExpressionSet(0).Has(UpdateExpr))
}
