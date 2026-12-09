package core

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A ConditionCheck with no ConditionExpression is a required member that is null, numbered from 1,
// and a condition sent as "" is not missing (#449).
func TestRequireConditionCheckExpression(t *testing.T) {
	text := "Value null at 'transactItems.3.member.conditionCheck.conditionExpression' failed to satisfy constraint: Member must not be null"

	require.ErrorContains(t, RequireConditionCheckExpression(2, nil), text)
	require.NoError(t, RequireConditionCheckExpression(2, new("")))
	require.NoError(t, RequireConditionCheckExpression(2, new("attribute_exists(id)")))
}
