package client

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

// An error of a ConditionCheck's evaluation that already has a type (a validation error of core)
// keeps it, so its text carries the prefix once; an untyped error of the interpreter is a
// ValidationException with its text (#140).
func TestConditionCheckErrorKeepsTypedErrors(t *testing.T) {
	typed := sdkmap.MapConditionCheckError(types.NewError("ValidationException", "ExpressionAttributeValues exceeds max size", nil), sdkmap.EmptyAsMap)
	require.EqualError(t, typed, "api error ValidationException: ExpressionAttributeValues exceeds max size")
	require.Equal(t, 1, strings.Count(typed.Error(), "ValidationException"))

	untyped := sdkmap.MapConditionCheckError(errors.New("Syntax error: ERROR: invalid type BOGUS"), sdkmap.EmptyAsMap)
	require.EqualError(t, untyped, "api error ValidationException: Syntax error: ERROR: invalid type BOGUS")
}
