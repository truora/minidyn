package core

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

func requireAttrValidation(t *testing.T, err error, message string) {
	t.Helper()

	require.Error(t, err)

	coreErr, ok := errors.AsType[types.Error](err)
	require.True(t, ok)
	require.Equal(t, "ValidationException", coreErr.Code())
	require.Equal(t, message, coreErr.Message())
}

// DynamoDB Local quotes the offending key: Syntax error; key: "#invalid-name".
func TestValidateExpressionKeysQuotesKey(t *testing.T) {
	require.NoError(t, ValidateExpressionKeys(0, map[string]string{"#ok": "x"}, nil, "a"))

	requireAttrValidation(t, ValidateExpressionKeys(0, map[string]string{"#ok": "x", "#invalid-name": "x"}, nil, "a"),
		"ExpressionAttributeNames contains invalid key: Syntax error; key: \"#invalid-name\"")

	requireAttrValidation(t, ValidateExpressionKeys(0, nil, []string{":invalid-value"}, "a"),
		"ExpressionAttributeValues contains invalid key: Syntax error; key: \":invalid-value\"")
}

// The empty key has DynamoDB Local's text, with the key in the detail, and comes first: it is the
// lowest. A key over 255 bytes says its size in the names' text only (#362, #140).
func TestValidateExpressionKeysEmptyAndTooLong(t *testing.T) {
	requireAttrValidation(t, ValidateExpressionKeys(0, map[string]string{"#a-b": "x", "": "x"}, nil, "a"),
		"ExpressionAttributeNames contains invalid key: The expression attribute map contains an empty key; | key: \"\"")

	requireAttrValidation(t, ValidateExpressionKeys(0, nil, []string{""}, "a"),
		"ExpressionAttributeValues contains invalid key: The expression attribute map contains an empty key; | key: \"\"")

	longName := "#" + strings.Repeat("a", 255)
	requireAttrValidation(t, ValidateExpressionKeys(0, map[string]string{longName: "x"}, nil, "a"),
		"ExpressionAttributeNames contains invalid key: The expression attribute map contains a key that is too long; size of key: 256 | size: 256; limit: 255")

	longValue := ":" + strings.Repeat("a", 255)
	requireAttrValidation(t, ValidateExpressionKeys(0, nil, []string{longValue}, "a"),
		"ExpressionAttributeValues contains invalid key: The expression attribute map contains a key that is too long; | size: 256; limit: 255")

	require.NoError(t, ValidateExpressionKeys(0, map[string]string{"#" + strings.Repeat("a", 254): "x"}, nil, "a"))
}

func TestValidateExpressionKeysOrder(t *testing.T) {
	names := map[string]string{"#b": "b", "#a": "a"}

	// No expression: names first, then values, with the keys sorted in the detail.
	requireAttrValidation(t, ValidateExpressionKeys(0, names, []string{":v"}),
		"ExpressionAttributeNames can only be specified when using expressions | keys: {#a, #b}")
	requireAttrValidation(t, ValidateExpressionKeys(0, nil, []string{":w", ""}),
		"ExpressionAttributeValues can only be specified when using expressions | keys: {\"\", :w}")

	// A blank text is an expression, so the keys are checked instead.
	requireAttrValidation(t, ValidateExpressionKeys(0, map[string]string{"bad": "x"}, nil, " "),
		"ExpressionAttributeNames contains invalid key: Syntax error; key: \"bad\"")

	// Names' keys before values' keys.
	requireAttrValidation(t, ValidateExpressionKeys(0, map[string]string{"bad": "x"}, []string{"bad"}, "a = :v"),
		"ExpressionAttributeNames contains invalid key: Syntax error; key: \"bad\"")

	require.NoError(t, ValidateExpressionKeys(0, nil, nil))
	require.NoError(t, ValidateExpressionKeys(0, names, []string{":v"}, "#a = :v"))
}

// An expression sent as "" is an expression, as a text of whitespace is: the names and values are
// not rejected for having none, their keys are checked (#336).
func TestValidateExpressionKeysSentEmpty(t *testing.T) {
	names := map[string]string{"#a": "a"}

	requireAttrValidation(t, ValidateExpressionKeys(0, names, nil, ""),
		"ExpressionAttributeNames can only be specified when using expressions | keys: {#a}")
	require.NoError(t, ValidateExpressionKeys(types.ConditionExpr, names, nil, ""))
	requireAttrValidation(t, ValidateExpressionKeys(types.ProjectionExpr, map[string]string{"bad": "x"}, nil, ""),
		"ExpressionAttributeNames contains invalid key: Syntax error; key: \"bad\"")
}

// What the core reports later (an undeclared name, an oversized or blank text, a bad list index, an
// empty name) comes ahead of an unused name, so this check stays silent.
func TestValidateProjectionAttributesLeavesToTheCore(t *testing.T) {
	require.NoError(t, ValidateProjectionAttributes(0, map[string]string{"#a": "a"}, "#nope, b"))
	require.NoError(t, ValidateProjectionAttributes(0, map[string]string{"#a": "a"}, "a[x]"))
	require.NoError(t, ValidateProjectionAttributes(0, map[string]string{"#a": "a"}, " "))
	require.NoError(t, ValidateProjectionAttributes(0, map[string]string{"#a": ""}, "b"))
	require.NoError(t, ValidateProjectionAttributes(0, map[string]string{"#a": "a"}, strings.Repeat("a", 4097)))

	// An expression sent as "" is reported by the core at its syntax step, like a blank one.
	require.NoError(t, ValidateProjectionAttributes(types.ProjectionExpr, map[string]string{"#u": "x"}, ""))

	// Only the sent one: the same names with no expression at all are an error.
	requireAttrValidation(t, ValidateProjectionAttributes(0, map[string]string{"#u": "x"}, ""),
		"ExpressionAttributeNames can only be specified when using expressions | keys: {#u}")
}

// A ProjectionExpression has no operators, so the operator limits never silence an unused name
// (#387), and the names are reported in order of the lowest key.
func TestValidateProjectionAttributes(t *testing.T) {
	require.NoError(t, ValidateProjectionAttributes(0, nil, ""))
	require.NoError(t, ValidateProjectionAttributes(0, map[string]string{"#a": "a"}, "#a, b"))

	requireAttrValidation(t, ValidateProjectionAttributes(0, map[string]string{"#a": "a"}, "b"),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#a}")
	requireAttrValidation(t, ValidateProjectionAttributes(0, map[string]string{"#z": "z", "#a": "a", "#u": "u"}, "#u, b"),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#a, #z}")
	requireAttrValidation(t, ValidateProjectionAttributes(0, map[string]string{"#unused": "u"}, "a, b"),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#unused}")
}

// A projection the core rejects (its syntax, a reserved word, an undeclared name, paths that overlap
// or conflict) is reported by the core ahead of an unused name, so the front end's check says
// nothing for it (#435); a clean projection with an unused name gets the unused-name error.
func TestValidateProjectionAttributesLeavesProjectionErrorsToTheCore(t *testing.T) {
	unused := map[string]string{"#u": "u"}

	for _, projection := range []string{
		"a, a", "a.b, a", "a, b, a", "a[0], a.b", "a.b, a[0]", "a, a,", "a b", "name", "a.name", "a, #x", "a[01]", "a[2147483648]",
	} {
		require.NoError(t, ValidateProjectionAttributes(0, unused, projection), projection)
	}

	for _, projection := range []string{"a", "a, b", "a.b, a.c", "a[0], a[1]", "a[0].b, a[1].c"} {
		requireAttrValidation(t, ValidateProjectionAttributes(0, unused, projection),
			"Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}")
	}
}
