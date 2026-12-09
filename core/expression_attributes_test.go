package core

import (
	"errors"
	"fmt"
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

func TestValidateExpressionAttributesUnused(t *testing.T) {
	require.NoError(t, ValidateExpressionAttributes(0, nil, nil))
	require.NoError(t, ValidateExpressionAttributes(0, map[string]string{"#a": "a"}, []string{":v"}, "#a = :v"))

	requireAttrValidation(t, ValidateExpressionAttributes(0, map[string]string{"#z": "z", "#a": "a", "#u": "u"}, nil, "#u = b"),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#a, #z}")

	// Names are reported before values.
	requireAttrValidation(t, ValidateExpressionAttributes(0, map[string]string{"#a": "a"}, []string{":v"}, "b = c"),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#a}")
	requireAttrValidation(t, ValidateExpressionAttributes(0, nil, []string{":y", ":x"}, "b = c"),
		"Value provided in ExpressionAttributeValues unused in expressions: keys: {:x, :y}")
}

// What the core reports later (an undefined placeholder, an oversized or blank text, a bad list
// index, an empty name) comes ahead of an unused name or value, so these checks stay silent.
func TestValidateExpressionAttributesLeavesToTheCore(t *testing.T) {
	require.NoError(t, ValidateExpressionAttributes(0, nil, []string{":v"}, "b = :nope"))
	require.NoError(t, ValidateExpressionAttributes(0, map[string]string{"#a": "a"}, nil, "#nope = b"))
	require.NoError(t, ValidateExpressionAttributes(0, nil, []string{":v"}, "a[x] = b"))
	require.NoError(t, ValidateExpressionAttributes(0, nil, []string{":v"}, " "))
	require.NoError(t, ValidateExpressionAttributes(0, map[string]string{"#a": ""}, nil, "b = c"))
	require.NoError(t, ValidateExpressionAttributes(0, nil, []string{":v"}, strings.Repeat("a", 4097)))

	// An expression sent as "" is reported by the core at its syntax step, like a blank one.
	require.NoError(t, ValidateExpressionAttributes(types.ConditionExpr, nil, []string{":u"}, ""))
	require.NoError(t, ValidateExpressionAttributes(types.ConditionExpr, map[string]string{"#u": "x"}, nil, ""))
	require.NoError(t, ValidateProjectionAttributes(types.ProjectionExpr, map[string]string{"#u": "x"}, ""))

	// Only the sent one: the same names with no expression at all are an error.
	requireAttrValidation(t, ValidateProjectionAttributes(0, map[string]string{"#u": "x"}, ""),
		"ExpressionAttributeNames can only be specified when using expressions | keys: {#u}")
}

// Two targets of an update that overlap or conflict are reported by the core ahead of an unused
// name or value (#435), so the pre-check stays silent for them, and still reports an unused one
// for targets that are fine.
func TestValidateExpressionAttributesUpdateTargetsSilenceUnused(t *testing.T) {
	names, values := map[string]string{"#u": "u"}, []string{":v", ":u"}

	require.NoError(t, ValidateExpressionAttributes(0, names, []string{":v"}, "SET a = :v, a.b = :v"))
	require.NoError(t, ValidateExpressionAttributes(0, nil, values, "SET a[0] = :v, a.b = :v"))
	require.NoError(t, ValidateExpressionAttributes(0, names, values, "REMOVE a, a.b", "c = :v"))
	require.NoError(t, ValidateExpressionAttributes(0, map[string]string{"#a": "a"}, []string{":v", ":u"}, "SET #a = :v, a.b = :v"))

	requireAttrValidation(t, ValidateExpressionAttributes(0, names, []string{":v"}, "SET a = :v, b = :v"),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}")
	requireAttrValidation(t, ValidateExpressionAttributes(0, nil, values, "SET a = :v, b = :v"),
		"Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}")
}

// An expression over the operator limits is reported later by the core, ahead of an unused name,
// so the pre-check stays silent for it (#387). A projection has no operators to count, so the same
// unused name is reported.
func TestValidateExpressionAttributesOperatorLimitSilencesUnused(t *testing.T) {
	values := make([]string, 0, 101)
	operands := make([]string, 0, 101)

	for i := range 101 {
		key := fmt.Sprintf(":v%d", i)
		values = append(values, key)
		operands = append(operands, key)
	}

	inOver := "a IN (" + strings.Join(operands, ", ") + ")"
	names := map[string]string{"#unused": "u"}

	require.NoError(t, ValidateExpressionAttributes(0, names, values, inOver))
	// 151 comparisons and 150 ANDs: 301 operators, one over the limit.
	require.NoError(t, ValidateExpressionAttributes(0, names, []string{":v0"}, balancedAnd(151)))
	// 150 comparisons and 149 ANDs: 299 operators, within it, so the unused name is reported.
	requireAttrValidation(t, ValidateExpressionAttributes(0, names, []string{":v0"}, balancedAnd(150)),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#unused}")

	requireAttrValidation(t, ValidateProjectionAttributes(0, names, "a, b"),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#unused}")
}

// balancedAnd joins n comparisons with AND as a balanced tree. Parentheses are not operators, so
// it has 2n-1 operators while nesting only about log2(n) deep, which fits TinyGo's stack.
func balancedAnd(n int) string {
	if n == 1 {
		return "a = :v0"
	}

	return "(" + balancedAnd(n/2) + ") AND (" + balancedAnd(n-n/2) + ")"
}

// A projection is checked like any expression, but it has no operators, so the operator limits
// never silence an unused name (#387).
func TestValidateProjectionAttributes(t *testing.T) {
	require.NoError(t, ValidateProjectionAttributes(0, nil, ""))
	require.NoError(t, ValidateProjectionAttributes(0, map[string]string{"#a": "a"}, "#a, b"))

	requireAttrValidation(t, ValidateProjectionAttributes(0, map[string]string{"#a": "a"}, "b"),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#a}")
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
