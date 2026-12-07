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
	require.NoError(t, ValidateExpressionKeys(map[string]string{"#ok": "x"}, nil, "a"))

	requireAttrValidation(t, ValidateExpressionKeys(map[string]string{"#ok": "x", "#invalid-name": "x"}, nil, "a"),
		"ExpressionAttributeNames contains invalid key: Syntax error; key: \"#invalid-name\"")

	requireAttrValidation(t, ValidateExpressionKeys(nil, []string{":invalid-value"}, "a"),
		"ExpressionAttributeValues contains invalid key: Syntax error; key: \":invalid-value\"")
}

// The empty key has DynamoDB Local's text, with the key in the detail, and comes first: it is the
// lowest. A key over 255 bytes says its size in the names' text only (#362, #140).
func TestValidateExpressionKeysEmptyAndTooLong(t *testing.T) {
	requireAttrValidation(t, ValidateExpressionKeys(map[string]string{"#a-b": "x", "": "x"}, nil, "a"),
		"ExpressionAttributeNames contains invalid key: The expression attribute map contains an empty key; | key: \"\"")

	requireAttrValidation(t, ValidateExpressionKeys(nil, []string{""}, "a"),
		"ExpressionAttributeValues contains invalid key: The expression attribute map contains an empty key; | key: \"\"")

	longName := "#" + strings.Repeat("a", 255)
	requireAttrValidation(t, ValidateExpressionKeys(map[string]string{longName: "x"}, nil, "a"),
		"ExpressionAttributeNames contains invalid key: The expression attribute map contains a key that is too long; size of key: 256 | size: 256; limit: 255")

	longValue := ":" + strings.Repeat("a", 255)
	requireAttrValidation(t, ValidateExpressionKeys(nil, []string{longValue}, "a"),
		"ExpressionAttributeValues contains invalid key: The expression attribute map contains a key that is too long; | size: 256; limit: 255")

	require.NoError(t, ValidateExpressionKeys(map[string]string{"#" + strings.Repeat("a", 254): "x"}, nil, "a"))
}

func TestValidateExpressionKeysOrder(t *testing.T) {
	names := map[string]string{"#b": "b", "#a": "a"}

	// No expression: names first, then values, with the keys sorted in the detail.
	requireAttrValidation(t, ValidateExpressionKeys(names, []string{":v"}),
		"ExpressionAttributeNames can only be specified when using expressions | keys: {#a, #b}")
	requireAttrValidation(t, ValidateExpressionKeys(nil, []string{":w", ""}),
		"ExpressionAttributeValues can only be specified when using expressions | keys: {\"\", :w}")

	// A blank text is an expression, so the keys are checked instead.
	requireAttrValidation(t, ValidateExpressionKeys(map[string]string{"bad": "x"}, nil, " "),
		"ExpressionAttributeNames contains invalid key: Syntax error; key: \"bad\"")

	// Names' keys before values' keys.
	requireAttrValidation(t, ValidateExpressionKeys(map[string]string{"bad": "x"}, []string{"bad"}, "a = :v"),
		"ExpressionAttributeNames contains invalid key: Syntax error; key: \"bad\"")

	require.NoError(t, ValidateExpressionKeys(nil, nil))
	require.NoError(t, ValidateExpressionKeys(names, []string{":v"}, "#a = :v"))
}

func TestValidateExpressionAttributesUnused(t *testing.T) {
	require.NoError(t, ValidateExpressionAttributes(nil, nil))
	require.NoError(t, ValidateExpressionAttributes(map[string]string{"#a": "a"}, []string{":v"}, "#a = :v"))

	requireAttrValidation(t, ValidateExpressionAttributes(map[string]string{"#z": "z", "#a": "a", "#u": "u"}, nil, "#u = b"),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#a, #z}")

	// Names are reported before values.
	requireAttrValidation(t, ValidateExpressionAttributes(map[string]string{"#a": "a"}, []string{":v"}, "b = c"),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#a}")
	requireAttrValidation(t, ValidateExpressionAttributes(nil, []string{":y", ":x"}, "b = c"),
		"Value provided in ExpressionAttributeValues unused in expressions: keys: {:x, :y}")
}

// What the core reports later (an undefined placeholder, an oversized or blank text, a bad list
// index, an empty name) comes ahead of an unused name or value, so these checks stay silent.
func TestValidateExpressionAttributesLeavesToTheCore(t *testing.T) {
	require.NoError(t, ValidateExpressionAttributes(nil, []string{":v"}, "b = :nope"))
	require.NoError(t, ValidateExpressionAttributes(map[string]string{"#a": "a"}, nil, "#nope = b"))
	require.NoError(t, ValidateExpressionAttributes(nil, []string{":v"}, "a[x] = b"))
	require.NoError(t, ValidateExpressionAttributes(nil, []string{":v"}, " "))
	require.NoError(t, ValidateExpressionAttributes(map[string]string{"#a": ""}, nil, "b = c"))
	require.NoError(t, ValidateExpressionAttributes(nil, []string{":v"}, strings.Repeat("a", 4097)))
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

	require.NoError(t, ValidateExpressionAttributes(names, values, inOver))
	// 151 comparisons and 150 ANDs: 301 operators, one over the limit.
	require.NoError(t, ValidateExpressionAttributes(names, []string{":v0"}, balancedAnd(151)))
	// 150 comparisons and 149 ANDs: 299 operators, within it, so the unused name is reported.
	requireAttrValidation(t, ValidateExpressionAttributes(names, []string{":v0"}, balancedAnd(150)),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#unused}")

	requireAttrValidation(t, ValidateProjectionAttributes(names, "a, b"),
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

// A request with no names, values or expression costs nothing.
func TestValidateExpressionAttributesAllocationFree(t *testing.T) {
	allocs := testing.AllocsPerRun(100, func() {
		_ = ValidateExpressionAttributes(nil, nil, "")
	})
	require.Zero(t, allocs)

	// Several empty expressions are no expression: nothing is joined for them either.
	allocs = testing.AllocsPerRun(100, func() {
		_ = ValidateExpressionAttributes(nil, nil, "", "")
	})
	require.Zero(t, allocs)
}

// A projection is checked like any expression, but it has no operators, so the operator limits
// never silence an unused name (#387).
func TestValidateProjectionAttributes(t *testing.T) {
	require.NoError(t, ValidateProjectionAttributes(nil, ""))
	require.NoError(t, ValidateProjectionAttributes(map[string]string{"#a": "a"}, "#a, b"))

	requireAttrValidation(t, ValidateProjectionAttributes(map[string]string{"#a": "a"}, "b"),
		"Value provided in ExpressionAttributeNames unused in expressions: keys: {#a}")
}
