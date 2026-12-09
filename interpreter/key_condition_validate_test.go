package interpreter

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateKeyCondition(t *testing.T) {
	aliases := map[string]string{"#p": "pk", "#s": "sk", "#o": "other"}

	tests := []struct {
		expr     string
		rangeKey string
		want     string // "" when valid
		detail   string
	}{
		{"pk = :p", "sk", "", ""},
		{"#p = :p AND #s BETWEEN :a AND :b", "sk", "", ""},
		{"begins_with(sk, :a) AND pk = :p", "sk", "", ""},
		{"(pk = :p) AND (sk >= :a)", "sk", "", ""},
		{"pk = :p", "", "", ""},
		{"pk = ", "sk", "", ""}, // syntax errors are reported by the evaluation
		{"", "sk", "", ""},

		{"sk = :a", "sk", "Query condition missed key schema element", "missing: pk"},
		{"pk = :p AND #o = :a", "sk", "Query condition missed key schema element", "attribute: other"},
		{"pk = :p AND sk = :a", "", "Query condition missed key schema element", "attribute: sk"},
		{"pk > :p", "sk", "Query key condition not supported", "attribute: pk"},
		{"pk = :p AND sk > :a AND sk < :b", "sk", "KeyConditionExpressions must only contain one condition per key", "attribute: sk"},
		{"pk = :p AND sk = :a AND #o = :b", "sk", "Conditions can be of length 1 or 2 only", ""},
		{"pk = :p OR sk = :a", "sk", "Invalid operator used in KeyConditionExpression: OR", ""},
		{"NOT pk = :p", "sk", "Invalid operator used in KeyConditionExpression: NOT", ""},
		{"pk = :p AND sk <> :a", "sk", "Invalid operator used in KeyConditionExpression: <>", ""},
		{"pk = :p AND contains(sk, :a)", "sk", "Invalid operator used in KeyConditionExpression: contains", ""},
		{"pk = :p AND sk IN (:a, :b)", "sk", "Invalid operator used in KeyConditionExpression: IN", ""},
		{"pk = :p AND attribute_exists(sk)", "sk", "Invalid operator used in KeyConditionExpression: attribute_exists", ""},

		{"pk = :p AND :a = :b", "", "Invalid condition in KeyConditionExpression: No key attribute specified", ""},
		{"pk = :p AND :a < :b", "sk", "Invalid condition in KeyConditionExpression: No key attribute specified", ""},
		{":a = :b AND pk = :p", "sk", "Invalid condition in KeyConditionExpression: No key attribute specified", ""},
		{"pk = :p AND sk = pk", "sk", "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition", ""},
		{"pk = :p AND #s < pk", "sk", "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition", ""},
		{"pk = :p AND sk BETWEEN pk AND :b", "sk", "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition", ""},
		{"pk = :p AND begins_with(sk, pk)", "sk", "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition", ""},
		{"pk = :p AND :a BETWEEN sk AND :b", "sk", "Invalid condition in KeyConditionExpression: BETWEEN operator must have the key attribute as its first operand", ""},
		{"pk = :p AND begins_with(:a, :b)", "sk", "Invalid condition in KeyConditionExpression: begins_with operator must have the key attribute as its first operand", ""},
		{"pk = :p AND size(sk) = :a", "sk", "KeyConditionExpressions cannot contain nested operations", ""},
		{"pk = :p AND :a = size(sk)", "sk", "KeyConditionExpressions cannot contain nested operations", ""},
		{"pk = :p AND sk BETWEEN :a AND size(sk)", "sk", "KeyConditionExpressions cannot contain nested operations", ""},
		{"size(pk) = :p AND sk = :a", "sk", "KeyConditionExpressions cannot contain nested operations", ""},
		// a map lookup or list index on an attribute that is not a key (#316)
		{"a.x = :p", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		{"pk = :p AND a[0] = :a", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		{"pk = :p AND #o.x BETWEEN :a AND :b", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		{"pk = :p AND begins_with(a.x, :a)", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		{"pk = :p AND sk = a.x", "sk", "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition", ""},
		{"pk = :p AND begins_with(:a, a.x)", "sk", "Invalid condition in KeyConditionExpression: begins_with operator must have the key attribute as its first operand", ""},
		{"pk = :p AND begins_with(sk, a.x)", "sk", "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition", ""},
		{"a.x = :p AND size(sk) = :a", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		{"size(sk) = :a AND a.x = :p", "sk", "KeyConditionExpressions cannot contain nested operations", ""},
		{"a.x = :p AND pk = :p AND sk <> :a", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		{"pk = :p AND sk <> :a AND a.x = :p", "sk", "Invalid operator used in KeyConditionExpression: <>", ""},
		{"pk = :p AND sk = :a AND a.x = :p", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		// a second condition on one attribute is rejected where it is met, ahead of later ones
		{"pk = :p AND sk > :a AND sk < :b AND a.x = :p", "sk", "KeyConditionExpressions must only contain one condition per key", "attribute: sk"},
		{"pk = :p AND sk > :a AND sk < :b AND sk <> :c", "sk", "KeyConditionExpressions must only contain one condition per key", "attribute: sk"},
		{"pk = :p AND sk > :a AND sk < :b AND :a = :b", "sk", "KeyConditionExpressions must only contain one condition per key", "attribute: sk"},
		// A path with a step is an attribute that is not a key (#188).
		{"pk = :p AND sk BETWEEN :a AND o.x", "sk", "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition", ""},
		{"pk = :p AND sk BETWEEN :a AND o[1]", "sk", "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition", ""},
		{"pk = :p AND sk BETWEEN o.x AND :b", "sk", "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition", ""},
		{"pk = :p AND :a BETWEEN o.x AND :b", "sk", "Invalid condition in KeyConditionExpression: BETWEEN operator must have the key attribute as its first operand", ""},
		{"pk = :p AND :a BETWEEN :b AND o.x", "sk", "Invalid condition in KeyConditionExpression: BETWEEN operator must have the key attribute as its first operand", ""},
		{"pk = :p AND begins_with(sk, o.x)", "sk", "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition", ""},
		{"pk = :p AND o.x = :a", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		{"pk = :p AND :a = o.x", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		{"pk = :p AND o.x BETWEEN :a AND :b", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		{"pk = :p AND begins_with(o.x, :a)", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		{"o[1] = :p AND sk = :a", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		{"pk = :p AND a.x = sk", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		{"pk = :p AND a.x = size(b)", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		{"pk = :p AND size(b) = a.x", "sk", "KeyConditionExpressions cannot contain nested operations", ""},
		{"pk = :p AND :a = a.x", "sk", "KeyConditionExpressions cannot have conditions on nested attributes", ""},
		// size() is a number, which begins_with does not take, wherever it is
		{"pk = :p AND begins_with(sk, size(o))", "sk", "Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: begins_with, operand type: N", ""},
		{"pk = :p AND begins_with(:a, size(o))", "sk", "Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: begins_with, operand type: N", ""},
		{"pk = :p AND begins_with(size(o), :a)", "sk", "Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: begins_with, operand type: N", ""},
		{"pk = :p AND begins_with(size(sk), :a)", "sk", "Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: begins_with, operand type: N", ""},
		// the first failing condition, left to right, is the one reported
		{":a = :b AND size(sk) = :c", "sk", "Invalid condition in KeyConditionExpression: No key attribute specified", ""},
		{"size(sk) = :c AND :a = :b", "sk", "KeyConditionExpressions cannot contain nested operations", ""},
		{"sk = pk AND size(sk) = :c", "sk", "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition", ""},
		{"pk = :p AND sk <> :a AND sk = pk", "sk", "Invalid operator used in KeyConditionExpression: <>", ""},
		{"pk = :p AND sk = pk AND sk <> :a", "sk", "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition", ""},
	}

	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			var rng []string
			if tt.rangeKey != "" {
				rng = []string{tt.rangeKey}
			}

			err := ValidateKeyCondition(tt.expr, aliases, []string{"pk"}, rng)
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			var kerr *KeyConditionError
			require.ErrorAs(t, err, &kerr)
			require.Equal(t, tt.want, kerr.Message)
			require.Contains(t, err.Error(), tt.detail)
		})
	}
}

func TestKeyConditionPlaceholders(t *testing.T) {
	aliases := map[string]string{"#p": "pk"}

	require.Equal(t,
		map[string][]string{"pk": {":p"}, "sk": {":a", ":b"}},
		KeyConditionPlaceholders("#p = :p AND sk BETWEEN :a AND :b", aliases))
	require.Equal(t,
		map[string][]string{"pk": {":p"}, "sk": {":a"}},
		KeyConditionPlaceholders(":a < sk AND pk = :p", aliases))
	require.Equal(t,
		map[string][]string{"pk": {":p"}, "sk": {":a"}},
		KeyConditionPlaceholders("pk = :p AND begins_with(sk, :a)", aliases))
	require.Nil(t, KeyConditionPlaceholders("pk = :p OR sk = :a", aliases))
	require.Nil(t, KeyConditionPlaceholders("pk = ", aliases))
}

func TestValidateKeyConditionShape(t *testing.T) {
	aliases := map[string]string{"#p": "pk"}

	// Only what holds whatever the key schema is: the key schema errors are not reported.
	hash, rng := []string{"pk"}, []string{"sk"}

	require.NoError(t, ValidateKeyConditionShape("zz = :p", aliases, hash, rng))
	require.NoError(t, ValidateKeyConditionShape("sk = :a", aliases, hash, rng))
	require.NoError(t, ValidateKeyConditionShape("pk > :p", aliases, hash, rng))
	require.NoError(t, ValidateKeyConditionShape("pk = ", aliases, hash, rng))
	require.NoError(t, ValidateKeyConditionShape("", aliases, hash, rng))

	for expr, want := range map[string]string{
		"pk = :p AND a.x = :a":           "KeyConditionExpressions cannot have conditions on nested attributes",
		"pk = :p OR sk = :a":             "Invalid operator used in KeyConditionExpression: OR",
		"pk = :p AND size(sk) = :a":      "KeyConditionExpressions cannot contain nested operations",
		"pk = :p AND sk = pk":            "Invalid condition in KeyConditionExpression: Multiple attribute names used in one condition",
		"pk = :p AND pk = :a":            "KeyConditionExpressions must only contain one condition per key",
		"pk = :p AND sk = :a AND x = :b": "Conditions can be of length 1 or 2 only",
	} {
		var kerr *KeyConditionError

		require.ErrorAs(t, ValidateKeyConditionShape(expr, aliases, hash, rng), &kerr, expr)
		require.Equal(t, want, kerr.Message, expr)
	}
}

// The key conditions of a schema with several attributes in a part, in the order DynamoDB Local
// reports their problems (#239).
func TestValidateKeyConditionMultiAttribute(t *testing.T) {
	hash2, range4 := []string{"a", "b"}, []string{"c", "d", "e", "f"}

	tests := []struct {
		name string
		expr string
		hash []string
		rng  []string
		want string // "" when valid
	}{
		{"all hash", "a = :a AND b = :b", hash2, range4, ""},
		{"any textual order", "d > :d AND c = :c AND b = :b AND a = :a", hash2, range4, ""},
		{"hash with begins_with on first range", "a = :a AND b = :b AND begins_with(c, :c)", hash2, range4, ""},
		{"equalities and a trailing inequality", "a = :a AND b = :b AND c = :c AND d = :d AND e = :e AND f > :f", hash2, range4, ""},
		{"between on the last given", "a = :a AND b = :b AND c = :c AND d BETWEEN :x AND :y", hash2, range4, ""},
		{"hash only schema", "a = :a AND b = :b", hash2, nil, ""},
		{"missing second hash", "a = :a", hash2, range4, "HASH key attributes b must have equality conditions specified in the query"},
		{"missing both hash", "c = :c", hash2, range4, "HASH key attributes a, b must have equality conditions specified in the query"},
		{"hash inequality", "a > :a AND b = :b", hash2, range4, "HASH key attributes a must have equality conditions specified in the query"},
		{"hash inequality and missing hash", "a > :a", hash2, range4, "HASH key attributes b must have equality conditions specified in the query"},
		{"hash only schema and begins_with", "a = :a AND begins_with(b, :b)", hash2, nil, "HASH key attributes b must have equality conditions specified in the query"},
		{"gap", "a = :a AND b = :b AND d = :d", hash2, range4, "RANGE key attributes c must have equality conditions specified in the query because a condition is present on key attribute d"},
		{"gap of two", "a = :a AND b = :b AND c = :c AND f = :f", hash2, range4, "RANGE key attributes d, e must have equality conditions specified in the query because a condition is present on key attribute f"},
		{"range only last", "a = :a AND b = :b AND f = :f", hash2, range4, "RANGE key attributes c, d, e must have equality conditions specified in the query because a condition is present on key attribute f"},
		{"gap before inequalities", "a = :a AND b = :b AND c > :c AND d > :d AND f = :f", hash2, range4, "RANGE key attributes e must have equality conditions specified in the query because a condition is present on key attribute f"},
		{"inequality on a non-last range", "a = :a AND b = :b AND c > :c AND d = :d", hash2, range4, "RANGE key attributes c must have equality conditions specified in the query because a condition is present on key attribute d"},
		{"two inequalities", "a = :a AND b = :b AND c > :c AND d > :d AND e = :e", hash2, range4, "RANGE key attributes c, d must have equality conditions specified in the query because a condition is present on key attribute e"},
		{"unknown attribute", "a = :a AND b = :b AND pk = :p", hash2, range4, "Query condition missed key schema element"},
		{"more conditions than attributes", "a = :a AND b = :b AND c = :c AND d = :d AND e = :e AND f = :f AND pk = :p", hash2, range4, "Query key condition not supported"},
		{"count before missing hash", "c = :c AND d = :d AND e = :e AND f = :f AND pk = :p AND x = :x AND y = :y", hash2, range4, "Query key condition not supported"},
		{"one per attribute", "a = :a AND b = :b AND c > :lo AND c < :hi", hash2, range4, "KeyConditionExpressions must only contain one condition per key"},
		{"one hash and two range: gap", "a = :a AND d = :d", []string{"a"}, []string{"c", "d"}, "RANGE key attributes c must have equality conditions specified in the query because a condition is present on key attribute d"},
		{"one hash and two range: three conditions", "a = :a AND c = :c AND d = :d", []string{"a"}, []string{"c", "d"}, ""},
		{"one hash and two range: four conditions", "a = :a AND c = :c AND d = :d AND x = :x", []string{"a"}, []string{"c", "d"}, "Query key condition not supported"},
		{"one hash and two range: missing hash", "c = :c", []string{"a"}, []string{"c", "d"}, "HASH key attributes a must have equality conditions specified in the query"},
		// a schema with one attribute in each part keeps its texts
		{"single: three conditions", "a = :a AND c = :c AND x = :x", []string{"a"}, []string{"c"}, "Conditions can be of length 1 or 2 only"},
		{"single: hash inequality", "a > :a AND c = :c", []string{"a"}, []string{"c"}, "Query key condition not supported"},
		{"single: missing hash", "c = :c", []string{"a"}, []string{"c"}, "Query condition missed key schema element"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateKeyCondition(tt.expr, nil, tt.hash, tt.rng)
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			var kerr *KeyConditionError
			require.ErrorAs(t, err, &kerr)
			require.Equal(t, tt.want, kerr.Message)
		})
	}
}
