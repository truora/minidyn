package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// DynamoDB Local validates the UpdateExpression in full (syntax, list index range, undeclared
// names, undefined values) before it looks at the ConditionExpression, whatever the problem in
// each (#296). The expressions are checked per expression, in the order of the request, and the
// condition is not evaluated before the update expression is known to be valid.
func TestUpdateReportsTheUpdateExpressionBeforeTheCondition(t *testing.T) {
	const (
		rangeErr       = "Invalid UpdateExpression: List index is not within the allowable range; index: [2147483648]"
		condRangeErr   = "Invalid ConditionExpression: List index is not within the allowable range; index: [2147483648]"
		undefinedValue = "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :uv"
		undeclared     = "Invalid UpdateExpression: " + undeclaredNameMessage + "#un"
	)

	values := map[string]*types.Item{":v": {S: new("x")}, ":c": {S: new("x")}}

	tests := map[string]struct {
		update    string
		condition string
		want      string
	}{
		"range beats a condition placeholder index":   {"SET l[2147483648] = :v", "l[:i] = :c", rangeErr},
		"range beats a condition leading zero":        {"SET l[2147483648] = :v", "l[01] = :c", rangeErr},
		"undefined value beats a condition syntax":    {"SET a = :uv", "l[:i] = :c", undefinedValue},
		"undefined value beats a condition range":     {"SET a = :uv", "l[2147483648] = :c", undefinedValue},
		"undefined value beats an undeclared name":    {"SET a = :uv", "attribute_exists(#cn)", undefinedValue},
		"undeclared name beats a condition syntax":    {"SET #un = :v", "l[:i] = :c", undeclared},
		"undeclared name beats a condition range":     {"SET #un = :v", "l[2147483648] = :c", undeclared},
		"undeclared name beats an undefined value":    {"SET #un = :v", "a = :cu", undeclared},
		"name before value in the update":             {"SET #un = :uv", "l[:i] = :c", undeclared},
		"update range is reported, not the condition": {"SET l[2147483648] = :v", "l[2147483648] = :c", rangeErr},
		"valid update reports the condition range":    {"SET a = :v", "l[2147483648] = :c", condRangeErr},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			table, err := createPokemonTable()
			require.NoError(t, err)

			key := primaryKeyFromPokemonItem(createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}))

			_, err = table.Update(&types.UpdateItemInput{
				Key: key, UpdateExpression: tt.update, ConditionExpression: new(tt.condition),
				ExpressionAttributeValues: values,
			})
			requireValidationError(t, err, tt.want)
		})
	}
}

// A syntax error in the UpdateExpression is reported before the condition is evaluated, so the
// failed condition (the item does not exist) does not hide it, and the condition's own problems
// do not come first.
func TestUpdateSyntaxErrorComesBeforeTheCondition(t *testing.T) {
	values := map[string]*types.Item{":c": {S: new("x")}}

	for name, condition := range map[string]string{
		"failing condition":           "a = :c",
		"condition placeholder index": "l[:i] = :c",
		"condition range":             "l[2147483648] = :c",
		"undefined value":             "a = :cu",
		"undeclared name":             "attribute_exists(#cn)",
	} {
		t.Run(name, func(t *testing.T) {
			table, err := createPokemonTable()
			require.NoError(t, err)

			key := primaryKeyFromPokemonItem(createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}))

			_, want := table.Update(&types.UpdateItemInput{Key: key, UpdateExpression: "SET"})
			require.Error(t, want)

			_, err = table.Update(&types.UpdateItemInput{
				Key: key, UpdateExpression: "SET", ConditionExpression: new(condition), ExpressionAttributeValues: values,
			})
			require.EqualError(t, err, want.Error())

			var apiErr types.Error

			require.ErrorAs(t, err, &apiErr)
			require.Equal(t, "ValidationException", apiErr.Code())
		})
	}
}

// Two invalid numbers, one in the update expression and one in the condition: the one of the
// update expression is reported, whatever the order of the keys. DynamoDB Local's choice for this
// pair is unstable from run to run; minidyn picks the update first, for consistency (#296).
func TestUpdateReportsTheUpdateExpressionNumberFirst(t *testing.T) {
	const want = "ExpressionAttributeValues contains invalid value: A value provided cannot be converted into a number for key :zbad"

	values := map[string]*types.Item{":zbad": nItem("not-a-number"), ":abad": nItem("not-a-number")}

	for range 50 {
		table, err := createPokemonTable()
		require.NoError(t, err)

		key := primaryKeyFromPokemonItem(createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}))

		_, err = table.Update(&types.UpdateItemInput{
			Key: key, UpdateExpression: "SET n = :zbad", ConditionExpression: new("n = :abad"),
			ExpressionAttributeValues: values,
		})
		require.ErrorContains(t, err, want)
	}
}

// The transactional Update reports the invalid number of its update expression first too.
func TestValidateWriteValuesReportsTheUpdateExpressionNumberFirst(t *testing.T) {
	const want = "for key :zbad"

	op := WriteValues{
		Operations:  1,
		Expression:  map[string]*types.Item{":zbad": nItem("not-a-number"), ":abad": nItem("not-a-number")},
		Expressions: []string{"SET n = :zbad", "n = :abad"},
	}

	for range 50 {
		require.ErrorContains(t, ValidateWriteValues([]WriteValues{op}), want)
	}
}
