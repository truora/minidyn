//go:build !tinygo

// Long expressions overflow TinyGo's fixed stack in the recursive walkers (#406).

package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// An expression has at most 300 operators and an IN at most 100 operands (#387), checked once the
// operands are read, so a request fails the same way on an empty table as on a full one.
func TestExpressionsRejectTooManyOperatorsAndInOperands(t *testing.T) {
	over := strings.Repeat("a = :v AND ", 150) + "a = :v"
	atLimit := "NOT " + strings.Repeat("a = :v AND ", 149) + "a = :v"
	manyIn := "a IN (" + strings.Repeat(":v, ", 100) + ":v)"
	sums := func(n int) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = "q" + string(rune('a'+i/26)) + string(rune('a'+i%26)) + "=:w+:w"
		}

		return "SET " + strings.Join(parts, ",")
	}
	const (
		tooMany = "The expression contains too many operators; operator count: 301"
		tooLong = "The IN operator is provided with too many operands; number of operands: 101"
	)

	for _, withItem := range []bool{false, true} {
		table, err := createPokemonTable()
		require.NoError(t, err)

		if withItem {
			_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: nkwItem()})
			require.NoError(t, err)
		}

		for _, tc := range []struct{ text, want string }{{over, tooMany}, {manyIn, tooLong}} {
			text := tc.text

			_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: nkwItem(), ConditionExpression: &text, ExpressionAttributeValues: operandValues()})
			requireWriteValidationError(t, err, "Invalid ConditionExpression: "+tc.want)

			_, err = table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: nkwItem(), ConditionExpression: &text, ExpressionAttributeValues: operandValues()})
			requireWriteValidationError(t, err, "Invalid ConditionExpression: "+tc.want)

			_, err = table.SearchData(onlyUsedPlaceholders(QueryInput{Scan: true, ScanIndexForward: true, FilterExpression: text, ExpressionAttributeValues: operandValues()}))
			require.ErrorContains(t, err, "Invalid FilterExpression: "+tc.want)

			_, err = table.SearchData(onlyUsedPlaceholders(QueryInput{KeyConditionExpression: text, ScanIndexForward: true, ExpressionAttributeValues: operandValues()}))
			require.ErrorContains(t, err, "Invalid KeyConditionExpression: "+tc.want)
		}

		// At the limit is fine: it is the item that fails the condition, not the expression.
		ok := atLimit
		_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: nkwItem(), ConditionExpression: &ok, ExpressionAttributeValues: operandValues()})
		if err != nil {
			require.NotContains(t, err.Error(), "too many")
		}

		_, err = table.Update(&types.UpdateItemInput{TableName: &table.Name, Key: nkwItem(), UpdateExpression: sums(301), ExpressionAttributeValues: operandValues()})
		requireWriteValidationError(t, err, "Invalid UpdateExpression: "+tooMany)

		_, err = table.Update(&types.UpdateItemInput{TableName: &table.Name, Key: nkwItem(), UpdateExpression: sums(300), ExpressionAttributeValues: operandValues()})
		if err != nil {
			require.NotContains(t, err.Error(), "too many")
		}
	}
}
