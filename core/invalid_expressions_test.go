package core

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

const (
	redundantText = "The expression has redundant parentheses;"
	overlapText   = "Two document paths overlap with each other; must remove or rewrite one of these paths; "
	distinctText  = "The first operand must be distinct from the remaining operands for this operator or function; "
	boundsText    = "The BETWEEN operator requires upper bound to be greater than or equal to lower bound; " +
		"lower bound operand: AttributeValue: {N:2}, upper bound operand: AttributeValue: {N:1}"
)

func invalidValues() map[string]*types.Item {
	values := operandValues()
	values[":two"] = &types.Item{N: new("2")}

	return values
}

// DynamoDB rejects redundant parentheses, a BETWEEN whose bounds are out of order and a comparison
// whose first operand is repeated before it reads an item (#164, #401), in every condition, filter
// and key condition, at the place of the text where it finds them.
func TestSearchAndWritesRejectInvalidConditionsWithoutAnItem(t *testing.T) {
	key := nkwItem

	for text, want := range map[string]string{
		"((attribute_exists(n)))":           redundantText,
		"((a = :w)) AND foo(b)":             redundantText,
		"a = ((:w))":                        redundantText,
		"n BETWEEN :two AND :w":             boundsText,
		"n BETWEEN :two AND :w AND b = :zz": boundsText,
		"b = :zz AND n BETWEEN :two AND :w": "An expression attribute value used in expression is not defined; attribute value: :zz",
		"a = a":                             distinctText + "operator: =, first operand: [a]",
		"a.b[0] < a.b[0]":                   distinctText + "operator: <, first operand: [a, b, [0]]",
		"a BETWEEN :w AND a":                distinctText + "operator: BETWEEN, first operand: [a]",
		"a IN (:w, a)":                      distinctText + "operator: IN, first operand: [a]",
		"contains(a, a)":                    distinctText + "operator: contains, first operand: [a]",
		"a = a AND b = :zz":                 distinctText + "operator: =, first operand: [a]",
	} {
		for _, withItem := range []bool{false, true} {
			table, err := createPokemonTable()
			require.NoError(t, err)

			if withItem {
				_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: key()})
				require.NoError(t, err)
			}

			cond := text

			_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: key(), ConditionExpression: &cond, ExpressionAttributeValues: invalidValues()})
			requireWriteValidationError(t, err, "Invalid ConditionExpression: "+want)

			_, err = table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: key(), ConditionExpression: &cond, ExpressionAttributeValues: invalidValues()})
			requireWriteValidationError(t, err, "Invalid ConditionExpression: "+want)

			_, err = table.MatchConditionCheck(text, nil, invalidValues(), key())
			require.Error(t, err, text)
			require.Contains(t, err.Error(), want)

			_, err = table.SearchData(onlyUsedPlaceholders(QueryInput{Scan: true, ScanIndexForward: true, FilterExpression: text, ExpressionAttributeValues: invalidValues()}))
			require.ErrorContains(t, err, "Invalid FilterExpression: "+want)

			_, err = table.SearchData(onlyUsedPlaceholders(QueryInput{
				KeyConditionExpression: "id = :v AND " + text, ScanIndexForward: true, ExpressionAttributeValues: invalidValues(),
			}))
			require.ErrorContains(t, err, "Invalid KeyConditionExpression: "+want)
		}
	}
}

// DynamoDB rejects an update whose paths overlap, whose parentheses are redundant or that names a
// path as the first operand of if_not_exists twice, before it reads an item: the overlap comes
// after the syntax and the functions, and ahead of the placeholders and the operands of the actions.
func TestUpdateRejectsInvalidExpressionsWithoutAnItem(t *testing.T) {
	const update, condition = "Invalid UpdateExpression: ", "Invalid ConditionExpression: "

	tests := []struct{ update, cond, want string }{
		{"ADD zz :w, zz :w", "", update + overlapText + "path one: [zz], path two: [zz]"},
		{"SET zz = :w, zz.b = :w", "", update + overlapText + "path one: [zz], path two: [zz, b]"},
		{"SET zz.b = :w REMOVE zz", "", update + overlapText + "path one: [zz, b], path two: [zz]"},
		{"SET zz = :w, zz = :w, b = :w", "", update + overlapText + "path one: [zz], path two: [zz]"},
		{"SET zz = :w, zz = :zz", "", update + overlapText + "path one: [zz], path two: [zz]"},
		{"SET zz = :w, zz = :w", "a = a", update + overlapText + "path one: [zz], path two: [zz]"},
		{"SET zz = foo(a), zz = :w", "", update + "Invalid function name; function: foo"},
		{"SET zz = :w, #m = :w, zz = :w", "", update + "An expression attribute name used in the document path is not defined; attribute name: #m"},
		{"SET #m = :w, zz = :w, zz = :w", "", update + overlapText + "path one: [zz], path two: [zz]"},
		{"SET zz = ((a))", "", update + redundantText},
		{"SET zz = :w", "((a = :w))", condition + redundantText},
		{"SET zz = if_not_exists(zz, zz)", "", update + distinctText + "operator: if_not_exists, first operand: [zz]"},
		{"SET zz = if_not_exists(zz, zz), b = :zz", "", update + "An expression attribute value used in expression is not defined; attribute value: :zz"},
		{"SET zz = :w", "a = a", condition + distinctText + "operator: =, first operand: [a]"},
	}

	for _, tt := range tests {
		for _, withItem := range []bool{false, true} {
			table, err := createPokemonTable()
			require.NoError(t, err)

			if withItem {
				_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: nkwItem()})
				require.NoError(t, err)
			}

			values := invalidValues()

			in := &types.UpdateItemInput{TableName: &table.Name, Key: nkwItem(), UpdateExpression: tt.update, ExpressionAttributeValues: values}
			if tt.cond != "" {
				in.ConditionExpression = &tt.cond
			}

			_, err = table.Update(in)
			requireWriteValidationError(t, err, tt.want)
		}
	}
}
