package core

import (
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

const (
	operandSizeType = "Incorrect operand type for operator or function; operator or function: size, operand type: N"
	operandDocPath  = "Operator or function requires a document path; operator or function: attribute_exists"
	operandAddType  = "Incorrect operand type for operator or function; operator: ADD, operand type: STRING, typeSet: ALLOWED_FOR_ADD_OPERAND"
)

func operandValues() map[string]*types.Item {
	return map[string]*types.Item{":v": {S: new("x")}, ":w": {N: new("1")}, ":ss": {SS: []*string{new("q")}}}
}

// DynamoDB reads the operands of a condition before it reads an item (#368): the type of what size
// returns and a function that needs a document path, in the order of the text, on an empty table as
// on a full one.
func TestSearchAndWritesRejectOperandErrorsWithoutAnItem(t *testing.T) {
	key := nkwItem

	for text, want := range map[string]string{
		"size(size(a)) = :v":                      operandSizeType,
		"attribute_exists(size(a))":               operandDocPath,
		"begins_with(a, :w)":                      "Incorrect operand type for operator or function; operator or function: begins_with, operand type: N",
		"a < :ss":                                 "Incorrect operand type for operator or function; operator or function: <, operand type: SS",
		"attribute_exists(size(a)) AND b = :zz":   operandDocPath,
		"size(size(a)) = :v AND size(a, b) = :v":  operandSizeType,
		"size(a, b) = :v AND size(size(a)) = :v":  "Incorrect number of operands for operator or function; operator or function: size, number of operands: 2",
		"b = :zz AND attribute_exists(size(a))":   "An expression attribute value used in expression is not defined; attribute value: :zz",
		"#m = :v AND attribute_exists(size(a))":   "An expression attribute name used in the document path is not defined; attribute name: #m",
		"a = :v AND attribute_type(a, :v)":        "Invalid attribute type name found; type: x, valid types: {N,BS,L,B,NULL,M,S,SS,NS,BOOL}",
		"a BETWEEN :v AND :w AND size(a, b) = :v": "The BETWEEN operator requires same data type for lower and upper bounds; lower bound operand: AttributeValue: {S:x}, upper bound operand: AttributeValue: {N:1}",
	} {
		for _, withItem := range []bool{false, true} {
			table, err := createPokemonTable()
			require.NoError(t, err)

			if withItem {
				_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: key()})
				require.NoError(t, err)
			}

			cond := text

			_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: key(), ConditionExpression: &cond, ExpressionAttributeValues: operandValues()})
			requireWriteValidationError(t, err, "Invalid ConditionExpression: "+want)

			_, err = table.Delete(&types.DeleteItemInput{TableName: &table.Name, Key: key(), ConditionExpression: &cond, ExpressionAttributeValues: operandValues()})
			requireWriteValidationError(t, err, "Invalid ConditionExpression: "+want)

			_, err = table.Update(&types.UpdateItemInput{
				TableName: &table.Name, Key: key(), UpdateExpression: "SET zz = :v", ConditionExpression: &cond, ExpressionAttributeValues: operandValues(),
			})
			requireWriteValidationError(t, err, "Invalid ConditionExpression: "+want)

			_, err = table.MatchConditionCheck(text, nil, operandValues(), key())
			require.Error(t, err, text)
			require.Contains(t, err.Error(), want)

			_, err = table.SearchData(onlyUsedPlaceholders(QueryInput{Scan: true, ScanIndexForward: true, FilterExpression: text, ExpressionAttributeValues: operandValues()}))
			require.ErrorContains(t, err, "Invalid FilterExpression: "+want)

			_, err = table.SearchData(onlyUsedPlaceholders(QueryInput{
				KeyConditionExpression: "id = :v AND " + text, ScanIndexForward: true, ExpressionAttributeValues: operandValues(),
			}))
			require.ErrorContains(t, err, "Invalid KeyConditionExpression: "+want)
		}
	}
}

type updateOperandCase struct {
	name   string
	update string
	cond   string
	values map[string]*types.Item
	want   string
}

// An update reads its actions from the last to the first, and reports the errors of its operands
// before the condition and before the size of its SET and ADD operands (#368, #343): ADD of a string,
// DELETE of anything but a set, and + on anything but numbers.
func TestUpdateRejectsOperandTypesBeforeTheConditionAndTheSize(t *testing.T) {
	big := &types.Item{S: new(strings.Repeat("y", itemSizeLimit+100))}

	const undefined = "An expression attribute value used in expression is not defined; attribute value: :zz"

	tests := []updateOperandCase{
		{"AddString", "ADD zz :v", "", nil, "Invalid UpdateExpression: " + operandAddType},
		{"AddStringBeforeCondition", "ADD zz :v", "attribute_exists(size(a))", nil, "Invalid UpdateExpression: " + operandAddType},
		{"AddStringBeforeConditionPlaceholder", "ADD zz :v", "a = :zz", nil, "Invalid UpdateExpression: " + operandAddType},
		{"AddStringBeforeSize", "ADD zz :big", "", map[string]*types.Item{":big": big}, "Invalid UpdateExpression: " + operandAddType},
		{"DeleteNumber", "DELETE zz :w", "size(a, b)", nil, "Invalid UpdateExpression: Incorrect operand type for operator or function; operator: DELETE, operand type: NUMBER, typeSet: ALLOWED_FOR_DELETE_OPERAND"},
		{"SumOfStrings", "SET zz = :v + :v", "size(size(a)) = :v", nil, "Invalid UpdateExpression: Incorrect operand type for operator or function; operator or function: +, operand type: S"},
		{"SumBeforeSize", "SET zz = :big + :w, zy = :big", "", map[string]*types.Item{":big": big}, "Invalid UpdateExpression: Incorrect operand type for operator or function; operator or function: +, operand type: S"},
		{"LastActionFirst", "SET zy = :zz ADD zz :v", "", nil, "Invalid UpdateExpression: " + operandAddType},
		{"FirstActionLast", "ADD zz :v SET zy = :zz", "", nil, "Invalid UpdateExpression: " + undefined},
		{"ConditionAfterAValidUpdate", "SET zz = :w", "size(size(a)) = :v", nil, "Invalid ConditionExpression: " + operandSizeType},
	}

	for _, tt := range tests {
		for _, withItem := range []bool{false, true} {
			t.Run(tt.name+"/"+itemState(withItem), func(t *testing.T) {
				requireUpdateOperandError(t, tt, withItem)
			})
		}
	}
}

func requireUpdateOperandError(t *testing.T, tt updateOperandCase, withItem bool) {
	t.Helper()

	table, err := createPokemonTable()
	require.NoError(t, err)

	if withItem {
		_, err = table.Put(&types.PutItemInput{TableName: &table.Name, Item: nkwItem()})
		require.NoError(t, err)
	}

	values := operandValues()
	maps.Copy(values, tt.values)

	in := &types.UpdateItemInput{TableName: &table.Name, Key: nkwItem(), UpdateExpression: tt.update, ExpressionAttributeValues: values}
	if tt.cond != "" {
		in.ConditionExpression = &tt.cond
	}

	_, err = table.Update(in)
	requireWriteValidationError(t, err, tt.want)

	// An update with an error of its own is not sized: the error is the one reported.
	require.NoError(t, table.validateUpdateLimits(in))
}
