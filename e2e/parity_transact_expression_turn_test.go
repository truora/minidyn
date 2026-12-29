package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// DynamoDB Local walks the items of a TransactWriteItems in request order and, for each, checks the
// item's own expressions (their syntax, functions, reserved words, placeholders, the targets of an
// update that overlap) and then the names and values no expression uses (#243, #444). The tables, the
// keys of the items and ReturnValuesOnConditionCheckFailure come after the walk of every item. A
// ReturnValuesOnConditionCheckFailure outside ALL_OLD and NONE is checked per item by minidyn and not by
// Local (see "Intentional divergences" in e2e/README.md); a request that sends one next to a problem
// of the walk gets the problem of the walk from Local. minidyn reports the value of an item before that
// item's expressions, as real DynamoDB does (#463).

func titCheck(table, cond string, names map[string]string, rv dynamodbtypes.ReturnValuesOnConditionCheckFailure) dynamodbtypes.TransactWriteItem {
	return dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
		TableName: aws.String(table), Key: capacityKey("k1"), ConditionExpression: aws.String(cond),
		ExpressionAttributeNames: names, ReturnValuesOnConditionCheckFailure: rv,
	}}
}

func titTransact(items ...dynamodbtypes.TransactWriteItem) func(t *testing.T, client *dynamodb.Client) string {
	return func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		ctx := context.Background()
		parityCreatePokemonTable(ctx, t, client)

		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})

		return fuzzErrString(err)
	}
}

func TestE2E_TransactItemExpressionsInTheItemsTurn(t *testing.T) {
	ahead := map[string]enumAhead{
		"SameItemBadRVOCCFUnused":   {enumOne(enumOnConditionFailure("FOO", "transactItems.1.member.conditionCheck.returnValuesOnConditionCheckFailure")), "api error ValidationException: Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"},
		"SameItemBadRVOCCFSyntax":   {enumOne(enumOnConditionFailure("FOO", "transactItems.1.member.conditionCheck.returnValuesOnConditionCheckFailure")), "api error ValidationException: Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"= \""},
		"Item0BadRVOCCFItem1Unused": {enumOne(enumOnConditionFailure("FOO", "transactItems.1.member.conditionCheck.returnValuesOnConditionCheckFailure")), "api error ValidationException: Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"},
		"Item0BadRVOCCFItem1Syntax": {enumOne(enumOnConditionFailure("FOO", "transactItems.1.member.conditionCheck.returnValuesOnConditionCheckFailure")), "api error ValidationException: Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"= \""},
	}

	const table = parityPokemonTable

	unused := map[string]string{"#u": "u"}
	valid := "attribute_exists(id)"
	badRVOCCF := dynamodbtypes.ReturnValuesOnConditionCheckFailure("FOO")
	badNumber := dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
		TableName: aws.String(table),
		Item:      map[string]dynamodbtypes.AttributeValue{"id": capacityStrValue("k2"), "n": &dynamodbtypes.AttributeValueMemberN{Value: "abc"}},
	}}
	updateSyntax := func(names map[string]string) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
			TableName: aws.String(table), Key: capacityKey("k1"), UpdateExpression: aws.String("SET a = "), ExpressionAttributeNames: names,
		}}
	}
	updateOverlap := dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
		TableName: aws.String(table), Key: capacityKey("k1"), UpdateExpression: aws.String("SET a = :v, a.b = :v"),
		ExpressionAttributeNames:  unused,
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": capacityStrValue("x")},
	}}

	tests := []struct {
		name  string
		items []dynamodbtypes.TransactWriteItem
	}{
		// the syntax of an item comes before the unused name of the next one, and before its own
		{"Item0SyntaxItem1Unused", []dynamodbtypes.TransactWriteItem{titCheck(table, "id = ", nil, ""), titCheck(table, valid, unused, "")}},
		{"SameItemUpdateSyntaxUnused", []dynamodbtypes.TransactWriteItem{updateSyntax(unused)}},
		{"SameItemConditionSyntaxUnused", []dynamodbtypes.TransactWriteItem{titCheck(table, "id = ", unused, "")}},
		{"Item0FineItem1SyntaxUnused", []dynamodbtypes.TransactWriteItem{titCheck(table, valid, nil, ""), titCheck(table, "id = ", unused, "")}},
		{"Item0FineItem1UpdateSyntaxUnused", []dynamodbtypes.TransactWriteItem{titCheck(table, valid, nil, ""), updateSyntax(unused)}},
		{"Item0UnusedItem1Syntax", []dynamodbtypes.TransactWriteItem{titCheck(table, valid, unused, ""), titCheck(table, "id = ", nil, "")}},
		{"Item0OverlapUnusedItem1Empty", []dynamodbtypes.TransactWriteItem{updateOverlap, {}}},
		{"Item0FineItem1OverlapUnused", []dynamodbtypes.TransactWriteItem{titCheck(table, valid, nil, ""), updateOverlap}},
		// the walk comes before the tables, the numbers of later items and RVOCCF
		{"Item0MissingTableItem1Unused", []dynamodbtypes.TransactWriteItem{titCheck("nosuch", valid, nil, ""), titCheck(table, valid, unused, "")}},
		{"Item0MissingTableItem1Syntax", []dynamodbtypes.TransactWriteItem{titCheck("nosuch", valid, nil, ""), titCheck(table, "id = ", nil, "")}},
		{"Item0SyntaxItem1MissingTable", []dynamodbtypes.TransactWriteItem{titCheck(table, "id = ", nil, ""), titCheck("nosuch", valid, nil, "")}},
		{"OneItemMissingTableUnused", []dynamodbtypes.TransactWriteItem{titCheck("nosuch", valid, unused, "")}},
		{"OneItemMissingTableSyntax", []dynamodbtypes.TransactWriteItem{titCheck("nosuch", "id = ", nil, "")}},
		{"Item0UnusedItem1NumberAbc", []dynamodbtypes.TransactWriteItem{titCheck(table, valid, unused, ""), badNumber}},
		{"Item0SyntaxItem1NumberAbc", []dynamodbtypes.TransactWriteItem{titCheck(table, "id = ", nil, ""), badNumber}},
		{"SameItemBadRVOCCFUnused", []dynamodbtypes.TransactWriteItem{titCheck(table, valid, unused, badRVOCCF)}},
		{"SameItemBadRVOCCFSyntax", []dynamodbtypes.TransactWriteItem{titCheck(table, "id = ", nil, badRVOCCF)}},
		{"Item0BadRVOCCFItem1Unused", []dynamodbtypes.TransactWriteItem{titCheck(table, valid, nil, badRVOCCF), titCheck(table, valid, unused, "")}},
		{"Item0BadRVOCCFItem1Syntax", []dynamodbtypes.TransactWriteItem{titCheck(table, valid, nil, badRVOCCF), titCheck(table, "id = ", nil, "")}},
		{"Item0UnusedItem1BadRVOCCF", []dynamodbtypes.TransactWriteItem{titCheck(table, valid, unused, ""), titCheck(table, valid, nil, badRVOCCF)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { runEnumOrder(t, ahead, tt.name, "", titTransact(tt.items...)) })
	}
}
