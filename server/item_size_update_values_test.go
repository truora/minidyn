package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// Before it looks at the item, UpdateItem adds up the target names and the values of the SET and
// ADD actions, and rejects the update when the sum is over 409600 bytes by itself (#343). It does so
// ahead of the condition, the unused names and values and ReturnValuesOnConditionCheckFailure, and in
// a TransactWriteItems it is an error of the whole request, not a cancellation reason.
func TestUpdateOperandsSizeLimit(t *testing.T) {
	ctx := context.Background()
	client := keySizeClient(t)
	table := aws.String("keysz")
	key := map[string]*AttributeValue{"pk": {S: aws.String("p")}, "sk": {S: aws.String("s")}}
	failing := aws.String("attribute_exists(zzz)")

	update := func(vals map[string]*AttributeValue, mod func(*UpdateItemInput)) error {
		in := &UpdateItemInput{
			TableName: table, Key: key, UpdateExpression: aws.String("SET n = :v"), ConditionExpression: failing, ExpressionAttributeValues: vals,
		}
		if mod != nil {
			mod(in)
		}

		_, err := client.UpdateItem(ctx, in)

		return err
	}
	value := func(n int) map[string]*AttributeValue { return map[string]*AttributeValue{":v": keySizeS(n)} }

	// the name and the value are 409600 bytes: the condition decides; one more byte and it is not looked at
	requireErrorMessagePrefix(t, update(value(409599), nil), "ConditionalCheckFailedException", "The conditional request failed")
	requireErrorMessagePrefix(t, update(value(409600), nil), "ValidationException", updateItemSizeText)

	// ahead of the unused names and values, the condition and ReturnValuesOnConditionCheckFailure
	requireErrorMessagePrefix(t, update(value(409600), func(in *UpdateItemInput) {
		in.ExpressionAttributeNames = map[string]string{"#a": "x"}
	}), "ValidationException", updateItemSizeText)

	both := value(409600)
	both[":w"] = &AttributeValue{S: aws.String("")}
	requireErrorMessagePrefix(t, update(both, nil), "ValidationException", updateItemSizeText)

	requireErrorMessagePrefix(t, update(value(409600), func(in *UpdateItemInput) { in.ConditionExpression = aws.String("a b") }), "ValidationException", updateItemSizeText)
	requireErrorMessagePrefix(t, update(value(409600), func(in *UpdateItemInput) {
		in.ReturnValuesOnConditionCheckFailure = "ALL_OLD"
	}), "ValidationException", updateItemSizeText)
	requireErrorMessagePrefix(t, update(value(409600), func(in *UpdateItemInput) {
		in.ReturnValuesOnConditionCheckFailure = "X"
	}), "ValidationException", updateItemSizeText)

	// after the update expression's own errors
	requireErrorMessagePrefix(t, update(value(409600), func(in *UpdateItemInput) { in.UpdateExpression = aws.String("SET n = :v :v") }),
		"ValidationException", "Invalid UpdateExpression: Syntax error; token: \":v\", near: \":v :v\"")
	requireErrorMessagePrefix(t, update(value(409600), func(in *UpdateItemInput) { in.UpdateExpression = aws.String("SET n = :v, x = :u") }),
		"ValidationException", "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :u")

	// the sum is of the actions: two values of 204800 bytes each, a name of 1 byte each
	two := map[string]*AttributeValue{":v": keySizeS(204799), ":w": keySizeS(204799)}
	requireErrorMessagePrefix(t, update(two, func(in *UpdateItemInput) { in.UpdateExpression = aws.String("SET a = :v, b = :w") }),
		"ConditionalCheckFailedException", "The conditional request failed")

	two[":w"] = keySizeS(204800)
	requireErrorMessagePrefix(t, update(two, func(in *UpdateItemInput) { in.UpdateExpression = aws.String("SET a = :v, b = :w") }),
		"ValidationException", updateItemSizeText)

	// REMOVE and DELETE count nothing
	requireErrorMessagePrefix(t, update(map[string]*AttributeValue{":v": {SS: []*string{aws.String(string(make([]byte, 409600)))}}},
		func(in *UpdateItemInput) { in.UpdateExpression = aws.String("DELETE n :v") }), "ConditionalCheckFailedException", "The conditional request failed")

	t.Run("TransactWriteItems", func(t *testing.T) {
		tx := func(items ...TransactWriteItem) error {
			_, err := client.TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: items})

			return err
		}
		updateItem := func(n int) TransactWriteItem {
			return TransactWriteItem{Update: &Update{
				TableName: table, Key: key, UpdateExpression: aws.String("SET n = :v"), ConditionExpression: failing, ExpressionAttributeValues: value(n),
			}}
		}
		check := TransactWriteItem{ConditionCheck: &ConditionCheck{
			TableName: table, Key: map[string]*AttributeValue{"pk": {S: aws.String("q")}, "sk": {S: aws.String("q")}},
			ConditionExpression: aws.String("attribute_exists(pk)"),
		}}

		// the item's own condition cancels the transaction
		requireCancelled(t, tx(updateItem(409599)), "ConditionalCheckFailed", "The conditional request failed")

		// over the limit by itself it fails the whole request: ahead of a failing condition, a failing check before it
		requireErrorMessagePrefix(t, tx(updateItem(409600)), "ValidationException", updateItemSizeText)
		requireErrorMessagePrefix(t, tx(check, updateItem(409600)), "ValidationException", updateItemSizeText)

		// in the order of the items
		bad := TransactWriteItem{Put: &Put{TableName: table, Item: keySizeItem(map[string]*AttributeValue{"x": {N: aws.String("abc")}})}}
		requireErrorMessagePrefix(t, tx(updateItem(409600), bad), "ValidationException", updateItemSizeText)
		requireErrorMessagePrefix(t, tx(bad, updateItem(409600)), "ValidationException", "A value provided cannot be converted into a number")
	})
}
