package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const (
	nestedKeyText      = "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: "
	tableKeyUpdateText = "One or more parameter values were invalid: Cannot update attribute pk. This attribute is part of the key"
)

// A nested path on a key attribute of the table or of an index is rejected in the condition of a
// write and in an update expression (#322), on the direct operations and on the members of a
// TransactWriteItems; a ConditionCheck evaluates its condition instead. A nested target on the
// table's key is the ValidationError cancellation reason of a transaction item.
func TestWritesRejectNestedKeyPaths(t *testing.T) {
	ctx := context.Background()
	client := keySizeClient(t)
	table := aws.String("keysz")
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}
	v := map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberS{Value: "x"}}

	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: keySizeItem(nil)})
	require.NoError(t, err)

	tx := func(item ddbtypes.TransactWriteItem) error {
		_, txErr := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{item}})

		return txErr
	}

	for cond, want := range map[string]string{
		"attribute_exists(pk.x)":              nestedKeyText + "Key: pk",
		"attribute_not_exists(l[0])":          nestedKeyText + "IndexKey: l",
		"attribute_exists(g.x)":               nestedKeyText + "IndexKey: g",
		"attribute_exists(g.x) AND l[1] = :v": nestedKeyText + "IndexKey: l",
	} {
		vals := map[string]ddbtypes.AttributeValue(nil)
		if cond == "attribute_exists(g.x) AND l[1] = :v" {
			vals = v
		}

		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: table, Item: keySizeItem(nil), ConditionExpression: aws.String(cond), ExpressionAttributeValues: vals,
		})
		requireErrorMessagePrefix(t, err, "ValidationException", want)

		_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
			TableName: table, Key: key, ConditionExpression: aws.String(cond), ExpressionAttributeValues: vals,
		})
		requireErrorMessagePrefix(t, err, "ValidationException", want)

		uvals := map[string]ddbtypes.AttributeValue{":w": &ddbtypes.AttributeValueMemberS{Value: "w"}}
		if vals != nil {
			uvals[":v"] = v[":v"]
		}

		_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: table, Key: key, UpdateExpression: aws.String("SET n = :w"), ConditionExpression: aws.String(cond),
			ExpressionAttributeValues: uvals,
		})
		requireErrorMessagePrefix(t, err, "ValidationException", want)

		requireErrorMessagePrefix(t, tx(ddbtypes.TransactWriteItem{Put: &ddbtypes.Put{
			TableName: table, Item: keySizeItem(nil), ConditionExpression: aws.String(cond), ExpressionAttributeValues: vals,
		}}), "ValidationException", want)
		requireErrorMessagePrefix(t, tx(ddbtypes.TransactWriteItem{Delete: &ddbtypes.Delete{
			TableName: table, Key: key, ConditionExpression: aws.String(cond), ExpressionAttributeValues: vals,
		}}), "ValidationException", want)
	}

	// a ConditionCheck evaluates the condition
	require.NoError(t, tx(ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{
		TableName: table, Key: key, ConditionExpression: aws.String("attribute_not_exists(l[0])"),
	}}))
	requireCancelled(t, tx(ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{
		TableName: table, Key: key, ConditionExpression: aws.String("attribute_exists(pk.x)"),
	}}), "ConditionalCheckFailed", "The conditional request failed.")

	// update expressions
	for update, want := range map[string]string{
		"SET g.x = :v":                     nestedKeyText + "IndexKey: g",
		"SET l[0] = :v":                    nestedKeyText + "IndexKey: l",
		"REMOVE g.x":                       nestedKeyText + "IndexKey: g",
		"SET zz = if_not_exists(gs.x, :v)": nestedKeyText + "IndexKey: gs",
		"SET zz = if_not_exists(pk.x, :v)": nestedKeyText + "Key: pk",
		"SET g.x = :v, zz = l.y":           nestedKeyText + "IndexKey: l",
	} {
		in := &dynamodb.UpdateItemInput{TableName: table, Key: key, UpdateExpression: aws.String(update), ExpressionAttributeValues: v}
		if update == "REMOVE g.x" {
			in.ExpressionAttributeValues = nil
		}

		_, err = client.UpdateItem(ctx, in)
		requireErrorMessagePrefix(t, err, "ValidationException", want)

		requireErrorMessagePrefix(t, tx(ddbtypes.TransactWriteItem{Update: &ddbtypes.Update{
			TableName: table, Key: key, UpdateExpression: in.UpdateExpression, ExpressionAttributeValues: in.ExpressionAttributeValues,
		}}), "ValidationException", want)
	}

	// a nested target on the table's key
	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: table, Key: key, UpdateExpression: aws.String("SET pk.x = :v"), ExpressionAttributeValues: v,
	})
	requireErrorMessagePrefix(t, err, "ValidationException", tableKeyUpdateText)
	requireCancelled(t, tx(ddbtypes.TransactWriteItem{Update: &ddbtypes.Update{
		TableName: table, Key: key, UpdateExpression: aws.String("SET pk.x = :v"), ExpressionAttributeValues: v,
	}}), "ValidationError", tableKeyUpdateText)
}

const operandCountText = "Invalid ConditionExpression: Incorrect number of operands for operator or function; operator or function: begins_with, number of operands: 1"

// The operand count of the condition is checked before the nested key paths of the condition and
// of the update, whatever the write.
func TestWritesCheckConditionOperandCountBeforeNestedKeyPaths(t *testing.T) {
	ctx := context.Background()
	client := keySizeClient(t)
	table := aws.String("keysz")
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}
	v := map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberS{Value: "x"}}

	for cond, update := range map[string]string{
		"begins_with(a)": "SET g.x = :v",
		"attribute_exists(g.x) AND begins_with(a)": "SET n = :v",
		"begins_with(a) AND attribute_exists(g.x)": "SET pk.x = :v",
	} {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: keySizeItem(nil), ConditionExpression: aws.String(cond)})
		requireErrorMessagePrefix(t, err, "ValidationException", operandCountText)

		_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key, ConditionExpression: aws.String(cond)})
		requireErrorMessagePrefix(t, err, "ValidationException", operandCountText)

		_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: table, Key: key, UpdateExpression: aws.String(update), ConditionExpression: aws.String(cond), ExpressionAttributeValues: v,
		})
		requireErrorMessagePrefix(t, err, "ValidationException", operandCountText)

		// a transaction member is an error of the request too, never a cancellation reason
		_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{{Update: &ddbtypes.Update{
			TableName: table, Key: key, UpdateExpression: aws.String(update), ConditionExpression: aws.String(cond), ExpressionAttributeValues: v,
		}}}})
		requireErrorMessagePrefix(t, err, "ValidationException", operandCountText)
	}
}

// A table key target in a transaction item is its ValidationError reason, and the items before
// it are rolled back with it.
func TestTransactionRollsBackBeforeTableKeyTarget(t *testing.T) {
	ctx := context.Background()
	client := keySizeClient(t)
	table := aws.String("keysz")
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}
	other := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "q"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}
	v := map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberS{Value: "x"}}

	_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{
		{Put: &ddbtypes.Put{TableName: table, Item: keySizeItem(nil)}},
		{Update: &ddbtypes.Update{
			TableName: table, Key: other, UpdateExpression: aws.String("SET pk.x = :v"),
			ConditionExpression: aws.String("attribute_exists(a)"), ExpressionAttributeValues: v,
		}},
	}})

	var tce *ddbtypes.TransactionCanceledException

	require.ErrorAs(t, err, &tce)
	require.Len(t, tce.CancellationReasons, 2)
	require.Equal(t, "None", aws.ToString(tce.CancellationReasons[0].Code))
	require.Equal(t, "ValidationError", aws.ToString(tce.CancellationReasons[1].Code))
	require.Equal(t, tableKeyUpdateText, aws.ToString(tce.CancellationReasons[1].Message))

	got, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key})
	require.NoError(t, err)
	require.Empty(t, got.Item)
}
