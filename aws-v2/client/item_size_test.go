package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// An item is at most 400 KB, 409600 bytes (#320). The texts are DynamoDB Local's: a put says
// "Item size has exceeded the maximum allowed size", an update "Item size to update has exceeded
// the maximum allowed size". The items of keySizeClient are pk "p" and sk "s" (6 bytes) and the
// attribute "x" (1 byte) with its value.
const (
	putItemSizeText    = "Item size has exceeded the maximum allowed size"
	updateItemSizeText = "Item size to update has exceeded the maximum allowed size"

	// itemAtLimit is the length of the value of "x" that makes an item of keySizeItem 409600 bytes.
	itemAtLimit = 409600 - 6 - 1
)

func TestItemSizeLimit(t *testing.T) {
	ctx := context.Background()
	client := keySizeClient(t)
	table := aws.String("keysz")
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}
	withX := func(n int) map[string]ddbtypes.AttributeValue {
		return keySizeItem(map[string]ddbtypes.AttributeValue{"x": keySizeS(n)})
	}
	stored := func(t *testing.T) int {
		t.Helper()

		out, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: table})
		require.NoError(t, err)

		return len(out.Items)
	}

	t.Run("PutItem", func(t *testing.T) {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: withX(itemAtLimit)})
		require.NoError(t, err, "an item of exactly 409600 bytes is stored")

		_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key})
		require.NoError(t, err)

		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: withX(itemAtLimit + 1)})
		requireErrorMessagePrefix(t, err, "ValidationException", putItemSizeText)
		require.Zero(t, stored(t), "a rejected item is not stored")

		// before the key, the placeholders and the condition
		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: table, Item: keySizeItem(map[string]ddbtypes.AttributeValue{"pk": keySizeS(2049), "x": keySizeS(itemAtLimit)}),
		})
		requireErrorMessagePrefix(t, err, "ValidationException", putItemSizeText)

		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: table, Item: withX(itemAtLimit + 1), ConditionExpression: aws.String("attribute_exists(zzz)"),
		})
		requireErrorMessagePrefix(t, err, "ValidationException", putItemSizeText)
	})

	t.Run("UpdateItem", func(t *testing.T) {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: withX(300000)})
		require.NoError(t, err)

		grow := func(n int) error {
			_, updateErr := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: key, UpdateExpression: aws.String("SET y = :v"),
				ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": keySizeS(n)},
			})

			return updateErr
		}

		// the stored item is 300007 bytes and "y" is 1 more
		const room = 409600 - 300007 - 1

		requireErrorMessagePrefix(t, grow(room+1), "ValidationException", updateItemSizeText)

		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key})
		require.NoError(t, err)
		require.NotContains(t, out.Item, "y", "a rejected update changes nothing")

		require.NoError(t, grow(room), "an item of exactly 409600 bytes is stored")

		_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key})
		require.NoError(t, err)
	})

	t.Run("BatchWriteItem", func(t *testing.T) {
		other := keySizeItem(map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "valid"}})
		put := func(item map[string]ddbtypes.AttributeValue) ddbtypes.WriteRequest {
			return ddbtypes.WriteRequest{PutRequest: &ddbtypes.PutRequest{Item: item}}
		}

		_, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{
			"keysz": {put(other), put(withX(itemAtLimit + 1))},
		}})
		requireErrorMessagePrefix(t, err, "ValidationException", putItemSizeText)
		require.Zero(t, stored(t), "the valid request of a rejected batch is not written")

		_, err = client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{"keysz": {put(withX(itemAtLimit))}}})
		require.NoError(t, err)

		_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key})
		require.NoError(t, err)
	})

	t.Run("TransactWriteItems", func(t *testing.T) {
		tx := func(items ...ddbtypes.TransactWriteItem) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})

			return err
		}
		put := func(item map[string]ddbtypes.AttributeValue) ddbtypes.TransactWriteItem {
			return ddbtypes.TransactWriteItem{Put: &ddbtypes.Put{TableName: table, Item: item}}
		}

		// a put over the limit fails the request, whatever the other items are
		valid := keySizeItem(map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "valid"}})
		err := tx(put(valid), put(withX(itemAtLimit+1)))
		requireErrorMessagePrefix(t, err, "ValidationException", putItemSizeText)
		require.Zero(t, stored(t))

		// before the items that come first are looked at: a failing condition check does not cancel it
		check := ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{
			TableName: table, Key: map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "q"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "q"}},
			ConditionExpression: aws.String("attribute_exists(pk)"),
		}}
		requireErrorMessagePrefix(t, tx(check, put(withX(itemAtLimit+1))), "ValidationException", putItemSizeText)

		require.NoError(t, tx(put(withX(itemAtLimit))))

		// an update that grows an item over the limit is the ValidationError reason of its item
		err = tx(ddbtypes.TransactWriteItem{Update: &ddbtypes.Update{
			TableName: table, Key: key, UpdateExpression: aws.String("SET y = :v"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": keySizeS(1)},
		}})
		requireCancelled(t, err, "ValidationError", updateItemSizeText)

		_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key})
		require.NoError(t, err)
	})
}
