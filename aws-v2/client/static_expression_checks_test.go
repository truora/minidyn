package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A function that is not one, a function used where it is not allowed and a reserved word at any
// step of a path are rejected before an item is read (#338), on an empty table as on a full one:
// in the filter, the key condition and the projection of a Query and a Scan, in the projection of
// the reads, and in the expressions of the writes and a transaction's ConditionCheck.
func TestClientRejectsStaticExpressionErrorsBeforeReadingAnItem(t *testing.T) {
	const (
		invalid  = "Invalid function name; function: foo"
		sizeUse  = "The function is not allowed to be used this way in an expression; function: size"
		reserved = "Attribute name is a reserved keyword; reserved keyword: name"
	)

	ctx := context.Background()
	client := keySizeClient(t)
	table := aws.String("keysz")
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}
	v := map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberS{Value: "x"}}
	p := map[string]ddbtypes.AttributeValue{":p": &ddbtypes.AttributeValueMemberS{Value: "p"}}

	for _, withItem := range []bool{false, true} {
		if withItem {
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: keySizeItem(nil)})
			require.NoError(t, err)
		}

		_, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: table, FilterExpression: aws.String("foo(a)")})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid FilterExpression: "+invalid)

		_, err = client.Scan(ctx, &dynamodb.ScanInput{TableName: table, FilterExpression: aws.String("a = :v AND size(b)"), ExpressionAttributeValues: v})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid FilterExpression: "+sizeUse)

		_, err = client.Scan(ctx, &dynamodb.ScanInput{TableName: table, ProjectionExpression: aws.String("a, b.name")})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ProjectionExpression: "+reserved)

		_, err = client.Query(ctx, &dynamodb.QueryInput{
			TableName: table, KeyConditionExpression: aws.String("pk = :p"), FilterExpression: aws.String("a.name = :v"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":p": p[":p"], ":v": v[":v"]},
		})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid FilterExpression: "+reserved)

		_, err = client.Query(ctx, &dynamodb.QueryInput{
			TableName: table, KeyConditionExpression: aws.String("pk = :p AND foo(sk)"), ExpressionAttributeValues: p,
		})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid KeyConditionExpression: "+invalid)

		_, err = client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key, ProjectionExpression: aws.String("a[0].name")})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ProjectionExpression: "+reserved)

		_, err = client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
			"keysz": {Keys: []map[string]ddbtypes.AttributeValue{key}, ProjectionExpression: aws.String("a.name")},
		}})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ProjectionExpression: "+reserved)

		_, err = client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{
			{Get: &ddbtypes.Get{TableName: table, Key: key, ProjectionExpression: aws.String("a.name")}},
		}})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ProjectionExpression: "+reserved)

		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: table, Item: keySizeItem(nil), ConditionExpression: aws.String("attribute_not_exists(a) OR size(b)"),
		})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ConditionExpression: "+sizeUse)

		_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key, ConditionExpression: aws.String("foo(a)")})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ConditionExpression: "+invalid)

		_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: table, Key: key, UpdateExpression: aws.String("SET n = :v, a.name = :v"), ExpressionAttributeValues: v,
		})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid UpdateExpression: "+reserved)

		_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{{
			ConditionCheck: &ddbtypes.ConditionCheck{TableName: table, Key: key, ConditionExpression: aws.String("attribute_not_exists(a) OR foo(b)")},
		}}})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ConditionExpression: "+invalid)
	}
}
