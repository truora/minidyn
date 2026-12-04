package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
)

// A function that is not one, a function used where it is not allowed and a reserved word at any
// step of a path are rejected before an item is read (#338), on an empty table as on a full one:
// in the filter, the key condition and the projection of a Query and a Scan, in the projection of
// the reads, and in the expressions of the writes and a transaction's ConditionCheck.
func TestServerRejectsStaticExpressionErrorsBeforeReadingAnItem(t *testing.T) {
	const (
		invalid  = "Invalid function name; function: foo"
		sizeUse  = "The function is not allowed to be used this way in an expression; function: size"
		reserved = "Attribute name is a reserved keyword; reserved keyword: name"
	)

	ctx := context.Background()
	client := keySizeClient(t)
	table := aws.String("keysz")
	key := map[string]*AttributeValue{"pk": {S: aws.String("p")}, "sk": {S: aws.String("s")}}
	v := map[string]*AttributeValue{":v": {S: aws.String("x")}}
	p := map[string]*AttributeValue{":p": {S: aws.String("p")}}

	for _, withItem := range []bool{false, true} {
		if withItem {
			_, err := client.PutItem(ctx, &PutItemInput{TableName: table, Item: keySizeItem(nil)})
			require.NoError(t, err)
		}

		_, err := client.Scan(ctx, &ScanInput{TableName: table, FilterExpression: aws.String("foo(a)")})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid FilterExpression: "+invalid)

		_, err = client.Scan(ctx, &ScanInput{TableName: table, FilterExpression: aws.String("a = :v AND size(b)"), ExpressionAttributeValues: v})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid FilterExpression: "+sizeUse)

		_, err = client.Scan(ctx, &ScanInput{TableName: table, ProjectionExpression: aws.String("a, b.name")})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ProjectionExpression: "+reserved)

		_, err = client.Query(ctx, &QueryInput{
			TableName: table, KeyConditionExpression: aws.String("pk = :p"), FilterExpression: aws.String("a.name = :v"),
			ExpressionAttributeValues: map[string]*AttributeValue{":p": p[":p"], ":v": v[":v"]},
		})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid FilterExpression: "+reserved)

		_, err = client.Query(ctx, &QueryInput{
			TableName: table, KeyConditionExpression: aws.String("pk = :p AND foo(sk)"), ExpressionAttributeValues: p,
		})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid KeyConditionExpression: "+invalid)

		_, err = client.GetItem(ctx, &GetItemInput{TableName: table, Key: key, ProjectionExpression: aws.String("a[0].name")})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ProjectionExpression: "+reserved)

		_, err = client.BatchGetItem(ctx, &BatchGetItemInput{RequestItems: map[string]KeysAndAttributes{
			"keysz": {Keys: []map[string]*AttributeValue{key}, ProjectionExpression: aws.String("a.name")},
		}})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ProjectionExpression: "+reserved)

		_, err = client.TransactGetItems(ctx, &TransactGetItemsInput{TransactItems: []TransactGetItem{
			{Get: &Get{TableName: table, Key: key, ProjectionExpression: aws.String("a.name")}},
		}})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ProjectionExpression: "+reserved)

		_, err = client.PutItem(ctx, &PutItemInput{
			TableName: table, Item: keySizeItem(nil), ConditionExpression: aws.String("attribute_not_exists(a) OR size(b)"),
		})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ConditionExpression: "+sizeUse)

		_, err = client.DeleteItem(ctx, &DeleteItemInput{TableName: table, Key: key, ConditionExpression: aws.String("foo(a)")})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ConditionExpression: "+invalid)

		_, err = client.UpdateItem(ctx, &UpdateItemInput{
			TableName: table, Key: key, UpdateExpression: aws.String("SET n = :v, a.name = :v"), ExpressionAttributeValues: v,
		})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid UpdateExpression: "+reserved)

		_, err = client.TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: []TransactWriteItem{{
			ConditionCheck: &ConditionCheck{TableName: table, Key: key, ConditionExpression: aws.String("attribute_not_exists(a) OR foo(b)")},
		}}})
		requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ConditionExpression: "+invalid)
	}
}
