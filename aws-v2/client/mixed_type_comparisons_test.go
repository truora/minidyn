package client

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// Two values of different types in a comparison are false, not an error, as in DynamoDB Local (#389):
// a condition fails with ConditionalCheckFailed and a filter skips the item.
func TestMixedTypeComparisonsAreFalse(t *testing.T) {
	ctx := context.Background()
	table := aws.String("keysz")
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}
	all := map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberS{Value: "x"}, ":w": &ddbtypes.AttributeValueMemberN{Value: "1"}, ":b": &ddbtypes.AttributeValueMemberB{Value: []byte("zz")}}

	for _, text := range []string{":w < :v", ":v <= :w", ":b > :w", ":v >= :b"} {
		values := map[string]ddbtypes.AttributeValue{}

		for name, v := range all {
			if strings.Contains(text, name) {
				values[name] = v
			}
		}

		client := operandTestClient(t, true)

		scan, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: table, FilterExpression: aws.String(text), ExpressionAttributeValues: values})
		require.NoError(t, err, text)
		require.Zero(t, scan.Count, text)

		query := map[string]ddbtypes.AttributeValue{":p": &ddbtypes.AttributeValueMemberS{Value: "p"}}
		for k, v := range values {
			query[k] = v
		}

		out, err := client.Query(ctx, &dynamodb.QueryInput{TableName: table, KeyConditionExpression: aws.String("pk = :p"), FilterExpression: aws.String(text), ExpressionAttributeValues: query})
		require.NoError(t, err, text)
		require.Zero(t, out.Count, text)

		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: keySizeItem(nil), ConditionExpression: aws.String(text), ExpressionAttributeValues: values})
		requireErrorMessagePrefix(t, err, "ConditionalCheckFailedException", "The conditional request failed")

		_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key, ConditionExpression: aws.String(text), ExpressionAttributeValues: values})
		requireErrorMessagePrefix(t, err, "ConditionalCheckFailedException", "The conditional request failed")

		_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: table, Key: key, UpdateExpression: aws.String("REMOVE zz"), ConditionExpression: aws.String(text), ExpressionAttributeValues: values,
		})
		requireErrorMessagePrefix(t, err, "ConditionalCheckFailedException", "The conditional request failed")
	}
}
