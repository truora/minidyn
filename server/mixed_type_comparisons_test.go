package server

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
)

// Two values of different types in a comparison are false, not an error, as in DynamoDB Local (#389):
// a condition fails with ConditionalCheckFailed and a filter skips the item.
func TestServerMixedTypeComparisonsAreFalse(t *testing.T) {
	ctx := context.Background()
	table := aws.String("keysz")
	key := map[string]*AttributeValue{"pk": {S: aws.String("p")}, "sk": {S: aws.String("s")}}
	all := map[string]*AttributeValue{":v": {S: aws.String("x")}, ":w": {N: aws.String("1")}, ":b": {B: []byte("zz")}}

	for _, text := range []string{":w < :v", ":v <= :w", ":b > :w", ":v >= :b"} {
		values := map[string]*AttributeValue{}

		for name, v := range all {
			if strings.Contains(text, name) {
				values[name] = v
			}
		}

		client := operandTestClient(t, true)

		scan, err := client.Scan(ctx, &ScanInput{TableName: table, FilterExpression: aws.String(text), ExpressionAttributeValues: values})
		require.NoError(t, err, text)
		require.Zero(t, scan.Count, text)

		query := map[string]*AttributeValue{":p": {S: aws.String("p")}}
		for k, v := range values {
			query[k] = v
		}

		out, err := client.Query(ctx, &QueryInput{TableName: table, KeyConditionExpression: aws.String("pk = :p"), FilterExpression: aws.String(text), ExpressionAttributeValues: query})
		require.NoError(t, err, text)
		require.Zero(t, out.Count, text)

		_, err = client.PutItem(ctx, &PutItemInput{TableName: table, Item: keySizeItem(nil), ConditionExpression: aws.String(text), ExpressionAttributeValues: values})
		requireErrorMessagePrefix(t, err, "ConditionalCheckFailedException", "The conditional request failed")

		_, err = client.DeleteItem(ctx, &DeleteItemInput{TableName: table, Key: key, ConditionExpression: aws.String(text), ExpressionAttributeValues: values})
		requireErrorMessagePrefix(t, err, "ConditionalCheckFailedException", "The conditional request failed")

		_, err = client.UpdateItem(ctx, &UpdateItemInput{
			TableName: table, Key: key, UpdateExpression: aws.String("REMOVE zz"), ConditionExpression: aws.String(text), ExpressionAttributeValues: values,
		})
		requireErrorMessagePrefix(t, err, "ConditionalCheckFailedException", "The conditional request failed")
	}
}
