package client

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// The aws-v2 client answers with real DynamoDB's texts as the HTTP server does (#472): a
// standalone write takes the prefix that a batch and a transaction do not.
func TestClientErrorTextsAsRecorded(t *testing.T) {
	const (
		notANumber = "The parameter cannot be converted to a numeric value: abc"
		tooLong    = "Attribute name is too large, must be less than 65536 bytes"
		detected   = "1 validation error detected: "
	)

	ctx := context.Background()
	client := numberPrecisionClient(t)
	table := aws.String("numbers")
	bad := map[string]dynamodbtypes.AttributeValue{":v": numberAV("abc")}
	item := numberItemWith(numberAV("abc"))

	text := func(err error) string {
		t.Helper()

		var apiErr smithy.APIError

		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, "ValidationException", apiErr.ErrorCode())

		msg, _, _ := strings.Cut(apiErr.ErrorMessage(), " | ")

		return msg
	}

	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: item})
	require.Equal(t, detected+notANumber, text(err))

	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: table, Key: numberPrecisionKey(), UpdateExpression: aws.String("SET y = :v"), ExpressionAttributeValues: bad,
	})
	require.Equal(t, detected+notANumber, text(err))

	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: table, Key: numberPrecisionKey(), UpdateExpression: aws.String("SET #t = :v"),
		ExpressionAttributeNames:  map[string]string{"#t": strings.Repeat("n", 65536)},
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": numberAV("1")},
	})
	require.Equal(t, detected+tooLong+" for key #t", text(err))

	_, err = client.Scan(ctx, &dynamodb.ScanInput{TableName: table, FilterExpression: aws.String("y = :v"), ExpressionAttributeValues: bad})
	require.Equal(t, notANumber, text(err))

	_, err = client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
		"numbers": {{PutRequest: &dynamodbtypes.PutRequest{Item: item}}},
	}})
	require.Equal(t, notANumber, text(err))

	put := []dynamodbtypes.TransactWriteItem{{Put: &dynamodbtypes.Put{TableName: table, Item: item}}}

	_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: put})
	require.Equal(t, notANumber, text(err))

	_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: put, ClientRequestToken: aws.String("")})
	require.Equal(t, detected+"Value at 'ClientRequestToken' failed to satisfy constraint: Member must have length greater than or equal to 1", text(err))
}
