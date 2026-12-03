package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A non-empty set as the value of a key attribute is an invalid attribute value, as it is for
// Local, and not a type mismatch (#315).

var setKeyCases = []struct {
	name string
	av   dynamodbtypes.AttributeValue
}{
	{"SS", &dynamodbtypes.AttributeValueMemberSS{Value: []string{"a"}}},
	{"NS", &dynamodbtypes.AttributeValueMemberNS{Value: []string{"1"}}},
	{"BS", &dynamodbtypes.AttributeValueMemberBS{Value: [][]byte{{1}}}},
}

func TestSetKeyValueIsAnInvalidAttributeValueType(t *testing.T) {
	const want = "Invalid attribute value type"

	ctx := context.Background()
	table := aws.String("numbers")

	for _, tc := range setKeyCases {
		t.Run(tc.name, func(t *testing.T) {
			client := numberPrecisionClient(t)
			// a set as the range key and as the hash key
			for _, key := range []map[string]dynamodbtypes.AttributeValue{
				{"pk": &dynamodbtypes.AttributeValueMemberS{Value: "a"}, "sk": tc.av},
				{"pk": tc.av, "sk": numberAV("1")},
			} {
				_, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key})
				require.Equal(t, want, setMessage(t, err), "GetItem")

				_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key})
				require.Equal(t, want, setMessage(t, err), "DeleteItem")

				_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName: table, Key: key, UpdateExpression: aws.String("SET y = :one"),
					ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":one": numberAV("1")},
				})
				require.Equal(t, want, setMessage(t, err), "UpdateItem")

				_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: key})
				require.Equal(t, want, setMessage(t, err), "PutItem")

				_, err = client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
					"numbers": {Keys: []map[string]dynamodbtypes.AttributeValue{key}},
				}})
				require.Equal(t, want, setMessage(t, err), "BatchGetItem")

				_, err = client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
					"numbers": {{PutRequest: &dynamodbtypes.PutRequest{Item: key}}},
				}})
				require.Equal(t, want, setMessage(t, err), "BatchWriteItem put")

				_, err = client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
					"numbers": {{DeleteRequest: &dynamodbtypes.DeleteRequest{Key: key}}},
				}})
				require.Equal(t, want, setMessage(t, err), "BatchWriteItem delete")

				_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
					{Put: &dynamodbtypes.Put{TableName: table, Item: key}},
				}})
				require.Equal(t, want, setMessage(t, err), "TransactWriteItems put")

				_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
					{Delete: &dynamodbtypes.Delete{TableName: table, Key: key}},
				}})
				require.Equal(t, want, setMessage(t, err), "TransactWriteItems delete")

				_, err = client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{
					{Get: &dynamodbtypes.Get{TableName: table, Key: key}},
				}})
				require.Equal(t, want, setMessage(t, err), "TransactGetItems")
			}
		})
	}
}

// A key of another scalar type than the table declares stays a type mismatch, and an
// ExclusiveStartKey with a set is the start key error.
func TestSetKeyOrderAmongTheOtherKeyChecks(t *testing.T) {
	ctx := context.Background()
	client := numberPrecisionClient(t)
	table := aws.String("numbers")
	set := &dynamodbtypes.AttributeValueMemberSS{Value: []string{"a"}}
	str := &dynamodbtypes.AttributeValueMemberS{Value: "a"}

	get := func(key map[string]dynamodbtypes.AttributeValue) string {
		_, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key})

		return setMessage(t, err)
	}

	require.Equal(t, "One or more parameter values were invalid: Type mismatch for key",
		get(map[string]dynamodbtypes.AttributeValue{"pk": numberAV("1"), "sk": set}), "hash key of the wrong scalar type comes first")
	require.Equal(t, "Invalid attribute value type",
		get(map[string]dynamodbtypes.AttributeValue{"pk": set, "sk": str}), "hash key set comes before the range key type")
	require.Equal(t, "Invalid attribute value type",
		get(map[string]dynamodbtypes.AttributeValue{"pk": str, "sk": set}))

	_, err := client.Query(ctx, &dynamodb.QueryInput{
		TableName: table, KeyConditionExpression: aws.String("pk = :p"),
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":p": str},
		ExclusiveStartKey:         map[string]dynamodbtypes.AttributeValue{"pk": str, "sk": set},
	})
	require.Equal(t, "Type mismatch for attribute to update", setMessage(t, err))
}
