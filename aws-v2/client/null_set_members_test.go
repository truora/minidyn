package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A Go caller cannot send a null set member: a nil []byte in a Binary Set goes over the wire as
// an empty one, so it is stored as an empty member rather than rejected as the null that a JSON
// null would be (#281).
func TestNilBinarySetMemberIsAnEmptyMember(t *testing.T) {
	ctx := context.Background()
	client := numberPrecisionClient(t)

	sets := map[string][][]byte{
		"nil member":   {nil},
		"empty member": {{}},
		"with another": {[]byte("a"), nil},
	}
	nilAt := map[string][]bool{"nil member": {true}, "empty member": {false}, "with another": {false, true}}

	for name, set := range sets {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: aws.String("numbers"),
			Item:      numberItemWith(&dynamodbtypes.AttributeValueMemberBS{Value: set}),
		})
		require.NoError(t, err, name)

		// the caller's slice is not rewritten by the call
		for i, isNil := range nilAt[name] {
			require.Equal(t, isNil, set[i] == nil, name)
		}

		_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: aws.String("numbers"), Key: numberPrecisionKey(), UpdateExpression: aws.String("SET y = :v"),
			ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberBS{Value: set}},
		})
		require.NoError(t, err, name)
	}
}

// Two members that are nil, or one nil and one empty, are the same empty member once sent, so
// the set has a duplicate.
func TestNilBinarySetMembersAreDuplicates(t *testing.T) {
	ctx := context.Background()
	client := numberPrecisionClient(t)

	for name, set := range map[string][][]byte{
		"two nil":         {nil, nil},
		"nil and empty":   {nil, {}},
		"empty and nil":   {{}, nil},
		"two empty":       {{}, {}},
		"nil after valid": {[]byte("a"), nil, nil},
	} {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: aws.String("numbers"),
			Item:      numberItemWith(&dynamodbtypes.AttributeValueMemberBS{Value: set}),
		})
		require.Error(t, err, name)
		require.Contains(t, err.Error(), "contains duplicates", name)
	}
}

const numberDigits38 = "12345678901234567890123456789012345678"

func numberAV(s string) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberN{Value: s}
}

func numberPrecisionClient(t *testing.T) *Client {
	t.Helper()

	client := NewClient()
	_, err := client.CreateTable(context.Background(), &dynamodb.CreateTableInput{
		TableName: aws.String("numbers"),
		KeySchema: []dynamodbtypes.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: dynamodbtypes.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: dynamodbtypes.KeyTypeRange},
		},
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: dynamodbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: dynamodbtypes.ScalarAttributeTypeN},
		},
		BillingMode: dynamodbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)

	return client
}

func numberPrecisionKey() map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{"pk": &dynamodbtypes.AttributeValueMemberS{Value: "a"}, "sk": numberAV(numberDigits38)}
}

func numberItemWith(attr dynamodbtypes.AttributeValue) map[string]dynamodbtypes.AttributeValue {
	item := numberPrecisionKey()
	item["x"] = attr

	return item
}
