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

	for name, set := range map[string][][]byte{
		"nil member":   {nil},
		"empty member": {{}},
		"with another": {[]byte("a"), nil},
	} {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: aws.String("numbers"),
			Item:      numberItemWith(&dynamodbtypes.AttributeValueMemberBS{Value: set}),
		})
		require.NoError(t, err, name)

		_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: aws.String("numbers"), Key: numberPrecisionKey(), UpdateExpression: aws.String("SET y = :v"),
			ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberBS{Value: set}},
		})
		require.NoError(t, err, name)
	}
}
