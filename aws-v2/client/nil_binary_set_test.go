package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A Binary Set that is a nil slice is an empty set on the wire and is rejected as one, with Local's
// text. The case stays from the empty set tests of the front end (#294).
func TestNilBinarySetIsAnEmptySet(t *testing.T) {
	client := numberPrecisionClient(t)

	_, err := client.PutItem(context.Background(), &dynamodb.PutItemInput{
		TableName: aws.String("numbers"), Item: numberItemWith(&dynamodbtypes.AttributeValueMemberBS{}),
	})
	require.ErrorContains(t, err, "One or more parameter values were invalid: Binary sets should not be empty")
}
