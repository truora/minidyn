package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// Real DynamoDB queries a table whose sort key is named CONVERT with it unescaped in the key
// condition (#467, record ItemConvertReserved).
func TestConvertCanNameASortKey(t *testing.T) {
	ctx := context.Background()
	cli := newSegmentTestClient(t)
	table := aws.String("convert-range")

	_, err := cli.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: table, BillingMode: ddbtypes.BillingModePayPerRequest,
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("CONVERT"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
		KeySchema: []ddbtypes.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash},
			{AttributeName: aws.String("CONVERT"), KeyType: ddbtypes.KeyTypeRange},
		},
	})
	require.NoError(t, err)

	s := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }
	_, err = cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: map[string]ddbtypes.AttributeValue{"pk": s("a"), "CONVERT": s("x")}})
	require.NoError(t, err)

	out, err := cli.Query(ctx, &dynamodb.QueryInput{
		TableName: table, KeyConditionExpression: aws.String("pk = :p AND CONVERT = :v"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":p": s("a"), ":v": s("x")},
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), out.Count)
}
