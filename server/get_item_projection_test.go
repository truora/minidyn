package server

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

func newRangedTable(t *testing.T) (*dynamodb.Client, func()) {
	t.Helper()

	ts := httptest.NewServer(NewServer())
	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()

	_, err := cli.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String("ranged"),
		KeySchema: []ddbtypes.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: ddbtypes.KeyTypeRange},
		},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
		BillingMode: ddbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)

	_, err = cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("ranged"), Item: map[string]ddbtypes.AttributeValue{
		"pk": &ddbtypes.AttributeValueMemberS{Value: "a"},
		"sk": &ddbtypes.AttributeValueMemberS{Value: "1"},
		"a": &ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{
			"b": &ddbtypes.AttributeValueMemberS{Value: "deep"}, "c": &ddbtypes.AttributeValueMemberS{Value: "other"},
		}},
		"l": &ddbtypes.AttributeValueMemberL{Value: []ddbtypes.AttributeValue{
			&ddbtypes.AttributeValueMemberS{Value: "first"}, &ddbtypes.AttributeValueMemberS{Value: "second"},
		}},
		"n": &ddbtypes.AttributeValueMemberS{Value: "named"},
	}})
	require.NoError(t, err)

	return cli, ts.Close
}

// BatchGetItem is the opposite of GetItem in DynamoDB: a key problem comes before the projection.
func TestServerBatchGetItemKeyBeforeProjection(t *testing.T) {
	const (
		emptyKey = "The AttributeValue for a key attribute cannot contain an empty string value. Key: sk"
		keyCount = "The number of conditions on the keys is invalid"
	)

	cli, closeFn := newRangedTable(t)
	defer closeFn()

	str := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }

	tests := []struct {
		name       string
		keys       []map[string]ddbtypes.AttributeValue
		projection string
		want       string
	}{
		{"empty key, undeclared name", []map[string]ddbtypes.AttributeValue{{"pk": str("a"), "sk": str("")}}, "#x", emptyKey},
		{"empty key, syntax error", []map[string]ddbtypes.AttributeValue{{"pk": str("a"), "sk": str("")}}, "l,,", emptyKey},
		{"missing range key, undeclared name", []map[string]ddbtypes.AttributeValue{{"pk": str("a")}}, "#x", keyCount},
		{"valid key, undeclared name", []map[string]ddbtypes.AttributeValue{{"pk": str("a"), "sk": str("1")}}, "#x", "Invalid ProjectionExpression: An expression attribute name used in the document path is not defined; attribute name: #x"},
		{"valid key, syntax error", []map[string]ddbtypes.AttributeValue{{"pk": str("a"), "sk": str("1")}}, "l,,", "Invalid ProjectionExpression: "},
		{"ok then empty key, undeclared name", []map[string]ddbtypes.AttributeValue{{"pk": str("a"), "sk": str("1")}, {"pk": str("a"), "sk": str("")}}, "#x", emptyKey},
		{"ok then empty key, syntax error", []map[string]ddbtypes.AttributeValue{{"pk": str("a"), "sk": str("1")}, {"pk": str("a"), "sk": str("")}}, "l,,", emptyKey},
		{"ok then missing range key, undeclared name", []map[string]ddbtypes.AttributeValue{{"pk": str("a"), "sk": str("1")}, {"pk": str("a")}}, "#x", keyCount},
		{"two valid keys, undeclared name", []map[string]ddbtypes.AttributeValue{{"pk": str("a"), "sk": str("1")}, {"pk": str("b"), "sk": str("2")}}, "#x", "Invalid ProjectionExpression: An expression attribute name used in the document path is not defined; attribute name: #x"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := cli.BatchGetItem(context.Background(), &dynamodb.BatchGetItemInput{
				RequestItems: map[string]ddbtypes.KeysAndAttributes{
					"ranged": {Keys: tt.keys, ProjectionExpression: aws.String(tt.projection)},
				},
			})

			require.ErrorContains(t, err, "ValidationException")
			require.ErrorContains(t, err, tt.want)
		})
	}
}
