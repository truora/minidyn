package client

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A Query that Limit stops returns a LastEvaluatedKey, as DynamoDB Local does (#153, #466),
// unless it ends on the inclusive end of a table's sort key range.
func TestQueryLastEvaluatedKeyFollowsLocal(t *testing.T) {
	c := require.New(t)
	client := setupClient(tableName)
	ctx := context.Background()
	str := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }
	attr := func(name string, typ dynamodbtypes.ScalarAttributeType) dynamodbtypes.AttributeDefinition {
		return dynamodbtypes.AttributeDefinition{AttributeName: aws.String(name), AttributeType: typ}
	}
	key := func(name string, typ dynamodbtypes.KeyType) dynamodbtypes.KeySchemaElement {
		return dynamodbtypes.KeySchemaElement{AttributeName: aws.String(name), KeyType: typ}
	}

	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String("ranges"),
		BillingMode: dynamodbtypes.BillingModePayPerRequest,
		KeySchema:   []dynamodbtypes.KeySchemaElement{key("pk", dynamodbtypes.KeyTypeHash), key("sk", dynamodbtypes.KeyTypeRange)},
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{
			attr("pk", "S"), attr("sk", "S"), attr("g", "S"), attr("gr", "S"),
		},
		GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{{
			IndexName:  aws.String("by-g"),
			KeySchema:  []dynamodbtypes.KeySchemaElement{key("g", dynamodbtypes.KeyTypeHash), key("gr", dynamodbtypes.KeyTypeRange)},
			Projection: &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll},
		}},
	})
	c.NoError(err)

	for _, sk := range []string{"a", "b", "c", "d", "e"} {
		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("ranges"), Item: map[string]dynamodbtypes.AttributeValue{
			"pk": str("p"), "sk": str(sk), "g": str("g"), "gr": str(sk),
		}})
		c.NoError(err)
	}

	cases := []struct {
		name     string
		index    string
		hash     string
		cond     string
		limit    int32
		forward  bool
		hasKey   bool
		lastItem string
	}{
		{"inclusive bound", "", "pk", "sk <= :b", 2, true, false, ""},
		{"inclusive bound backward", "", "pk", "sk >= :d", 2, false, false, ""},
		{"the other inclusive bound", "", "pk", "sk <= :b", 2, false, true, "a"},
		{"item left in the range", "", "pk", "sk <= :d", 2, true, true, "b"},
		{"item left in the range backward", "", "pk", "sk >= :b", 2, false, true, "d"},
		{"partition end", "", "pk", "sk >= :a", 5, true, true, "e"},
		{"index range end", "by-g", "g", "gr >= :a", 5, true, true, "e"},
		{"index inclusive bound", "by-g", "g", "gr <= :b", 2, true, true, "b"},
		{"index Limit above the count", "by-g", "g", "gr >= :a", 6, true, false, ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := &dynamodb.QueryInput{
				TableName:                 aws.String("ranges"),
				KeyConditionExpression:    aws.String(tc.hash + " = :h AND " + tc.cond),
				ExpressionAttributeNames:  nil,
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":h": str("p")},
				Limit:                     aws.Int32(tc.limit),
				ScanIndexForward:          aws.Bool(tc.forward),
			}

			// the operand of the condition: its letter follows the colon
			operand := tc.cond[strings.Index(tc.cond, ":")+1:]
			in.ExpressionAttributeValues[":"+operand] = str(operand)

			if tc.index != "" {
				in.IndexName = aws.String(tc.index)
				in.ExpressionAttributeValues[":h"] = str("g")
			}

			out, err := client.Query(ctx, in)
			require.NoError(t, err)

			if !tc.hasKey {
				require.Empty(t, out.LastEvaluatedKey)

				return
			}

			require.Equal(t, tc.lastItem, out.LastEvaluatedKey["sk"].(*dynamodbtypes.AttributeValueMemberS).Value)
		})
	}
}
