package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// DynamoDB Local validates the UpdateExpression in full before the ConditionExpression, and
// reports an undeclared name or an undefined value ahead of an unused one (#296). The same
// request on UpdateItem and on a TransactWriteItems Update.
func TestUpdateExpressionIsValidatedBeforeTheCondition(t *testing.T) {
	const (
		rangeErr       = "Invalid UpdateExpression: List index is not within the allowable range; index: [2147483648]"
		undefinedValue = "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :uv"
		undeclared     = "Invalid UpdateExpression: An expression attribute name used in the document path is not defined; attribute name: #un"
	)

	x := &dynamodbtypes.AttributeValueMemberS{Value: "x"}
	values := map[string]dynamodbtypes.AttributeValue{":v": x, ":c": x}
	onlyC := map[string]dynamodbtypes.AttributeValue{":c": x}

	tests := map[string]struct {
		update, condition string
		names             map[string]string
		values            map[string]dynamodbtypes.AttributeValue
		want              string
	}{
		"range beats a condition placeholder index": {"SET l[2147483648] = :v", "l[:i] = :c", nil, values, rangeErr},
		"undefined value beats a condition range":   {"SET a = :uv", "l[2147483648] = :c", nil, values, undefinedValue},
		"undefined value beats an undeclared name":  {"SET a = :uv", "attribute_exists(#cn)", nil, values, undefinedValue},
		"undeclared name beats a condition syntax":  {"SET #un = :v", "l[:i] = :c", nil, values, undeclared},
		"undeclared name beats an unused value": {
			"SET #un = :v", "a = :c", nil, map[string]dynamodbtypes.AttributeValue{":v": x, ":c": x, ":unused": x}, undeclared,
		},
		"undefined value beats an unused name": {
			"SET a = :uv", "a = :c", map[string]string{"#unused": "z"}, values, undefinedValue,
		},
		"empty update beats a failing condition":        {"SET", "a = :c", nil, onlyC, `Invalid UpdateExpression: Syntax error; token: "<EOF>", near: "SET"`},
		"empty update beats a condition range":          {"SET", "l[2147483648] = :c", nil, onlyC, `Invalid UpdateExpression: Syntax error; token: "<EOF>", near: "SET"`},
		"update syntax error beats a failing condition": {"SET a = :c, =", "a = :c", nil, onlyC, "Syntax error"},
		"update syntax error beats a condition range":   {"SET a = :c, =", "l[2147483648] = :c", nil, onlyC, "Syntax error"},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			client := setupClient(tableName)

			require.NoError(t, ensurePokemonTable(client))

			key := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "update-before-condition"}}

			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String(tableName), Key: key, UpdateExpression: aws.String(tt.update),
				ConditionExpression: aws.String(tt.condition), ExpressionAttributeNames: tt.names,
				ExpressionAttributeValues: tt.values,
			})
			require.ErrorContains(t, err, "ValidationException")
			require.ErrorContains(t, err, tt.want)

			_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				TransactItems: []dynamodbtypes.TransactWriteItem{{Update: &dynamodbtypes.Update{
					TableName: aws.String(tableName), Key: key, UpdateExpression: aws.String(tt.update),
					ConditionExpression: aws.String(tt.condition), ExpressionAttributeNames: tt.names,
					ExpressionAttributeValues: tt.values,
				}}},
			})
			require.ErrorContains(t, err, "ValidationException")
			require.ErrorContains(t, err, tt.want)
		})
	}
}

// Two invalid numbers, one in the update expression and one in the condition: the one of the
// update expression is reported, on UpdateItem and on a TransactWriteItems Update. DynamoDB
// Local's choice for this pair is unstable; minidyn picks the update first (#296).
func TestReportsTheUpdateExpressionNumberFirst(t *testing.T) {
	ctx := context.Background()
	client := setupClient(tableName)

	require.NoError(t, ensurePokemonTable(client))

	key := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "update-number-first"}}
	bad := &dynamodbtypes.AttributeValueMemberN{Value: "not-a-number"}
	values := map[string]dynamodbtypes.AttributeValue{":zbad": bad, ":abad": bad}

	for range 30 {
		_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: aws.String(tableName), Key: key, UpdateExpression: aws.String("SET n = :zbad"),
			ConditionExpression: aws.String("n = :abad"), ExpressionAttributeValues: values,
		})
		require.ErrorContains(t, err, "for key :zbad")

		_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			TransactItems: []dynamodbtypes.TransactWriteItem{{Update: &dynamodbtypes.Update{
				TableName: aws.String(tableName), Key: key, UpdateExpression: aws.String("SET n = :zbad"),
				ConditionExpression: aws.String("n = :abad"), ExpressionAttributeValues: values,
			}}},
		})
		require.ErrorContains(t, err, "for key :zbad")
	}
}
