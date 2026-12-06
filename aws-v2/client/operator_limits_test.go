package client

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// An expression over 300 operators, or an IN over 100 operands, is rejected before an item is read
// (#387), ahead of an unused name or value.
func TestRejectsTooManyOperatorsAndInOperands(t *testing.T) {
	ctx := context.Background()
	table := aws.String("keysz")
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}
	values := map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberS{Value: "x"}}
	unusedName := map[string]string{"#u": "x"}
	sums := make([]string, 301)
	for i := range sums {
		sums[i] = "p" + strconv.Itoa(i) + "=:v+:v"
	}

	update := "SET " + strings.Join(sums, ",")
	updateValues := map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberN{Value: "1"}}

	for _, tc := range []struct{ text, want string }{
		{strings.Repeat("a = :v AND ", 150) + "a = :v", "The expression contains too many operators; operator count: 301"},
		{"a IN (" + strings.Repeat(":v, ", 100) + ":v)", "The IN operator is provided with too many operands; number of operands: 101"},
	} {
		label := func(l string) string { return "Invalid " + l + ": " + tc.want }
		client := operandTestClient(t, false)

		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: keySizeItem(nil), ConditionExpression: aws.String(tc.text), ExpressionAttributeValues: values})
		requireErrorMessagePrefix(t, err, "ValidationException", label("ConditionExpression"))

		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: keySizeItem(nil), ConditionExpression: aws.String(tc.text), ExpressionAttributeNames: unusedName, ExpressionAttributeValues: values})
		requireErrorMessagePrefix(t, err, "ValidationException", label("ConditionExpression"))

		_, err = client.Scan(ctx, &dynamodb.ScanInput{TableName: table, FilterExpression: aws.String(tc.text), ExpressionAttributeNames: unusedName, ExpressionAttributeValues: values})
		requireErrorMessagePrefix(t, err, "ValidationException", label("FilterExpression"))

		_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key, ConditionExpression: aws.String(tc.text), ExpressionAttributeValues: values})
		requireErrorMessagePrefix(t, err, "ValidationException", label("ConditionExpression"))
	}

	client := operandTestClient(t, false)

	// An operand error of the text is the one reported, an unused name or not.
	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: keySizeItem(nil), ConditionExpression: aws.String(strings.Repeat("a = :v AND ", 150) + "contains(a)"), ExpressionAttributeNames: unusedName, ExpressionAttributeValues: values})
	requireErrorMessagePrefix(t, err, "ValidationException", "Invalid ConditionExpression: Incorrect number of operands for operator or function; operator or function: contains, number of operands: 1")

	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: table, Key: key, UpdateExpression: aws.String(update), ExpressionAttributeNames: unusedName, ExpressionAttributeValues: updateValues})
	requireErrorMessagePrefix(t, err, "ValidationException", "Invalid UpdateExpression: The expression contains too many operators; operator count: 301")
}
