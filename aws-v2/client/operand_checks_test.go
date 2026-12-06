package client

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const (
	operandSizeType = "Incorrect operand type for operator or function; operator or function: size, operand type: N"
	operandDocPath  = "Operator or function requires a document path; operator or function: attribute_exists"
	operandAddType  = "Incorrect operand type for operator or function; operator: ADD, operand type: STRING, typeSet: ALLOWED_FOR_ADD_OPERAND"
	operandSumType  = "Incorrect operand type for operator or function; operator or function: +, operand type: S"
	operandCount    = "Incorrect number of operands for operator or function; operator or function: size, number of operands: 2"
	operandUndef    = "An expression attribute value used in expression is not defined; attribute value: :zz"
)

// operandTestValues declares the values a text uses: an unused one is an error of its own.
func operandTestValues(text string) map[string]ddbtypes.AttributeValue {
	out := map[string]ddbtypes.AttributeValue{}

	for name, v := range map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberS{Value: "x"}, ":w": &ddbtypes.AttributeValueMemberN{Value: "1"}} {
		if strings.Contains(text, name) {
			out[name] = v
		}
	}

	if len(out) == 0 {
		return nil
	}

	return out
}

func operandTestClient(t *testing.T, withItem bool) *Client {
	t.Helper()

	client := keySizeClient(t)

	if withItem {
		_, err := client.PutItem(context.Background(), &dynamodb.PutItemInput{TableName: aws.String("keysz"), Item: keySizeItem(nil)})
		require.NoError(t, err)
	}

	return client
}

// The type of what size returns and a function that needs a document path are rejected before an
// item is read (#368), in the filters and the conditions, on an empty table as on a full one. The
// first problem in the text, among them and the placeholders and operand counts, is the one reported.
func TestRejectsConditionOperandErrorsBeforeReadingAnItem(t *testing.T) {
	ctx := context.Background()
	table := aws.String("keysz")
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}

	for _, withItem := range []bool{false, true} {
		client := operandTestClient(t, withItem)

		for text, want := range map[string]string{
			"size(size(a)) = :v":                    operandSizeType,
			"attribute_exists(size(a))":             operandDocPath,
			"size(size(a)) = :v AND b = :zz":        operandSizeType,
			"b = :zz AND attribute_exists(size(a))": operandUndef,
			"size(a, b) = :v AND b = :zz":           operandCount,
		} {
			values := operandTestValues(text)
			label := func(l string) string { return "Invalid " + l + ": " + want }

			_, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: table, FilterExpression: aws.String(text), ExpressionAttributeValues: values})
			requireErrorMessagePrefix(t, err, "ValidationException", label("FilterExpression"))

			_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: keySizeItem(nil), ConditionExpression: aws.String(text), ExpressionAttributeValues: values})
			requireErrorMessagePrefix(t, err, "ValidationException", label("ConditionExpression"))

			_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key, ConditionExpression: aws.String(text), ExpressionAttributeValues: values})
			requireErrorMessagePrefix(t, err, "ValidationException", label("ConditionExpression"))

			_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{{
				ConditionCheck: &ddbtypes.ConditionCheck{TableName: table, Key: key, ConditionExpression: aws.String(text), ExpressionAttributeValues: values},
			}}})
			requireErrorMessagePrefix(t, err, "ValidationException", label("ConditionExpression"))

			query := map[string]ddbtypes.AttributeValue{":p": &ddbtypes.AttributeValueMemberS{Value: "p"}}
			for k, v := range values {
				query[k] = v
			}

			_, err = client.Query(ctx, &dynamodb.QueryInput{TableName: table, KeyConditionExpression: aws.String("pk = :p"), FilterExpression: aws.String(text), ExpressionAttributeValues: query})
			requireErrorMessagePrefix(t, err, "ValidationException", label("FilterExpression"))
		}
	}
}

// The types of the operands of ADD and + are rejected before an item is read (#368), an update is
// read from its last action to its first, and it comes before its condition.
func TestRejectsUpdateOperandErrorsBeforeReadingAnItem(t *testing.T) {
	ctx := context.Background()
	table := aws.String("keysz")
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}

	for _, withItem := range []bool{false, true} {
		client := operandTestClient(t, withItem)

		for _, tt := range []struct{ update, cond, want string }{
			{"ADD n :v", "", "Invalid UpdateExpression: " + operandAddType},
			{"SET n = :v + :v", "", "Invalid UpdateExpression: " + operandSumType},
			{"ADD n :v", "attribute_exists(size(a))", "Invalid UpdateExpression: " + operandAddType},
			{"SET b = :zz ADD n :v", "", "Invalid UpdateExpression: " + operandAddType},
			{"ADD n :v SET b = :zz", "", "Invalid UpdateExpression: " + operandUndef},
			{"SET n = :w", "size(size(a)) = :v", "Invalid ConditionExpression: " + operandSizeType},
		} {
			input := &dynamodb.UpdateItemInput{TableName: table, Key: key, UpdateExpression: aws.String(tt.update), ExpressionAttributeValues: operandTestValues(tt.update + " " + tt.cond)}
			if tt.cond != "" {
				input.ConditionExpression = aws.String(tt.cond)
			}

			_, err := client.UpdateItem(ctx, input)
			requireErrorMessagePrefix(t, err, "ValidationException", tt.want)

			_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{{
				Update: &ddbtypes.Update{
					TableName: table, Key: key, UpdateExpression: input.UpdateExpression, ConditionExpression: input.ConditionExpression,
					ExpressionAttributeValues: input.ExpressionAttributeValues,
				},
			}}})
			requireErrorMessagePrefix(t, err, "ValidationException", tt.want)
		}
	}
}

// The bounds of a BETWEEN of different types in a key condition are reported where the text is
// walked (#368): ahead of a later operand error, an undefined or unused value, a nested key path and
// ConsistentRead on a GSI, and after an earlier error of the text.
func TestRejectsMixedBetweenBoundsInAKeyConditionFirst(t *testing.T) {
	ctx := context.Background()
	client := keySizeClient(t)
	bounds := "Invalid KeyConditionExpression: The BETWEEN operator requires same data type for lower and upper bounds; " +
		"lower bound operand: AttributeValue: {S:x}, upper bound operand: AttributeValue: {N:1}"

	for _, tt := range []struct {
		key, index string
		consistent bool
		extra      bool
		want       string
	}{
		{key: "pk = :p AND sk BETWEEN :v AND :w", want: bounds},
		{key: "pk = :p AND sk BETWEEN :v AND :w AND size(size(sk)) = :w", want: bounds},
		{key: "pk = :p AND sk BETWEEN :v AND :w AND size(sk, sk) = :w", want: bounds},
		{key: "pk = :p AND sk BETWEEN :v AND :w AND sk = :zz", want: bounds},
		{key: "pk = :p AND sk BETWEEN :v AND :w", extra: true, want: bounds},
		{key: "pk.x = :p AND sk BETWEEN :v AND :w", want: bounds},
		{key: "pk = :p AND sk BETWEEN :v AND :w AND sk = :v", want: bounds},
		{key: "g = :p AND gs BETWEEN :v AND :w", index: "by-g", consistent: true, want: bounds},
		{key: "size(size(sk)) = :w AND pk = :p AND sk BETWEEN :v AND :w", want: "Invalid KeyConditionExpression: " + operandSizeType},
	} {
		input := &dynamodb.QueryInput{
			TableName: aws.String("keysz"), KeyConditionExpression: aws.String(tt.key),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
				":p": &ddbtypes.AttributeValueMemberS{Value: "p"}, ":v": &ddbtypes.AttributeValueMemberS{Value: "x"}, ":w": &ddbtypes.AttributeValueMemberN{Value: "1"},
			},
		}
		if tt.extra {
			input.ExpressionAttributeValues[":unused"] = &ddbtypes.AttributeValueMemberS{Value: "u"}
		}

		if tt.index != "" {
			input.IndexName = aws.String(tt.index)
		}

		if tt.consistent {
			input.ConsistentRead = aws.Bool(true)
		}

		_, err := client.Query(ctx, input)
		requireErrorMessagePrefix(t, err, "ValidationException", tt.want)
	}
}
