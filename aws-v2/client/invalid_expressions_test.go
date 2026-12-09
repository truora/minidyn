package client

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

const (
	updateLabel      = "Invalid UpdateExpression: "
	conditionLabel   = "Invalid ConditionExpression: "
	invalidRedundant = "The expression has redundant parentheses;"
	invalidOverlap   = "Two document paths overlap with each other; must remove or rewrite one of these paths; "
	invalidConflict  = "Two document paths conflict with each other; must remove or rewrite one of these paths; "
	invalidDistinct  = "The first operand must be distinct from the remaining operands for this operator or function; "
	invalidBounds    = "The BETWEEN operator requires upper bound to be greater than or equal to lower bound; " +
		"lower bound operand: AttributeValue: {N:2}, upper bound operand: AttributeValue: {N:1}"
)

// invalidTestValues declares the values a text uses: an unused one is an error of its own.
func invalidTestValues(text string) map[string]ddbtypes.AttributeValue {
	out := map[string]ddbtypes.AttributeValue{}

	for name, v := range map[string]ddbtypes.AttributeValue{
		":p": &ddbtypes.AttributeValueMemberS{Value: "p"}, ":v": &ddbtypes.AttributeValueMemberS{Value: "x"}, ":w": &ddbtypes.AttributeValueMemberN{Value: "1"}, ":two": &ddbtypes.AttributeValueMemberN{Value: "2"},
	} {
		if strings.Contains(text, name) {
			out[name] = v
		}
	}

	if len(out) == 0 {
		return nil
	}

	return out
}

// DynamoDB rejects redundant parentheses, a BETWEEN whose bounds are out of order and a comparison
// whose first operand is repeated, before it reads an item (#164, #401): in every condition, filter
// and key condition, on an empty table as on a full one, at the place of the text where it finds them.
func TestRejectsInvalidConditionsBeforeReadingAnItem(t *testing.T) {
	ctx := context.Background()
	table := aws.String("keysz")
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}

	for _, withItem := range []bool{false, true} {
		client := operandTestClient(t, withItem)

		for text, want := range map[string]string{
			"((attribute_exists(n)))":                  invalidRedundant,
			"((n = :w)) AND foo(a)":                    invalidRedundant,
			"a = ((:w))":                               invalidRedundant,
			"n BETWEEN :two AND :w":                    invalidBounds,
			"n BETWEEN :two AND :w AND b = :zz":        invalidBounds,
			"b = :zz AND n BETWEEN :two AND :w":        operandUndef,
			"a = a":                                    invalidDistinct + "operator: =, first operand: [a]",
			"a.b[0] < a.b[0]":                          invalidDistinct + "operator: <, first operand: [a, b, [0]]",
			"a BETWEEN :w AND a":                       invalidDistinct + "operator: BETWEEN, first operand: [a]",
			"a IN (:w, a)":                             invalidDistinct + "operator: IN, first operand: [a]",
			"contains(a, a)":                           invalidDistinct + "operator: contains, first operand: [a]",
			"a = a AND b = :zz":                        invalidDistinct + "operator: =, first operand: [a]",
			"b = :zz AND a = a":                        operandUndef,
			"attribute_exists(n) AND ((a = :w)) AND a": invalidRedundant,
		} {
			values := invalidTestValues(text)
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

		for key, want := range map[string]string{
			"pk = :p AND sk = sk":                             invalidDistinct + "operator: =, first operand: [sk]",
			"pk = :p AND begins_with(sk, sk)":                 invalidDistinct + "operator: begins_with, first operand: [sk]",
			"pk = :p AND sk BETWEEN :two AND :w":              invalidBounds,
			"pk = :p AND ((sk = :v))":                         invalidRedundant,
			"pk = :p AND sk = sk AND a = :zz":                 invalidDistinct + "operator: =, first operand: [sk]",
			"pk = :p AND sk BETWEEN :two AND :w AND sk = :zz": invalidBounds,
		} {
			_, err := client.Query(ctx, &dynamodb.QueryInput{TableName: table, KeyConditionExpression: aws.String(key), ExpressionAttributeValues: invalidTestValues(key)})
			requireErrorMessagePrefix(t, err, "ValidationException", "Invalid KeyConditionExpression: "+want)
		}
	}
}

// DynamoDB rejects a projection whose paths overlap or conflict, or that has any other problem of
// its own, with the projection's own problems and so ahead of an unused name (#435): on every read,
// BatchGetItem and TransactGetItems included, on an empty table as on a full one.
func TestRejectsInvalidProjectionsBeforeUnusedNames(t *testing.T) {
	ctx := context.Background()
	table := aws.String("keysz")
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}
	unused := map[string]string{"#u": "u"}
	projLabel := "Invalid ProjectionExpression: "

	for _, withItem := range []bool{false, true} {
		client := operandTestClient(t, withItem)

		for text, want := range map[string]string{
			"a, a":       projLabel + invalidOverlap + "path one: [a], path two: [a]",
			"a.b, a":     projLabel + invalidOverlap + "path one: [a, b], path two: [a]",
			"a[0], a.b":  projLabel + invalidConflict + "path one: [a, [0]], path two: [a, b]",
			"a.b, a[0]":  projLabel + invalidConflict + "path one: [a, b], path two: [a, [0]]",
			"a, a,":      projLabel + `Syntax error; token: "<EOF>", near: ","`,
			"name, a":    projLabel + "Attribute name is a reserved keyword; reserved keyword: name",
			"a, #x":      projLabel + "An expression attribute name used in the document path is not defined; attribute name: #x",
			"#x, a, a":   projLabel + invalidOverlap + "path one: [a], path two: [a]",
			"a, #x, a":   projLabel + "An expression attribute name used in the document path is not defined; attribute name: #x",
			"a, b":       "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}",
			"a[0], a[1]": "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}",
		} {
			_, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key, ProjectionExpression: aws.String(text), ExpressionAttributeNames: unused})
			requireErrorMessagePrefix(t, err, "ValidationException", want)

			_, err = client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
				"keysz": {Keys: []map[string]ddbtypes.AttributeValue{key}, ProjectionExpression: aws.String(text), ExpressionAttributeNames: unused},
			}})
			requireErrorMessagePrefix(t, err, "ValidationException", want)

			_, err = client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{
				{Get: &ddbtypes.Get{TableName: table, Key: key, ProjectionExpression: aws.String(text), ExpressionAttributeNames: unused}},
			}})
			requireErrorMessagePrefix(t, err, "ValidationException", want)

			_, err = client.Scan(ctx, &dynamodb.ScanInput{TableName: table, ProjectionExpression: aws.String(text), ExpressionAttributeNames: unused})
			requireErrorMessagePrefix(t, err, "ValidationException", want)

			_, err = client.Query(ctx, &dynamodb.QueryInput{
				TableName: table, KeyConditionExpression: aws.String("pk = :p"), ProjectionExpression: aws.String(text),
				ExpressionAttributeNames: unused, ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":p": key["pk"]},
			})
			requireErrorMessagePrefix(t, err, "ValidationException", want)
		}
	}
}

// DynamoDB rejects an update whose paths overlap, whose parentheses are redundant, or that reads a
// path it also names first (if_not_exists(a, a)), before it reads an item: the overlap comes after
// the syntax and the functions, and ahead of the placeholders and the operands of the actions.
func TestRejectsInvalidUpdatesBeforeReadingAnItem(t *testing.T) {
	ctx := context.Background()
	table := aws.String("keysz")
	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "p"}, "sk": &ddbtypes.AttributeValueMemberS{Value: "s"}}

	for _, withItem := range []bool{false, true} {
		client := operandTestClient(t, withItem)

		for _, tt := range []struct{ update, cond, want string }{
			{"ADD n :w, n :w", "", updateLabel + invalidOverlap + "path one: [n], path two: [n]"},
			{"SET a = :w, a = :w", "", updateLabel + invalidOverlap + "path one: [a], path two: [a]"},
			{"SET a = :w, a.b = :w", "", updateLabel + invalidOverlap + "path one: [a], path two: [a, b]"},
			{"SET a.b = :w REMOVE a", "", updateLabel + invalidOverlap + "path one: [a, b], path two: [a]"},
			{"SET pk = :w, pk = :w", "", updateLabel + invalidOverlap + "path one: [pk], path two: [pk]"},
			{"SET a[0] = :w, a.b = :w", "", updateLabel + invalidConflict + "path one: [a, [0]], path two: [a, b]"},
			{"REMOVE a.b, a[0]", "", updateLabel + invalidConflict + "path one: [a, b], path two: [a, [0]]"},
			{"SET a = :w, a = :zz", "", updateLabel + invalidOverlap + "path one: [a], path two: [a]"},
			{"SET a = :w, a = :w", "n = n", updateLabel + invalidOverlap + "path one: [a], path two: [a]"},
			{"SET a = :w, a = :w, b = :w", "", updateLabel + invalidOverlap + "path one: [a], path two: [a]"},
			{"SET a = :w, b = :zz, a = :w", "", updateLabel + invalidOverlap + "path one: [a], path two: [a]"},
			{"SET a = foo(a), a = :w", "", updateLabel + "Invalid function name; function: foo"},
			{"SET a = ((n))", "", updateLabel + invalidRedundant},
			{"SET a = :w", "((n = :w))", conditionLabel + invalidRedundant},
			{"SET a = if_not_exists(a, a)", "", updateLabel + invalidDistinct + "operator: if_not_exists, first operand: [a]"},
			{"SET a = if_not_exists(a, a), b = :zz", "", updateLabel + operandUndef},
			{"SET b = :zz, a = if_not_exists(a, a)", "", updateLabel + invalidDistinct + "operator: if_not_exists, first operand: [a]"},
			{"SET a = :w", "a = a", conditionLabel + invalidDistinct + "operator: =, first operand: [a]"},
		} {
			input := &dynamodb.UpdateItemInput{TableName: table, Key: key, UpdateExpression: aws.String(tt.update), ExpressionAttributeValues: invalidTestValues(tt.update + " " + tt.cond)}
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
