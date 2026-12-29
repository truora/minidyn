package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// A PutItem or DeleteItem that sends a legacy parameter (Expected, ConditionalOperator) next to a
// ConditionExpression: DynamoDB Local answers its mixed-parameter error, as it does for an
// UpdateItem (#243, #449), and minidyn answers the same text (#447). The cases pin where Local
// reports it relative to the table lookup, ReturnValues, the key or item, the names and values sent
// with no condition to use them, and the other errors of the condition. A legacy parameter on its
// own, which Local accepts, stays rejected by minidyn (TestE2E_LegacyParametersAreRejectedOnlyInMinidyn).
// An invalid enum of the request is what minidyn answers instead (#463).
func TestE2E_PutDeleteLegacyParameterWithConditionExpression(t *testing.T) {
	ahead := map[string]enumAhead{
		"PutExpectedInvalidRVOCCF":                    {enumOne(enumOnConditionFailure("FOO", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {Expected} Expression parameters: {ConditionExpression}"},
		"PutExpectedInvalidReturnConsumedCapacity":    {enumOne(enumCapacity("FOO")), "api error ValidationException: Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {Expected} Expression parameters: {ConditionExpression}"},
		"DeleteExpectedInvalidRVOCCF":                 {enumOne(enumOnConditionFailure("FOO", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {Expected} Expression parameters: {ConditionExpression}"},
		"DeleteExpectedInvalidReturnConsumedCapacity": {enumOne(enumCapacity("FOO")), "api error ValidationException: Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {Expected} Expression parameters: {ConditionExpression}"},
	}

	tbl := aws.String(parityPokemonTable)
	key := capacityKey("k1")
	item := map[string]dynamodbtypes.AttributeValue{"id": capacityStrValue("k1"), "name": capacityStrValue("new")}
	expected := map[string]dynamodbtypes.ExpectedAttributeValue{"a": {Exists: aws.Bool(false)}}
	names := map[string]string{"#a": "name"}
	values := map[string]dynamodbtypes.AttributeValue{":v": capacityStrValue("x")}
	exists := aws.String("attribute_exists(id)")

	put := func(mod func(*dynamodb.PutItemInput)) func(ctx context.Context, c *dynamodb.Client) error {
		return func(ctx context.Context, c *dynamodb.Client) error {
			in := &dynamodb.PutItemInput{TableName: tbl, Item: item}
			mod(in)
			_, err := c.PutItem(ctx, in)

			return err
		}
	}
	del := func(mod func(*dynamodb.DeleteItemInput)) func(ctx context.Context, c *dynamodb.Client) error {
		return func(ctx context.Context, c *dynamodb.Client) error {
			in := &dynamodb.DeleteItemInput{TableName: tbl, Key: key}
			mod(in)
			_, err := c.DeleteItem(ctx, in)

			return err
		}
	}

	tests := []struct {
		name string
		call func(ctx context.Context, c *dynamodb.Client) error
	}{
		{"PutExpected", put(func(in *dynamodb.PutItemInput) { in.Expected, in.ConditionExpression = expected, exists })},
		{"PutConditionalOperator", put(func(in *dynamodb.PutItemInput) {
			in.ConditionalOperator, in.ConditionExpression = dynamodbtypes.ConditionalOperatorAnd, exists
		})},
		{"PutExpectedAndConditionalOperator", put(func(in *dynamodb.PutItemInput) {
			in.Expected, in.ConditionalOperator, in.ConditionExpression = expected, dynamodbtypes.ConditionalOperatorOr, exists
		})},
		{"PutExpectedNames", put(func(in *dynamodb.PutItemInput) {
			in.Expected, in.ConditionExpression, in.ExpressionAttributeNames = expected, aws.String("attribute_exists(#a)"), names
		})},
		{"PutExpectedValues", put(func(in *dynamodb.PutItemInput) {
			in.Expected, in.ConditionExpression, in.ExpressionAttributeValues = expected, aws.String("#n = :v"), values
			in.ExpressionAttributeNames = map[string]string{"#n": "name"}
		})},
		{"PutConditionalOperatorNamesAndValues", put(func(in *dynamodb.PutItemInput) {
			in.ConditionalOperator, in.ConditionExpression = dynamodbtypes.ConditionalOperatorAnd, aws.String("#a = :v")
			in.ExpressionAttributeNames, in.ExpressionAttributeValues = names, values
		})},
		{"PutExpectedUnusedNames", put(func(in *dynamodb.PutItemInput) {
			in.Expected, in.ConditionExpression, in.ExpressionAttributeNames = expected, exists, names
		})},
		{"PutExpectedUnusedValues", put(func(in *dynamodb.PutItemInput) {
			in.Expected, in.ConditionExpression, in.ExpressionAttributeValues = expected, exists, values
		})},
		{"PutExpectedUndeclaredName", put(func(in *dynamodb.PutItemInput) {
			in.Expected, in.ConditionExpression = expected, aws.String("attribute_exists(#a)")
		})},
		{"PutExpectedSyntaxError", put(func(in *dynamodb.PutItemInput) { in.Expected, in.ConditionExpression = expected, aws.String("id = ") })},
		{"PutExpectedNamesNoCondition", put(func(in *dynamodb.PutItemInput) { in.Expected, in.ExpressionAttributeNames = expected, names })},
		{"PutExpectedValuesNoCondition", put(func(in *dynamodb.PutItemInput) { in.Expected, in.ExpressionAttributeValues = expected, values })},
		{"PutExpectedEmptyConditionNames", put(func(in *dynamodb.PutItemInput) {
			in.Expected, in.ConditionExpression, in.ExpressionAttributeNames = expected, aws.String(""), names
		})},
		{"PutExpectedMissingTable", put(func(in *dynamodb.PutItemInput) {
			in.TableName, in.Expected, in.ConditionExpression = aws.String("nomatch"), expected, exists
		})},
		{"PutExpectedInvalidTableName", put(func(in *dynamodb.PutItemInput) {
			in.TableName, in.Expected, in.ConditionExpression = aws.String("x"), expected, exists
		})},
		{"PutExpectedInvalidReturnValues", put(func(in *dynamodb.PutItemInput) {
			in.Expected, in.ConditionExpression, in.ReturnValues = expected, exists, dynamodbtypes.ReturnValueAllNew
		})},
		{"PutExpectedInvalidRVOCCF", put(func(in *dynamodb.PutItemInput) {
			in.Expected, in.ConditionExpression, in.ReturnValuesOnConditionCheckFailure = expected, exists, "FOO"
		})},
		{"PutExpectedInvalidReturnConsumedCapacity", put(func(in *dynamodb.PutItemInput) {
			in.Expected, in.ConditionExpression, in.ReturnConsumedCapacity = expected, exists, "FOO"
		})},
		{"PutExpectedItemWithoutKey", put(func(in *dynamodb.PutItemInput) {
			in.Expected, in.ConditionExpression = expected, exists
			in.Item = map[string]dynamodbtypes.AttributeValue{"name": capacityStrValue("new")}
		})},
		{"PutExpectedBadNumber", put(func(in *dynamodb.PutItemInput) {
			in.Expected, in.ConditionExpression = expected, exists
			in.Item = map[string]dynamodbtypes.AttributeValue{"id": capacityStrValue("k1"), "n": &dynamodbtypes.AttributeValueMemberN{Value: "abc"}}
		})},
		{"DeleteExpected", del(func(in *dynamodb.DeleteItemInput) { in.Expected, in.ConditionExpression = expected, exists })},
		{"DeleteConditionalOperator", del(func(in *dynamodb.DeleteItemInput) {
			in.ConditionalOperator, in.ConditionExpression = dynamodbtypes.ConditionalOperatorAnd, exists
		})},
		{"DeleteExpectedAndConditionalOperator", del(func(in *dynamodb.DeleteItemInput) {
			in.Expected, in.ConditionalOperator, in.ConditionExpression = expected, dynamodbtypes.ConditionalOperatorOr, exists
		})},
		{"DeleteExpectedNames", del(func(in *dynamodb.DeleteItemInput) {
			in.Expected, in.ConditionExpression, in.ExpressionAttributeNames = expected, aws.String("attribute_exists(#a)"), names
		})},
		{"DeleteExpectedValues", del(func(in *dynamodb.DeleteItemInput) {
			in.Expected, in.ConditionExpression, in.ExpressionAttributeValues = expected, aws.String("#n = :v"), values
			in.ExpressionAttributeNames = map[string]string{"#n": "name"}
		})},
		{"DeleteExpectedUnusedNames", del(func(in *dynamodb.DeleteItemInput) {
			in.Expected, in.ConditionExpression, in.ExpressionAttributeNames = expected, exists, names
		})},
		{"DeleteExpectedUnusedValues", del(func(in *dynamodb.DeleteItemInput) {
			in.Expected, in.ConditionExpression, in.ExpressionAttributeValues = expected, exists, values
		})},
		{"DeleteConditionalOperatorNamesAndValues", del(func(in *dynamodb.DeleteItemInput) {
			in.ConditionalOperator, in.ConditionExpression = dynamodbtypes.ConditionalOperatorAnd, aws.String("#a = :v")
			in.ExpressionAttributeNames, in.ExpressionAttributeValues = names, values
		})},
		{"DeleteExpectedUndeclaredName", del(func(in *dynamodb.DeleteItemInput) {
			in.Expected, in.ConditionExpression = expected, aws.String("attribute_exists(#a)")
		})},
		{"DeleteExpectedSyntaxError", del(func(in *dynamodb.DeleteItemInput) {
			in.Expected, in.ConditionExpression = expected, aws.String("id = ")
		})},
		{"DeleteExpectedNamesNoCondition", del(func(in *dynamodb.DeleteItemInput) { in.Expected, in.ExpressionAttributeNames = expected, names })},
		{"DeleteExpectedValuesNoCondition", del(func(in *dynamodb.DeleteItemInput) { in.Expected, in.ExpressionAttributeValues = expected, values })},
		{"DeleteExpectedEmptyConditionNames", del(func(in *dynamodb.DeleteItemInput) {
			in.Expected, in.ConditionExpression, in.ExpressionAttributeNames = expected, aws.String(""), names
		})},
		{"DeleteExpectedMissingTable", del(func(in *dynamodb.DeleteItemInput) {
			in.TableName, in.Expected, in.ConditionExpression = aws.String("nomatch"), expected, exists
		})},
		{"DeleteExpectedInvalidTableName", del(func(in *dynamodb.DeleteItemInput) {
			in.TableName, in.Expected, in.ConditionExpression = aws.String("x"), expected, exists
		})},
		{"DeleteExpectedInvalidReturnValues", del(func(in *dynamodb.DeleteItemInput) {
			in.Expected, in.ConditionExpression, in.ReturnValues = expected, exists, "FOO"
		})},
		{"DeleteExpectedInvalidRVOCCF", del(func(in *dynamodb.DeleteItemInput) {
			in.Expected, in.ConditionExpression, in.ReturnValuesOnConditionCheckFailure = expected, exists, "FOO"
		})},
		{"DeleteExpectedInvalidReturnConsumedCapacity", del(func(in *dynamodb.DeleteItemInput) {
			in.Expected, in.ConditionExpression, in.ReturnConsumedCapacity = expected, exists, "FOO"
		})},
		{"DeleteExpectedKeyWithoutKeyAttribute", del(func(in *dynamodb.DeleteItemInput) {
			in.Expected, in.ConditionExpression, in.Key = expected, exists, map[string]dynamodbtypes.AttributeValue{}
		})},
		{"DeleteExpectedBadKeyType", del(func(in *dynamodb.DeleteItemInput) {
			in.Expected, in.ConditionExpression = expected, exists
			in.Key = map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberN{Value: "1"}}
		})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { runEnumOrder(t, ahead, tt.name, "", wclRun(true, tt.call)) })
	}
}

// Local lists the legacy parameters of the mixed-parameter error as AttributeUpdates, Expected,
// ConditionalOperator, in an UpdateItem, a PutItem and a DeleteItem alike. minidyn listed
// ConditionalOperator before Expected on UpdateItem until #447.
func TestE2E_UpdateLegacyParameterOrderNextToExpressions(t *testing.T) {
	tbl := aws.String(parityPokemonTable)
	key := capacityKey("k1")
	expected := map[string]dynamodbtypes.ExpectedAttributeValue{"a": {Exists: aws.Bool(false)}}
	attributeUpdates := map[string]dynamodbtypes.AttributeValueUpdate{"a": {Action: dynamodbtypes.AttributeActionPut, Value: capacityStrValue("v")}}
	exists := aws.String("attribute_exists(id)")

	update := func(mod func(*dynamodb.UpdateItemInput)) func(ctx context.Context, c *dynamodb.Client) error {
		return func(ctx context.Context, c *dynamodb.Client) error {
			in := &dynamodb.UpdateItemInput{TableName: tbl, Key: key}
			mod(in)
			_, err := c.UpdateItem(ctx, in)

			return err
		}
	}

	tests := []struct {
		name string
		call func(ctx context.Context, c *dynamodb.Client) error
	}{
		{"ExpectedAndConditionalOperator", update(func(in *dynamodb.UpdateItemInput) {
			in.Expected, in.ConditionalOperator, in.ConditionExpression = expected, dynamodbtypes.ConditionalOperatorAnd, exists
		})},
		{"AttributeUpdatesAndExpected", update(func(in *dynamodb.UpdateItemInput) {
			in.AttributeUpdates, in.Expected, in.ConditionExpression = attributeUpdates, expected, exists
		})},
		{"AttributeUpdatesAndConditionalOperator", update(func(in *dynamodb.UpdateItemInput) {
			in.AttributeUpdates, in.ConditionalOperator, in.ConditionExpression = attributeUpdates, dynamodbtypes.ConditionalOperatorAnd, exists
		})},
		{"AllThree", update(func(in *dynamodb.UpdateItemInput) {
			in.AttributeUpdates, in.Expected, in.ConditionalOperator, in.ConditionExpression = attributeUpdates, expected, dynamodbtypes.ConditionalOperatorAnd, exists
			in.UpdateExpression = aws.String("SET b = :v")
			in.ExpressionAttributeValues = map[string]dynamodbtypes.AttributeValue{":v": capacityStrValue("x")}
		})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, wclRun(true, tt.call)) })
	}
}
