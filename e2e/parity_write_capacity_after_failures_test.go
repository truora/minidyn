package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// wclRun runs one call on the pokemons table, seeded with the item k1 or empty, and reports what it
// answered and the item stored afterwards.
func wclRun(seeded bool, call func(ctx context.Context, c *dynamodb.Client) error) func(t *testing.T, client *dynamodb.Client) string {
	return func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		ctx := context.Background()
		parityCreatePokemonTable(ctx, t, client)

		if seeded {
			parityCreatePokemon(ctx, t, client, parityPokemon{ID: "k1", Type: "grass", Name: "x"})
		}

		err := call(ctx, client)

		return fuzzErrString(err) + " | " + uweItem(parityGetPokemon(ctx, t, client, "k1"))
	}
}

// DynamoDB Local accepts a ReturnConsumedCapacity outside INDEXES, TOTAL and NONE and answers as if it
// were NONE; minidyn rejects it (TestE2E_ConsumedCapacityInvalidMode, "Intentional divergences" in
// e2e/README.md) ahead of a failing condition or an update that fails when it is evaluated, as real
// DynamoDB does (#463). Local reports the failure. The item stays as it was in both.
func TestE2E_ConsumedCapacityInvalidModeAfterOtherFailures(t *testing.T) {
	ahead := map[string]enumAhead{
		"PutConditionFails":                       {enumOne(enumCapacity("FOO")), "ConditionalCheckFailedException: The conditional request failed"},
		"PutConditionFailsOnMissingItem":          {enumOne(enumCapacity("FOO")), "ConditionalCheckFailedException: The conditional request failed"},
		"UpdateConditionFails":                    {enumBare(enumCapacity("FOO")), "ConditionalCheckFailedException: The conditional request failed"},
		"UpdateConditionFailsOnMissingItem":       {enumBare(enumCapacity("FOO")), "ConditionalCheckFailedException: The conditional request failed"},
		"DeleteConditionFails":                    {enumOne(enumCapacity("FOO")), "ConditionalCheckFailedException: The conditional request failed"},
		"DeleteConditionFailsOnMissingItem":       {enumOne(enumCapacity("FOO")), "ConditionalCheckFailedException: The conditional request failed"},
		"UpdateRuntimeErrorMissingAttribute":      {enumBare(enumCapacity("FOO")), "api error ValidationException: The provided expression refers to an attribute that does not exist in the item"},
		"UpdateRuntimeErrorOnMissingItem":         {enumBare(enumCapacity("FOO")), "api error ValidationException: The provided expression refers to an attribute that does not exist in the item"},
		"UpdateRuntimeErrorAfterPassingCondition": {enumBare(enumCapacity("FOO")), "api error ValidationException: The provided expression refers to an attribute that does not exist in the item"},
	}

	bad := dynamodbtypes.ReturnConsumedCapacity("FOO")
	key := capacityKey("k1")
	tbl := aws.String(parityPokemonTable)
	item := map[string]dynamodbtypes.AttributeValue{"id": capacityStrValue("k1"), "name": capacityStrValue("new")}
	text := map[string]dynamodbtypes.AttributeValue{":v": capacityStrValue("y")}
	number := map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberN{Value: "1"}}

	put := func(cond string) func(ctx context.Context, c *dynamodb.Client) error {
		return func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: tbl, Item: item, ConditionExpression: aws.String(cond), ReturnConsumedCapacity: bad})

			return err
		}
	}
	update := func(expr, cond string, values map[string]dynamodbtypes.AttributeValue) func(ctx context.Context, c *dynamodb.Client) error {
		return func(ctx context.Context, c *dynamodb.Client) error {
			in := &dynamodb.UpdateItemInput{
				TableName: tbl, Key: key, UpdateExpression: aws.String(expr), ExpressionAttributeValues: values, ReturnConsumedCapacity: bad,
			}
			if cond != "" {
				in.ConditionExpression = aws.String(cond)
			}

			_, err := c.UpdateItem(ctx, in)

			return err
		}
	}
	del := func(cond string) func(ctx context.Context, c *dynamodb.Client) error {
		return func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: tbl, Key: key, ConditionExpression: aws.String(cond), ReturnConsumedCapacity: bad})

			return err
		}
	}

	tests := []struct {
		name   string
		seeded bool
		call   func(ctx context.Context, c *dynamodb.Client) error
	}{
		{"PutConditionFails", true, put("attribute_not_exists(id)")},
		{"PutConditionFailsOnMissingItem", false, put("attribute_exists(id)")},
		{"UpdateConditionFails", true, update("SET a = :v", "attribute_not_exists(id)", text)},
		{"UpdateConditionFailsOnMissingItem", false, update("SET a = :v", "attribute_exists(id)", text)},
		{"DeleteConditionFails", true, del("attribute_not_exists(id)")},
		{"DeleteConditionFailsOnMissingItem", false, del("attribute_exists(id)")},
		{"UpdateRuntimeErrorMissingAttribute", true, update("SET a = b + :v", "", number)},
		{"UpdateRuntimeErrorOnMissingItem", false, update("SET a = b + :v", "", number)},
		{"UpdateRuntimeErrorAfterPassingCondition", true, update("SET a = b + :v", "attribute_exists(id)", number)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { runEnumOrder(t, ahead, tt.name, "", wclRun(tt.seeded, tt.call)) })
	}
}

// An UpdateItem that sends a legacy parameter and an expression sent as "": DynamoDB Local reports the
// empty expression (#243). It accepts a legacy parameter with no expression next to it, which minidyn
// rejects, as documented, so only the order is pinned here.
func TestE2E_UpdateLegacyParameterWithEmptyExpression(t *testing.T) {
	key := capacityKey("k1")
	tbl := aws.String(parityPokemonTable)
	attributeUpdates := map[string]dynamodbtypes.AttributeValueUpdate{"a": {Action: dynamodbtypes.AttributeActionPut, Value: capacityStrValue("v")}}
	expected := map[string]dynamodbtypes.ExpectedAttributeValue{"a": {Exists: aws.Bool(false)}}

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
		{"AttributeUpdatesEmptyUpdateExpression", update(func(in *dynamodb.UpdateItemInput) {
			in.AttributeUpdates, in.UpdateExpression = attributeUpdates, aws.String("")
		})},
		{"AttributeUpdatesEmptyConditionExpression", update(func(in *dynamodb.UpdateItemInput) {
			in.AttributeUpdates, in.ConditionExpression = attributeUpdates, aws.String("")
		})},
		{"ExpectedEmptyConditionExpression", update(func(in *dynamodb.UpdateItemInput) {
			in.Expected, in.ConditionExpression = expected, aws.String("")
		})},
		{"ExpectedEmptyUpdateExpression", update(func(in *dynamodb.UpdateItemInput) {
			in.Expected, in.UpdateExpression = expected, aws.String("")
		})},
		{"ConditionalOperatorEmptyConditionExpression", update(func(in *dynamodb.UpdateItemInput) {
			in.ConditionalOperator, in.ConditionExpression = dynamodbtypes.ConditionalOperatorAnd, aws.String("")
		})},
		{"AttributeUpdatesEmptyUpdateExpressionAndConditionExpression", update(func(in *dynamodb.UpdateItemInput) {
			in.AttributeUpdates, in.UpdateExpression, in.ConditionExpression = attributeUpdates, aws.String(""), aws.String("attribute_exists(id)")
		})},
		{"ExpectedEmptyUpdateExpressionAndConditionExpression", update(func(in *dynamodb.UpdateItemInput) {
			in.Expected, in.UpdateExpression, in.ConditionExpression = expected, aws.String(""), aws.String("attribute_exists(id)")
		})},
		{"AttributeUpdatesEmptyUpdateAndConditionExpressions", update(func(in *dynamodb.UpdateItemInput) {
			in.AttributeUpdates, in.UpdateExpression, in.ConditionExpression = attributeUpdates, aws.String(""), aws.String("")
		})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, wclRun(true, tt.call)) })
	}
}

// The same on PutItem and DeleteItem: Local reports the empty ConditionExpression, and so does minidyn
// (#447).
func TestE2E_PutDeleteLegacyParameterWithEmptyExpression(t *testing.T) {
	key := capacityKey("k1")
	tbl := aws.String(parityPokemonTable)
	expected := map[string]dynamodbtypes.ExpectedAttributeValue{"a": {Exists: aws.Bool(false)}}
	item := map[string]dynamodbtypes.AttributeValue{"id": capacityStrValue("k1"), "name": capacityStrValue("new")}

	tests := []struct {
		name string
		call func(ctx context.Context, c *dynamodb.Client) error
	}{
		{"PutExpectedEmptyConditionExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: tbl, Item: item, Expected: expected, ConditionExpression: aws.String("")})

			return err
		}},
		{"DeleteExpectedEmptyConditionExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: tbl, Key: key, Expected: expected, ConditionExpression: aws.String("")})

			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, wclRun(true, tt.call)) })
	}
}
