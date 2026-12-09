package e2e

import (
	"context"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The legacy, non-expression parameters (#156, ADR 2026-12-05-reject-legacy-request-parameters).
// DynamoDB Local accepts Expected, ConditionalOperator, AttributeUpdates, KeyConditions,
// QueryFilter, ScanFilter and AttributesToGet; minidyn rejects them with a ValidationException
// that names the parameter and its replacement. Each test asserts what each engine answers.

const legacyRejected = "ValidationException: minidyn does not support the legacy parameter "

type legacyCase struct {
	name string
	// want is what minidyn adds to legacyRejected: the parameter and its replacement.
	want string
	call func(ctx context.Context, client *dynamodb.Client) error
}

func legacyKey() map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}}
}

func legacyCondition(value string) dynamodbtypes.Condition {
	return dynamodbtypes.Condition{
		ComparisonOperator: dynamodbtypes.ComparisonOperatorEq,
		AttributeValueList: []dynamodbtypes.AttributeValue{&dynamodbtypes.AttributeValueMemberS{Value: value}},
	}
}

func legacyCases() []legacyCase {
	table := aws.String(parityPokemonTable)
	expected := map[string]dynamodbtypes.ExpectedAttributeValue{"id": {Exists: aws.Bool(true), Value: &dynamodbtypes.AttributeValueMemberS{Value: "001"}}}
	return []legacyCase{
		{"PutItemExpected", "Expected; use ConditionExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: legacyKey(), Expected: expected})
			return err
		}},
		{"PutItemTwoExpectedAndConditionalOperator", "Expected; use ConditionExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: table, Item: legacyKey(), ConditionalOperator: dynamodbtypes.ConditionalOperatorAnd,
				Expected: map[string]dynamodbtypes.ExpectedAttributeValue{
					"id":   {Exists: aws.Bool(true), Value: &dynamodbtypes.AttributeValueMemberS{Value: "001"}},
					"name": {Exists: aws.Bool(true), Value: &dynamodbtypes.AttributeValueMemberS{Value: "Bulbasaur"}},
				},
			})
			return err
		}},
		{"UpdateItemExpected", "Expected; use ConditionExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: legacyKey(), Expected: expected,
				AttributeUpdates: map[string]dynamodbtypes.AttributeValueUpdate{
					"name": {Action: dynamodbtypes.AttributeActionPut, Value: &dynamodbtypes.AttributeValueMemberS{Value: "Ivysaur"}},
				},
			})
			return err
		}},
		{"UpdateItemAttributeUpdates", "AttributeUpdates; use UpdateExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: legacyKey(),
				AttributeUpdates: map[string]dynamodbtypes.AttributeValueUpdate{
					"name": {Action: dynamodbtypes.AttributeActionPut, Value: &dynamodbtypes.AttributeValueMemberS{Value: "Ivysaur"}},
				},
			})
			return err
		}},
		{"DeleteItemExpected", "Expected; use ConditionExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: legacyKey(), Expected: expected})
			return err
		}},
		{"GetItemAttributesToGet", "AttributesToGet; use ProjectionExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: legacyKey(), AttributesToGet: []string{"name"}})
			return err
		}},
		{"BatchGetItemAttributesToGet", "AttributesToGet; use ProjectionExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				parityPokemonTable: {Keys: []map[string]dynamodbtypes.AttributeValue{legacyKey()}, AttributesToGet: []string{"name"}},
			}})
			return err
		}},
		{"QueryKeyConditions", "KeyConditions; use KeyConditionExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: table, KeyConditions: map[string]dynamodbtypes.Condition{"id": legacyCondition("001")},
			})
			return err
		}},
		// Local takes a QueryFilter or AttributesToGet only next to KeyConditions, which minidyn
		// reports first; the unit tests of both front ends cover each of them alone.
		{"QueryKeyConditionsQueryFilterAndAttributesToGet", "KeyConditions; use KeyConditionExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName:       table,
				KeyConditions:   map[string]dynamodbtypes.Condition{"id": legacyCondition("001")},
				QueryFilter:     map[string]dynamodbtypes.Condition{"name": legacyCondition("Bulbasaur")},
				AttributesToGet: []string{"name"},
			})
			return err
		}},
		{"ScanScanFilter", "ScanFilter; use FilterExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: table, ScanFilter: map[string]dynamodbtypes.Condition{"name": legacyCondition("Bulbasaur")}})
			return err
		}},
		{"ScanAttributesToGet", "AttributesToGet; use ProjectionExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: table, AttributesToGet: []string{"name"}})
			return err
		}},
		{"ScanConditionalOperator", "ConditionalOperator; use FilterExpression", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{
				TableName: table, ConditionalOperator: dynamodbtypes.ConditionalOperatorOr,
				ScanFilter: map[string]dynamodbtypes.Condition{"name": legacyCondition("Bulbasaur"), "type": legacyCondition("grass")},
			})
			return err
		}},
	}
}

func legacySetup(ctx context.Context, t *testing.T, client *dynamodb.Client) {
	t.Helper()

	parityCreatePokemonTable(ctx, t, client)
	parityCreatePokemon(ctx, t, client, parityPokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
}

// DynamoDB Local accepts every legacy parameter, minidyn rejects it and leaves the table as it was.
func TestE2E_LegacyParametersAreRejectedOnlyInMinidyn(t *testing.T) {
	for _, tt := range legacyCases() {
		t.Run("minidyn/"+tt.name, func(t *testing.T) {
			ctx := context.Background()
			client := newTracedSDKClient(t, setupMinidynEndpoint(t), &traceRecorder{})

			legacySetup(ctx, t, client)

			err := tt.call(ctx, client)
			require.Error(t, err)
			require.Contains(t, normalizeSDKErrorString(err.Error()), legacyRejected+tt.want)
			require.Equal(t, "S:Bulbasaur", parityAttrValueString(parityGetPokemon(ctx, t, client, "001")["name"]))
		})

		t.Run("dynamodb-local/"+tt.name, func(t *testing.T) {
			ctx := context.Background()
			client := newTracedSDKClient(t, setupDynamoDBLocalEndpoint(t), &traceRecorder{})

			legacySetup(ctx, t, client)

			require.NoError(t, tt.call(ctx, client))
		})
	}
}

// A request that carries a legacy parameter fails where DynamoDB Local reports the mixed-parameter
// error, so the errors around it are the same on both engines. Only the legacy error itself, and the
// mixed one, differ.
func TestE2E_LegacyParametersPosition(t *testing.T) {
	missing := aws.String("nomatch")
	expected := map[string]dynamodbtypes.ExpectedAttributeValue{"id": {Exists: aws.Bool(false)}}
	updates := map[string]dynamodbtypes.AttributeValueUpdate{
		"name": {Action: dynamodbtypes.AttributeActionPut, Value: &dynamodbtypes.AttributeValueMemberS{Value: "Ivysaur"}},
	}
	tests := []struct {
		name string
		call func(ctx context.Context, client *dynamodb.Client) error
	}{
		{"PutItemMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: missing, Item: legacyKey(), Expected: expected})
			return err
		}},
		{"PutItemInvalidTableName", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("x"), Item: legacyKey(), Expected: expected})
			return err
		}},
		{"PutItemInvalidReturnValues", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String(parityPokemonTable), Item: legacyKey(), Expected: expected, ReturnValues: dynamodbtypes.ReturnValueAllNew,
			})
			return err
		}},
		{"UpdateItemMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: missing, Key: legacyKey(), AttributeUpdates: updates})
			return err
		}},
		{"UpdateItemInvalidReturnValues", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String(parityPokemonTable), Key: legacyKey(), AttributeUpdates: updates, ReturnValues: "FOO",
			})
			return err
		}},
		// The table lookup comes first for an UpdateItem with a legacy parameter, ahead of the
		// placeholders and RVOCCF (#156).
		{"UpdateItemUnusedNameMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: missing, Key: legacyKey(), AttributeUpdates: updates, ExpressionAttributeNames: map[string]string{"#a": "name"},
			})
			return err
		}},
		{"UpdateItemExpectedUnusedNameMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: missing, Key: legacyKey(), Expected: expected, ExpressionAttributeNames: map[string]string{"#a": "name"},
			})
			return err
		}},
		{"UpdateItemInvalidRVOCCFMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: missing, Key: legacyKey(), AttributeUpdates: updates, ReturnValuesOnConditionCheckFailure: "FOO",
			})
			return err
		}},
		{"UpdateItemInvalidReturnValuesMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: missing, Key: legacyKey(), AttributeUpdates: updates, ReturnValues: "FOO",
			})
			return err
		}},
		{"DeleteItemMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: missing, Key: legacyKey(), Expected: expected})
			return err
		}},
		{"DeleteItemInvalidReturnValues", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: aws.String(parityPokemonTable), Key: legacyKey(), Expected: expected, ReturnValues: "FOO",
			})
			return err
		}},
		// Local reports the table and ReturnValues of a request with Expected before its
		// placeholders; minidyn looked at the placeholders first (#156).
		{"PutItemUnusedNameMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: missing, Item: legacyKey(), Expected: expected, ExpressionAttributeNames: map[string]string{"#a": "name"},
			})
			return err
		}},
		{"PutItemBadNameKeyMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: missing, Item: legacyKey(), Expected: expected, ExpressionAttributeNames: map[string]string{"a": "name"},
			})
			return err
		}},
		{"PutItemUnusedNameInvalidReturnValues", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String(parityPokemonTable), Item: legacyKey(), Expected: expected,
				ExpressionAttributeNames: map[string]string{"#a": "name"}, ReturnValues: dynamodbtypes.ReturnValueAllNew,
			})
			return err
		}},
		{"PutItemUnusedNameInvalidTableName", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String("x"), Item: legacyKey(), Expected: expected, ExpressionAttributeNames: map[string]string{"#a": "name"},
			})
			return err
		}},
		{"DeleteItemUnusedNameMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: missing, Key: legacyKey(), Expected: expected, ExpressionAttributeNames: map[string]string{"#a": "name"},
			})
			return err
		}},
		{"DeleteItemBadNameKeyMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: missing, Key: legacyKey(), Expected: expected, ExpressionAttributeNames: map[string]string{"a": "name"},
			})
			return err
		}},
		{"DeleteItemUnusedNameInvalidReturnValues", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: aws.String(parityPokemonTable), Key: legacyKey(), Expected: expected,
				ExpressionAttributeNames: map[string]string{"#a": "name"}, ReturnValues: "FOO",
			})
			return err
		}},
		{"GetItemInvalidTableName", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("x"), Key: legacyKey(), AttributesToGet: []string{"name"}})
			return err
		}},
		{"QueryMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: missing, KeyConditions: map[string]dynamodbtypes.Condition{"id": legacyCondition("001")},
			})
			return err
		}},
		{"QueryLimitZero", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: aws.String(parityPokemonTable), Limit: aws.Int32(0),
				KeyConditions: map[string]dynamodbtypes.Condition{"id": legacyCondition("001")},
			})
			return err
		}},
		{"QueryUnknownIndex", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: aws.String(parityPokemonTable), IndexName: aws.String("nope"),
				KeyConditions: map[string]dynamodbtypes.Condition{"id": legacyCondition("001")},
			})
			return err
		}},
		{"ScanMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: missing, ScanFilter: map[string]dynamodbtypes.Condition{"name": legacyCondition("x")}})
			return err
		}},
		{"ScanUnknownIndex", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{
				TableName: aws.String(parityPokemonTable), IndexName: aws.String("nope"),
				ScanFilter: map[string]dynamodbtypes.Condition{"name": legacyCondition("x")},
			})
			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
				t.Helper()

				ctx := context.Background()
				legacySetup(ctx, t, client)

				return fuzzErrString(tt.call(ctx, client))
			})
		})
	}
}

// DynamoDB Local reports a legacy parameter together with an expression as the mixed-parameter
// error; minidyn reports the legacy parameter. Both reject the request, at the same step.
func TestE2E_LegacyParametersWithExpressions(t *testing.T) {
	const mixed = "Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {%s} Expression parameters: {%s}"

	tests := []struct {
		name      string
		call      func(ctx context.Context, client *dynamodb.Client) error
		minidyn   string
		localWord [2]string
	}{
		{"PutItem", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String(parityPokemonTable), Item: legacyKey(), ConditionExpression: aws.String("attribute_not_exists(id)"),
				Expected: map[string]dynamodbtypes.ExpectedAttributeValue{"id": {Exists: aws.Bool(false)}},
			})
			return err
		}, "Expected; use ConditionExpression", [2]string{"Expected", "ConditionExpression"}},
		// Local reports the mixed-parameter error ahead of the placeholders, and ahead of
		// ReturnConsumedCapacity, which it ignores when it is invalid (#156).
		{"PutItemUndeclaredName", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String(parityPokemonTable), Item: legacyKey(), ConditionExpression: aws.String("attribute_exists(#a)"),
				Expected: map[string]dynamodbtypes.ExpectedAttributeValue{"id": {Exists: aws.Bool(false)}},
			})
			return err
		}, "Expected; use ConditionExpression", [2]string{"Expected", "ConditionExpression"}},
		{"DeleteItemUndeclaredName", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: aws.String(parityPokemonTable), Key: legacyKey(), ConditionExpression: aws.String("attribute_exists(#a)"),
				Expected: map[string]dynamodbtypes.ExpectedAttributeValue{"id": {Exists: aws.Bool(false)}},
			})
			return err
		}, "Expected; use ConditionExpression", [2]string{"Expected", "ConditionExpression"}},
		{"BatchGetItemInvalidReturnConsumedCapacity", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
				ReturnConsumedCapacity: "FOO",
				RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
					parityPokemonTable: {
						Keys: []map[string]dynamodbtypes.AttributeValue{legacyKey()}, AttributesToGet: []string{"name"},
						ProjectionExpression: aws.String("name"),
					},
				},
			})
			return err
		}, "AttributesToGet; use ProjectionExpression", [2]string{"AttributesToGet", "ProjectionExpression"}},
		{"GetItemOfMissingTable", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{
				TableName: aws.String("nomatch"), Key: legacyKey(), AttributesToGet: []string{"name"}, ProjectionExpression: aws.String("name"),
			})
			return err
		}, "AttributesToGet; use ProjectionExpression", [2]string{"AttributesToGet", "ProjectionExpression"}},
		{"QueryKeyConditions", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: aws.String(parityPokemonTable), KeyConditionExpression: aws.String("id = :id"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}},
				KeyConditions:             map[string]dynamodbtypes.Condition{"id": legacyCondition("001")},
			})
			return err
		}, "KeyConditions; use KeyConditionExpression", [2]string{"KeyConditions", "KeyConditionExpression"}},
	}

	for _, tt := range tests {
		t.Run("minidyn/"+tt.name, func(t *testing.T) {
			ctx := context.Background()
			client := newTracedSDKClient(t, setupMinidynEndpoint(t), &traceRecorder{})

			legacySetup(ctx, t, client)
			require.Contains(t, fuzzErrString(tt.call(ctx, client)), legacyRejected+tt.minidyn)
		})

		t.Run("dynamodb-local/"+tt.name, func(t *testing.T) {
			ctx := context.Background()
			client := newTracedSDKClient(t, setupDynamoDBLocalEndpoint(t), &traceRecorder{})

			legacySetup(ctx, t, client)
			require.Contains(t, fuzzErrString(tt.call(ctx, client)),
				"ValidationException: "+fmt.Sprintf(mixed, tt.localWord[0], tt.localWord[1]))
		})
	}
}

// An expression sent as "" is no expression for the mixed-parameter check, and Local accepts the
// legacy parameter, so it reports the empty expression. minidyn rejects a legacy parameter before
// it reads an expression (#156), so it reports the parameter. Both reject the request. UpdateItem
// is not here: it reports the empty expression as Local does
// (TestE2E_UpdateLegacyParameterWithEmptyExpression, #449); Put and Delete still differ (#447).
func TestE2E_LegacyParametersWithEmptyExpression(t *testing.T) {
	tests := []struct {
		name    string
		call    func(ctx context.Context, client *dynamodb.Client) error
		minidyn string
		local   string
	}{
		{"PutItem", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String(parityPokemonTable), Item: legacyKey(), ConditionExpression: aws.String(""),
				Expected: map[string]dynamodbtypes.ExpectedAttributeValue{"id": {Exists: aws.Bool(false)}},
			})
			return err
		}, "Expected; use ConditionExpression", "Invalid ConditionExpression: The expression can not be empty;"},
		{"Scan", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{
				TableName: aws.String(parityPokemonTable), FilterExpression: aws.String(""),
				ScanFilter: map[string]dynamodbtypes.Condition{"name": legacyCondition("Bulbasaur")},
			})
			return err
		}, "ScanFilter; use FilterExpression", "Invalid FilterExpression: The expression can not be empty;"},
	}

	for _, tt := range tests {
		t.Run("minidyn/"+tt.name, func(t *testing.T) {
			ctx := context.Background()
			client := newTracedSDKClient(t, setupMinidynEndpoint(t), &traceRecorder{})

			legacySetup(ctx, t, client)
			require.Contains(t, fuzzErrString(tt.call(ctx, client)), legacyRejected+tt.minidyn)
		})

		t.Run("dynamodb-local/"+tt.name, func(t *testing.T) {
			ctx := context.Background()
			client := newTracedSDKClient(t, setupDynamoDBLocalEndpoint(t), &traceRecorder{})

			legacySetup(ctx, t, client)
			require.Contains(t, fuzzErrString(tt.call(ctx, client)), "ValidationException: "+tt.local)
		})
	}
}
