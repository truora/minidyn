package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const (
	legacyMessage = "minidyn does not support the legacy parameter "
	// mixedMessage is DynamoDB Local's answer to a legacy parameter next to a ConditionExpression (#447).
	mixedMessage = "Can not use both expression and non-expression parameters in the same request: " +
		"Non-expression parameters: {Expected} Expression parameters: {ConditionExpression}"
	namesWithoutExpressionMessage = "ExpressionAttributeNames can only be specified when using expressions"
)

func legacyCondition(value string) dynamodbtypes.Condition {
	return dynamodbtypes.Condition{
		ComparisonOperator: dynamodbtypes.ComparisonOperatorEq,
		AttributeValueList: []dynamodbtypes.AttributeValue{&dynamodbtypes.AttributeValueMemberS{Value: value}},
	}
}

// minidyn rejects the legacy, non-expression parameters instead of ignoring them (#156), in every
// operation that takes them.
func TestLegacyParametersAreRejected(t *testing.T) {
	c := require.New(t)
	client := setupClient(tableName)
	ctx := context.Background()

	c.NoError(ensurePokemonTable(client))
	c.NoError(createPokemon(client, pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}))

	key := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}}
	item := map[string]dynamodbtypes.AttributeValue{
		"id":   &dynamodbtypes.AttributeValueMemberS{Value: "001"},
		"name": &dynamodbtypes.AttributeValueMemberS{Value: "Impostor"},
	}
	expected := map[string]dynamodbtypes.ExpectedAttributeValue{"id": {Exists: aws.Bool(false)}}
	table := aws.String(tableName)

	tests := []struct {
		name string
		call func() error
		want string
	}{
		{"PutItemExpected", func() error {
			_, callErr := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: item, Expected: expected})
			return callErr
		}, "Expected; use ConditionExpression"},
		{"PutItemConditionalOperator", func() error {
			_, callErr := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: item, ConditionalOperator: dynamodbtypes.ConditionalOperatorOr})
			return callErr
		}, "ConditionalOperator; use ConditionExpression"},
		{"UpdateItemExpected", func() error {
			_, callErr := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: table, Key: key, Expected: expected})
			return callErr
		}, "Expected; use ConditionExpression"},
		{"UpdateItemAttributeUpdates", func() error {
			_, callErr := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: key,
				AttributeUpdates: map[string]dynamodbtypes.AttributeValueUpdate{
					"name": {Action: dynamodbtypes.AttributeActionPut, Value: &dynamodbtypes.AttributeValueMemberS{Value: "Ivysaur"}},
				},
			})
			return callErr
		}, "AttributeUpdates; use UpdateExpression"},
		{"DeleteItemExpected", func() error {
			_, callErr := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key, Expected: expected})
			return callErr
		}, "Expected; use ConditionExpression"},
		{"DeleteItemConditionalOperator", func() error {
			_, callErr := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key, ConditionalOperator: dynamodbtypes.ConditionalOperatorAnd})
			return callErr
		}, "ConditionalOperator; use ConditionExpression"},
		{"GetItemAttributesToGet", func() error {
			_, callErr := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key, AttributesToGet: []string{"name"}})
			return callErr
		}, "AttributesToGet; use ProjectionExpression"},
		{"BatchGetItemAttributesToGet", func() error {
			_, callErr := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				tableName: {Keys: []map[string]dynamodbtypes.AttributeValue{key}, AttributesToGet: []string{"name"}},
			}})
			return callErr
		}, "AttributesToGet; use ProjectionExpression"},
		{"QueryKeyConditions", func() error {
			_, callErr := client.Query(ctx, &dynamodb.QueryInput{
				TableName: table, KeyConditions: map[string]dynamodbtypes.Condition{"id": legacyCondition("001")},
			})
			return callErr
		}, "KeyConditions; use KeyConditionExpression"},
		{"QueryKeyConditionsWithExpression", func() error {
			_, callErr := client.Query(ctx, &dynamodb.QueryInput{
				TableName:                 table,
				KeyConditions:             map[string]dynamodbtypes.Condition{"id": legacyCondition("001")},
				KeyConditionExpression:    aws.String("id = :id"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}},
			})
			return callErr
		}, "KeyConditions; use KeyConditionExpression"},
		{"QueryQueryFilter", func() error {
			_, callErr := client.Query(ctx, &dynamodb.QueryInput{
				TableName:                 table,
				KeyConditionExpression:    aws.String("id = :id"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}},
				QueryFilter:               map[string]dynamodbtypes.Condition{"name": legacyCondition("x")},
			})
			return callErr
		}, "QueryFilter; use FilterExpression"},
		{"QueryAttributesToGet", func() error {
			_, callErr := client.Query(ctx, &dynamodb.QueryInput{
				TableName:                 table,
				KeyConditionExpression:    aws.String("id = :id"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}},
				AttributesToGet:           []string{"name"},
			})
			return callErr
		}, "AttributesToGet; use ProjectionExpression"},
		{"ScanScanFilter", func() error {
			_, callErr := client.Scan(ctx, &dynamodb.ScanInput{
				TableName: table, ScanFilter: map[string]dynamodbtypes.Condition{"name": legacyCondition("x")},
			})
			return callErr
		}, "ScanFilter; use FilterExpression"},
		{"ScanAttributesToGet", func() error {
			_, callErr := client.Scan(ctx, &dynamodb.ScanInput{TableName: table, AttributesToGet: []string{"name"}})
			return callErr
		}, "AttributesToGet; use ProjectionExpression"},
		{"ScanConditionalOperator", func() error {
			_, callErr := client.Scan(ctx, &dynamodb.ScanInput{TableName: table, ConditionalOperator: dynamodbtypes.ConditionalOperatorOr})
			return callErr
		}, "ConditionalOperator; use FilterExpression"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			callErr := tt.call()
			require.Error(t, callErr)
			require.ErrorContains(t, callErr, "ValidationException")
			require.ErrorContains(t, callErr, legacyMessage+tt.want)
		})
	}

	stored, err := getPokemon(client, "001")
	c.NoError(err)
	c.Equal("Bulbasaur", stored["name"].(*dynamodbtypes.AttributeValueMemberS).Value)
}

// An empty map or list is no parameter, as in DynamoDB; the parameters do not change the
// position of the other errors of a request that has none (#156).
func TestLegacyParametersEmptyAreNotRejected(t *testing.T) {
	c := require.New(t)
	client := setupClient(tableName)
	ctx := context.Background()

	c.NoError(ensurePokemonTable(client))

	key := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}}

	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(tableName),
		Item:      key,
		Expected:  map[string]dynamodbtypes.ExpectedAttributeValue{},
	})
	c.NoError(err)

	_, err = client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(tableName), Key: key, AttributesToGet: []string{}})
	c.NoError(err)

	_, err = client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(tableName), ScanFilter: map[string]dynamodbtypes.Condition{}})
	c.NoError(err)
}

// Where DynamoDB Local reports the mixed-parameter error is where minidyn reports a legacy
// parameter (#156): a GetItem and a BatchGetItem before the table is looked up, a write after it.
func TestLegacyParametersPosition(t *testing.T) {
	client := setupClient(tableName)
	ctx := context.Background()

	require.NoError(t, ensurePokemonTable(client))

	key := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}}

	_, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("missing"), Key: key, AttributesToGet: []string{"name"}})
	require.ErrorContains(t, err, legacyMessage+"AttributesToGet")

	_, err = client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("x"), Key: key, AttributesToGet: []string{"name"}})
	require.ErrorContains(t, err, "Invalid table/index name")

	_, err = client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
		"x": {Keys: []map[string]dynamodbtypes.AttributeValue{key}, AttributesToGet: []string{"name"}},
	}})
	require.ErrorContains(t, err, legacyMessage+"AttributesToGet")

	_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String("missing"), Item: key,
		Expected: map[string]dynamodbtypes.ExpectedAttributeValue{"id": {Exists: aws.Bool(false)}},
	})
	require.ErrorContains(t, err, "ResourceNotFoundException")

	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(tableName), Key: map[string]dynamodbtypes.AttributeValue{"zz": &dynamodbtypes.AttributeValueMemberS{Value: "1"}},
		Expected: map[string]dynamodbtypes.ExpectedAttributeValue{"id": {Exists: aws.Bool(false)}},
	})
	require.ErrorContains(t, err, legacyMessage+"Expected")

	_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(tableName), Item: key, ReturnValues: "ALL_NEW",
		Expected: map[string]dynamodbtypes.ExpectedAttributeValue{"id": {Exists: aws.Bool(false)}},
	})
	require.ErrorContains(t, err, "Return values set to invalid value")
}

// A write with a legacy parameter and a placeholder that is undeclared or unused reports, as Local
// does, the missing table and ReturnValues first, then the legacy parameter, then the placeholders
// (#156). Probed on Local 3.3.2: Expected with an undeclared #a in the ConditionExpression is the
// mixed-parameter error, a missing table or a bad ReturnValues wins over it.
func TestLegacyParametersComeBeforeThePlaceholders(t *testing.T) {
	client := setupClient(tableName)
	ctx := context.Background()

	require.NoError(t, ensurePokemonTable(client))

	key := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}}
	expected := map[string]dynamodbtypes.ExpectedAttributeValue{"id": {Exists: aws.Bool(false)}}
	undeclared := aws.String("attribute_exists(#a)")
	unused := map[string]string{"#a": "name"}
	badKey := map[string]string{"a": "name"}

	puts := func(table string, mut func(*dynamodb.PutItemInput)) error {
		in := &dynamodb.PutItemInput{TableName: aws.String(table), Item: key, Expected: expected}
		mut(in)
		_, err := client.PutItem(ctx, in)

		return err
	}
	deletes := func(table string, mut func(*dynamodb.DeleteItemInput)) error {
		in := &dynamodb.DeleteItemInput{TableName: aws.String(table), Key: key, Expected: expected}
		mut(in)
		_, err := client.DeleteItem(ctx, in)

		return err
	}

	updates := func(table string, mut func(*dynamodb.UpdateItemInput)) error {
		in := &dynamodb.UpdateItemInput{
			TableName: aws.String(table), Key: key,
			AttributeUpdates: map[string]dynamodbtypes.AttributeValueUpdate{"name": {Action: dynamodbtypes.AttributeActionPut, Value: &dynamodbtypes.AttributeValueMemberS{Value: "x"}}},
		}
		mut(in)
		_, err := client.UpdateItem(ctx, in)

		return err
	}

	tests := []struct {
		name string
		err  error
		want string
	}{
		// Local reports names sent with no condition ahead of the legacy parameter, which it accepts
		// alone, and the mixed-parameter error ahead of the placeholders of a condition (#447).
		{"PutUndeclaredName", puts(tableName, func(in *dynamodb.PutItemInput) { in.ConditionExpression = undeclared }), mixedMessage},
		{"PutUnusedName", puts(tableName, func(in *dynamodb.PutItemInput) { in.ExpressionAttributeNames = unused }), namesWithoutExpressionMessage},
		{"PutBadNameKey", puts(tableName, func(in *dynamodb.PutItemInput) { in.ExpressionAttributeNames = badKey }), namesWithoutExpressionMessage},
		// An expression sent as "" is no expression for the mixed-parameter error: Local reports its
		// own error, not the legacy parameter's.
		{"PutEmptyCondition", puts(tableName, func(in *dynamodb.PutItemInput) { in.ConditionExpression = aws.String("") }), "Invalid ConditionExpression: The expression can not be empty"},
		{"DeleteEmptyCondition", deletes(tableName, func(in *dynamodb.DeleteItemInput) { in.ConditionExpression = aws.String("") }), "Invalid ConditionExpression: The expression can not be empty"},
		{"PutUnusedNameMissingTable", puts("missing", func(in *dynamodb.PutItemInput) { in.ExpressionAttributeNames = unused }), "ResourceNotFoundException"},
		{"PutBadNameKeyMissingTable", puts("missing", func(in *dynamodb.PutItemInput) { in.ExpressionAttributeNames = badKey }), "ResourceNotFoundException"},
		{"PutUnusedNameBadReturnValues", puts(tableName, func(in *dynamodb.PutItemInput) {
			in.ExpressionAttributeNames = unused
			in.ReturnValues = "ALL_NEW"
		}), "Return values set to invalid value"},
		{"UpdateUnusedNameMissingTable", updates("missing", func(in *dynamodb.UpdateItemInput) { in.ExpressionAttributeNames = unused }), "ResourceNotFoundException"},
		{"UpdateExpectedUnusedNameMissingTable", updates("missing", func(in *dynamodb.UpdateItemInput) {
			in.AttributeUpdates = nil
			in.Expected = expected
			in.ExpressionAttributeNames = unused
		}), "ResourceNotFoundException"},
		{"UpdateBadNameKeyMissingTable", updates("missing", func(in *dynamodb.UpdateItemInput) { in.ExpressionAttributeNames = badKey }), "ResourceNotFoundException"},
		{"UpdateBadRVOCCFMissingTable", updates("missing", func(in *dynamodb.UpdateItemInput) { in.ReturnValuesOnConditionCheckFailure = "FOO" }), "ResourceNotFoundException"},
		{"UpdateBadReturnValuesMissingTable", updates("missing", func(in *dynamodb.UpdateItemInput) { in.ReturnValues = "FOO" }), "ResourceNotFoundException"},
		// Local reports names sent with no expression ahead of the legacy parameter, which it accepts
		// when no expression is next to it (#243).
		{"UpdateUnusedName", updates(tableName, func(in *dynamodb.UpdateItemInput) { in.ExpressionAttributeNames = unused }), namesWithoutExpressionMessage},
		{"DeleteUndeclaredName", deletes(tableName, func(in *dynamodb.DeleteItemInput) { in.ConditionExpression = undeclared }), mixedMessage},
		{"DeleteUnusedName", deletes(tableName, func(in *dynamodb.DeleteItemInput) { in.ExpressionAttributeNames = unused }), namesWithoutExpressionMessage},
		{"DeleteBadNameKey", deletes(tableName, func(in *dynamodb.DeleteItemInput) { in.ExpressionAttributeNames = badKey }), namesWithoutExpressionMessage},
		{"DeleteUnusedNameMissingTable", deletes("missing", func(in *dynamodb.DeleteItemInput) { in.ExpressionAttributeNames = unused }), "ResourceNotFoundException"},
		{"DeleteBadNameKeyMissingTable", deletes("missing", func(in *dynamodb.DeleteItemInput) { in.ExpressionAttributeNames = badKey }), "ResourceNotFoundException"},
		{"DeleteUnusedNameBadReturnValues", deletes(tableName, func(in *dynamodb.DeleteItemInput) {
			in.ExpressionAttributeNames = unused
			in.ReturnValues = "ALL_NEW"
		}), "Return values set to invalid value"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.ErrorContains(t, tt.err, tt.want)
		})
	}
}

// A BatchGetItem reports a legacy parameter before ReturnConsumedCapacity, as Local reports the
// mixed-parameter error ahead of everything, and before an emulated failure, which comes after the
// validation of the input (D13).
func TestBatchGetItemLegacyParametersComeFirst(t *testing.T) {
	ctx := context.Background()
	legacy := map[string]dynamodbtypes.KeysAndAttributes{
		"pokemons": {Keys: []batchKey{keyID("1")}, AttributesToGet: []string{"name"}},
	}

	t.Run("an invalid ReturnConsumedCapacity", func(t *testing.T) {
		_, err := pokemonsClient(t).BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: legacy, ReturnConsumedCapacity: "FOO"})
		require.ErrorContains(t, err, legacyMessage+"AttributesToGet")
	})

	t.Run("an emulated failure", func(t *testing.T) {
		client := pokemonsClient(t)
		EmulateFailure(client, FailureConditionInternalServerError)

		_, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: legacy})
		require.ErrorContains(t, err, legacyMessage+"AttributesToGet")
	})
}
