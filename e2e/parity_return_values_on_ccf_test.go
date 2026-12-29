package e2e

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// ReturnValuesOnConditionCheckFailure on PutItem, DeleteItem and the transactional Put and
// Delete: ALL_OLD returns the existing item, NONE (or unset) returns nothing, and a missing
// item has nothing to return.

type ccfMode = dynamodbtypes.ReturnValuesOnConditionCheckFailure

func parityPokemonKey(id string) map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: id}}
}

// parityCCFItemName summarizes a failed conditional write: the normalized error and the name of
// the item DynamoDB attached to it ("<none>" when there is no item).
func parityCCFItemName(t *testing.T, err error) []any {
	t.Helper()

	var ccf *dynamodbtypes.ConditionalCheckFailedException
	if !errors.As(err, &ccf) {
		return []any{normalizeSDKErrorString(err.Error())}
	}

	name := "<none>"
	if ccf.Item != nil {
		name = parityAttrValueString(ccf.Item["name"])
	}

	return []any{normalizeSDKErrorString(err.Error()), name, len(ccf.Item)}
}

// parityCancelReasonSummary summarizes a canceled transaction: the normalized error and, for
// each cancellation reason, its code and the item name ("<none>" when absent).
func parityCancelReasonSummary(t *testing.T, err error) []any {
	t.Helper()

	var tce *dynamodbtypes.TransactionCanceledException
	if !errors.As(err, &tce) {
		return []any{normalizeSDKErrorString(err.Error())}
	}

	out := []any{normalizeSDKErrorString(err.Error())}

	for _, reason := range tce.CancellationReasons {
		name := "<none>"
		if reason.Item != nil {
			name = parityAttrValueString(reason.Item["name"])
		}

		out = append(out, aws.ToString(reason.Code), name, len(reason.Item))
	}

	return out
}

func parityCCFSetup(ctx context.Context, t *testing.T, client *dynamodb.Client, seed bool) {
	t.Helper()

	parityCreatePokemonTable(ctx, t, client)

	if seed {
		parityCreatePokemon(ctx, t, client, parityPokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	}
}

func parityCCFPut(mode ccfMode, condition string, seed bool) func(t *testing.T, client *dynamodb.Client) any {
	return func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()
		ctx := context.Background()

		parityCCFSetup(ctx, t, client, seed)

		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
			TableName:                           aws.String(parityPokemonTable),
			Item:                                parityMarshalPokemon(t, parityPokemon{ID: "001", Type: "fire", Name: "Impostor"}),
			ConditionExpression:                 aws.String(condition),
			ReturnValuesOnConditionCheckFailure: mode,
		})
		require.Error(t, err)

		return parityCCFItemName(t, err)
	}
}

func parityCCFDelete(mode ccfMode, condition string, seed bool) func(t *testing.T, client *dynamodb.Client) any {
	return func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()
		ctx := context.Background()

		parityCCFSetup(ctx, t, client, seed)

		_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
			TableName:                           aws.String(parityPokemonTable),
			Key:                                 parityPokemonKey("001"),
			ConditionExpression:                 aws.String(condition),
			ReturnValuesOnConditionCheckFailure: mode,
		})
		require.Error(t, err)

		return parityCCFItemName(t, err)
	}
}

func parityCCFTransactPut(mode ccfMode, condition string, seed bool) func(t *testing.T, client *dynamodb.Client) any {
	return func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()
		ctx := context.Background()

		parityCCFSetup(ctx, t, client, seed)

		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			TransactItems: []dynamodbtypes.TransactWriteItem{
				{Put: &dynamodbtypes.Put{
					TableName:                           aws.String(parityPokemonTable),
					Item:                                parityMarshalPokemon(t, parityPokemon{ID: "001", Type: "fire", Name: "Impostor"}),
					ConditionExpression:                 aws.String(condition),
					ReturnValuesOnConditionCheckFailure: mode,
				}},
			},
		})
		require.Error(t, err)

		return parityCancelReasonSummary(t, err)
	}
}

func parityCCFTransactDelete(mode ccfMode, condition string, seed bool) func(t *testing.T, client *dynamodb.Client) any {
	return func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()
		ctx := context.Background()

		parityCCFSetup(ctx, t, client, seed)

		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			TransactItems: []dynamodbtypes.TransactWriteItem{
				{Delete: &dynamodbtypes.Delete{
					TableName:                           aws.String(parityPokemonTable),
					Key:                                 parityPokemonKey("001"),
					ConditionExpression:                 aws.String(condition),
					ReturnValuesOnConditionCheckFailure: mode,
				}},
			},
		})
		require.Error(t, err)

		return parityCancelReasonSummary(t, err)
	}
}

func parityCCFUpdate(mode ccfMode, condition string, seed bool) func(t *testing.T, client *dynamodb.Client) any {
	return func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()
		ctx := context.Background()

		parityCCFSetup(ctx, t, client, seed)

		_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                           aws.String(parityPokemonTable),
			Key:                                 parityPokemonKey("001"),
			UpdateExpression:                    aws.String("SET #n = :v"),
			ConditionExpression:                 aws.String(condition),
			ExpressionAttributeNames:            map[string]string{"#n": "name"},
			ExpressionAttributeValues:           map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberS{Value: "Impostor"}},
			ReturnValuesOnConditionCheckFailure: mode,
		})
		require.Error(t, err)

		return parityCCFItemName(t, err)
	}
}

func parityCCFTransactUpdate(mode ccfMode, condition string, seed bool) func(t *testing.T, client *dynamodb.Client) any {
	return func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()
		ctx := context.Background()

		parityCCFSetup(ctx, t, client, seed)

		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			TransactItems: []dynamodbtypes.TransactWriteItem{
				{Update: &dynamodbtypes.Update{
					TableName:                           aws.String(parityPokemonTable),
					Key:                                 parityPokemonKey("001"),
					UpdateExpression:                    aws.String("SET #n = :v"),
					ConditionExpression:                 aws.String(condition),
					ExpressionAttributeNames:            map[string]string{"#n": "name"},
					ExpressionAttributeValues:           map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberS{Value: "Impostor"}},
					ReturnValuesOnConditionCheckFailure: mode,
				}},
			},
		})
		require.Error(t, err)

		return parityCancelReasonSummary(t, err)
	}
}

func parityCCFTransactConditionCheck(mode ccfMode, condition string, seed bool) func(t *testing.T, client *dynamodb.Client) any {
	return func(t *testing.T, client *dynamodb.Client) any {
		t.Helper()
		ctx := context.Background()

		parityCCFSetup(ctx, t, client, seed)

		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			TransactItems: []dynamodbtypes.TransactWriteItem{
				{ConditionCheck: &dynamodbtypes.ConditionCheck{
					TableName:                           aws.String(parityPokemonTable),
					Key:                                 parityPokemonKey("001"),
					ConditionExpression:                 aws.String(condition),
					ReturnValuesOnConditionCheckFailure: mode,
				}},
			},
		})
		require.Error(t, err)

		return parityCancelReasonSummary(t, err)
	}
}

// A condition that matches another item but not the target must still fail the delete.
func parityCCFDeleteOtherItemMatches(t *testing.T, client *dynamodb.Client) any {
	t.Helper()
	ctx := context.Background()

	parityCreatePokemonTable(ctx, t, client)
	parityCreatePokemon(ctx, t, client, parityPokemon{ID: "001", Type: "grass", Name: "Bulbasaur"})
	parityCreatePokemon(ctx, t, client, parityPokemon{ID: "002", Type: "fire", Name: "Charmander"})

	_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName:                 aws.String(parityPokemonTable),
		Key:                       parityPokemonKey("002"),
		ConditionExpression:       aws.String("#t = :t"),
		ExpressionAttributeNames:  map[string]string{"#t": "type"},
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":t": &dynamodbtypes.AttributeValueMemberS{Value: "grass"}},
	})
	require.Error(t, err)

	out, gerr := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(parityPokemonTable), Key: parityPokemonKey("002")})
	require.NoError(t, gerr)

	return []any{parityCCFItemName(t, err), len(out.Item)}
}

func TestE2E_ReturnValuesOnConditionCheckFailure(t *testing.T) {
	ahead := map[string]enumAhead{
		"UpdateItemInvalidValue": {enumBare(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure")), enumOne(enumOnConditionFailure("BOGUS", "returnValuesOnConditionCheckFailure"))},
	}

	const (
		allOld = dynamodbtypes.ReturnValuesOnConditionCheckFailureAllOld
		none   = dynamodbtypes.ReturnValuesOnConditionCheckFailureNone
		bogus  = ccfMode("BOGUS")
		// failsOnExisting fails when the item exists, failsOnMissing when it does not.
		failsOnExisting = "attribute_not_exists(id)"
		failsOnMissing  = "attribute_exists(id)"
	)

	tests := []struct {
		name string
		fn   func(t *testing.T, client *dynamodb.Client) any
	}{
		{"PutItemAllOld", parityCCFPut(allOld, failsOnExisting, true)},
		{"PutItemNone", parityCCFPut(none, failsOnExisting, true)},
		{"PutItemUnset", parityCCFPut("", failsOnExisting, true)},
		{"PutItemAllOldMissingItem", parityCCFPut(allOld, failsOnMissing, false)},
		{"PutItemInvalidValue", parityCCFPut(bogus, failsOnExisting, true)},
		{"DeleteItemAllOld", parityCCFDelete(allOld, failsOnExisting, true)},
		{"DeleteItemNone", parityCCFDelete(none, failsOnExisting, true)},
		{"DeleteItemUnset", parityCCFDelete("", failsOnExisting, true)},
		{"DeleteItemAllOldMissingItem", parityCCFDelete(allOld, failsOnMissing, false)},
		{"DeleteItemInvalidValue", parityCCFDelete(bogus, failsOnExisting, true)},
		{"TransactPutAllOld", parityCCFTransactPut(allOld, failsOnExisting, true)},
		{"TransactPutNone", parityCCFTransactPut(none, failsOnExisting, true)},
		{"TransactPutAllOldMissingItem", parityCCFTransactPut(allOld, failsOnMissing, false)},
		{"TransactDeleteAllOld", parityCCFTransactDelete(allOld, failsOnExisting, true)},
		{"TransactDeleteNone", parityCCFTransactDelete(none, failsOnExisting, true)},
		{"TransactDeleteAllOldMissingItem", parityCCFTransactDelete(allOld, failsOnMissing, false)},
		{"UpdateItemInvalidValue", parityCCFUpdate(bogus, failsOnExisting, true)},
		{"DeleteItemConditionMatchesOtherItem", parityCCFDeleteOtherItemMatches},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runEnumOrder(t, ahead, tt.name, "", tt.fn)
		})
	}
}

// TestE2E_TransactReturnValuesOnConditionCheckFailureInvalidValue covers a
// ReturnValuesOnConditionCheckFailure outside ALL_OLD and NONE on the Put, Delete, Update and
// ConditionCheck of TransactWriteItems.
//
// This is not a RunE2E parity case because DynamoDB Local does not validate the value inside a
// transaction: it cancels the transaction with ConditionalCheckFailed. The API reference lists
// "Valid Values: ALL_OLD | NONE" for these shapes, so minidyn rejects the whole request with a
// ValidationException. The test pins both sides every run: when Local starts validating, this
// should become RunE2E parity cases. Real DynamoDB verification is tracked in #224.
func TestE2E_TransactReturnValuesOnConditionCheckFailureInvalidValue(t *testing.T) {
	const (
		bogus           = ccfMode("BOGUS")
		failsOnExisting = "attribute_not_exists(id)"
	)

	ops := []struct {
		name  string
		shape string
		fn    func(t *testing.T, client *dynamodb.Client) any
	}{
		{"TransactPut", "put", parityCCFTransactPut(bogus, failsOnExisting, true)},
		{"TransactDelete", "delete", parityCCFTransactDelete(bogus, failsOnExisting, true)},
		{"TransactUpdate", "update", parityCCFTransactUpdate(bogus, failsOnExisting, true)},
		{"TransactConditionCheck", "conditionCheck", parityCCFTransactConditionCheck(bogus, failsOnExisting, true)},
	}

	for _, op := range ops {
		t.Run(op.name, func(t *testing.T) {
			t.Run("minidyn", func(t *testing.T) {
				got := op.fn(t, newTracedSDKClient(t, setupMinidynEndpoint(t), &traceRecorder{})).([]any)

				// A ValidationException, not a cancellation: the summary has only the error.
				require.Len(t, got, 1)
				require.Contains(t, got[0],
					"ValidationException: 1 validation error detected: Value 'BOGUS' at 'transactItems.1.member."+op.shape+
						".returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]")
			})

			t.Run("dynamodb-local", func(t *testing.T) {
				got := op.fn(t, newTracedSDKClient(t, setupDynamoDBLocalEndpoint(t), &traceRecorder{})).([]any)

				// DynamoDB Local does not validate the value: the failed condition cancels it.
				require.Len(t, got, 4)
				require.Equal(t, "ConditionalCheckFailed", got[1])
			})
		})
	}
}
