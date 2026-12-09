package client

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// A transactional ConditionCheck or Get with an invalid key fails as a ValidationException, with
// the message of the same key in a GetItem. Two kinds of problem are a cancelled transaction, as on
// DynamoDB Local: a key type mismatch (a ConditionCheck item is cancelled with ValidationError, #274)
// and, for a Get only, a key of the wrong shape (the transaction is cancelled with no reasons, #367,
// #181).
func TestTransactInvalidKeys(t *testing.T) {
	client := setupClient(tableName)

	require.NoError(t, ensurePokemonTable(client))
	putPokemon(t, client, "001", "Bulbasaur")

	s := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }
	n := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberN{Value: v} }

	tests := []struct {
		name string
		key  map[string]dynamodbtypes.AttributeValue
		want string
	}{
		{"NoAttributes", map[string]dynamodbtypes.AttributeValue{}, "The number of conditions on the keys is invalid | expected keys: 1; got keys: 0"},
		{"ExtraAttribute", map[string]dynamodbtypes.AttributeValue{"id": s("1"), "x": s("2")}, "The number of conditions on the keys is invalid | expected keys: 1; got keys: 2"},
		{"NotTheKeyAttribute", map[string]dynamodbtypes.AttributeValue{"zzz": s("1")}, "One of the required keys was not given a value | missing: hash key"},
		{"WrongType", map[string]dynamodbtypes.AttributeValue{"id": n("1")}, "One or more parameter values were invalid: Type mismatch for key | field: id; expected: S; actual: N"},
		{"InvalidNumber", map[string]dynamodbtypes.AttributeValue{"id": n("abc")}, "A value provided cannot be converted into a number | path: id; number: abc"},
		{"EmptyString", map[string]dynamodbtypes.AttributeValue{"id": s("")}, "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: id"},
	}

	requireTransactKeyErrors(t, client, tableName, tests)
}

// A ConditionCheck on a missing item evaluates its condition against an empty item: it passes
// attribute_not_exists, and reports no item with ReturnValuesOnConditionCheckFailure ALL_OLD.
func TestTransactConditionCheckMissingItem(t *testing.T) {
	client := setupClient(tableName)

	require.NoError(t, ensurePokemonTable(client))
	key := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "404"}}

	_, err := client.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{
		TransactItems: []dynamodbtypes.TransactWriteItem{{ConditionCheck: &dynamodbtypes.ConditionCheck{
			TableName: aws.String(tableName), Key: key, ConditionExpression: aws.String("attribute_not_exists(id)"),
		}}},
	})
	require.NoError(t, err)

	_, err = client.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{
		TransactItems: []dynamodbtypes.TransactWriteItem{{ConditionCheck: &dynamodbtypes.ConditionCheck{
			TableName: aws.String(tableName), Key: key, ConditionExpression: aws.String("attribute_exists(id)"),
			ReturnValuesOnConditionCheckFailure: dynamodbtypes.ReturnValuesOnConditionCheckFailureAllOld,
		}}},
	})

	var canceled *dynamodbtypes.TransactionCanceledException

	require.ErrorAs(t, err, &canceled)
	require.Len(t, canceled.CancellationReasons, 1)
	require.Equal(t, "ConditionalCheckFailed", aws.ToString(canceled.CancellationReasons[0].Code))
	require.Empty(t, canceled.CancellationReasons[0].Item)
}

func requireTransactKeyErrors(t *testing.T, client FakeClient, table string, tests []struct {
	name string
	key  map[string]dynamodbtypes.AttributeValue
	want string
},
) {
	t.Helper()

	for _, tt := range tests {
		t.Run("ConditionCheck"+tt.name, func(t *testing.T) {
			_, err := client.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{
				TransactItems: []dynamodbtypes.TransactWriteItem{{ConditionCheck: &dynamodbtypes.ConditionCheck{
					TableName: aws.String(table), Key: tt.key, ConditionExpression: aws.String("attribute_exists(id)"),
				}}},
			})
			if tt.name == "WrongType" || tt.name == "WrongRangeType" {
				// DynamoDB cancels the transaction with a ValidationError reason (#274, #181).
				requireCancellationReason(t, err, "ValidationError", strings.Split(tt.want, " | ")[0])

				return
			}

			requireValidationError(t, err, tt.want)
		})

		t.Run("Get"+tt.name, func(t *testing.T) {
			_, err := client.TransactGetItems(context.Background(), &dynamodb.TransactGetItemsInput{
				TransactItems: []dynamodbtypes.TransactGetItem{{Get: &dynamodbtypes.Get{TableName: aws.String(table), Key: tt.key}}},
			})
			if getKeyCancels(tt.name) {
				// DynamoDB cancels the transaction, with no reason per item (#367, #181).
				requireGetKeyCancellation(t, err, tt.want)

				return
			}

			requireValidationError(t, err, tt.want)
		})
	}
}

// getKeyCancels reports whether a TransactGetItems with the key problem of the case is cancelled by
// DynamoDB Local, which does so for a scalar of the wrong type and for a key of the wrong shape; the
// other problems of a key are a ValidationException.
func getKeyCancels(name string) bool {
	switch name {
	case "WrongType", "WrongRangeType", "NoAttributes", "ExtraAttribute", "NotTheKeyAttribute", "MissingRangeKey":
		return true
	}

	return false
}

// requireGetKeyCancellation requires the TransactionCanceledException DynamoDB Local answers a
// TransactGetItems with: the text of the key problem as the message of the exception, and no
// cancellation reasons.
func requireGetKeyCancellation(t *testing.T, err error, want string) {
	t.Helper()

	var canceled *dynamodbtypes.TransactionCanceledException

	require.ErrorAs(t, err, &canceled)
	require.Equal(t, want, aws.ToString(canceled.Message))
	require.Nil(t, canceled.CancellationReasons)
}

// The same guard on a table with a hash and a range key.
func TestTransactInvalidKeysHashAndRange(t *testing.T) {
	client := setupClient(tableName)

	require.NoError(t, AddTable(context.Background(), client, tableName+"-ranged", "id", "name"))

	s := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }
	n := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberN{Value: v} }

	tests := []struct {
		name string
		key  map[string]dynamodbtypes.AttributeValue
		want string
	}{
		{"MissingRangeKey", map[string]dynamodbtypes.AttributeValue{"id": s("1")}, "The number of conditions on the keys is invalid | expected keys: 2; got keys: 1"},
		{"WrongRangeType", map[string]dynamodbtypes.AttributeValue{"id": s("1"), "name": n("1")}, "One or more parameter values were invalid: Type mismatch for key | field: name; expected: S; actual: N"},
		{"EmptyHash", map[string]dynamodbtypes.AttributeValue{"id": s(""), "name": s("x")}, "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: id"},
	}

	requireTransactKeyErrors(t, client, tableName+"-ranged", tests)
}

func requireCancellationReason(t *testing.T, err error, code, message string) {
	t.Helper()

	var canceled *dynamodbtypes.TransactionCanceledException

	require.ErrorAs(t, err, &canceled)
	require.Len(t, canceled.CancellationReasons, 1)
	require.Equal(t, code, aws.ToString(canceled.CancellationReasons[0].Code))
	require.Equal(t, message, aws.ToString(canceled.CancellationReasons[0].Message))
}

func requireValidationError(t *testing.T, err error, want string) {
	t.Helper()

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, "ValidationException", apiErr.ErrorCode())
	require.Equal(t, want, apiErr.ErrorMessage())
}

// A TransactGetItems whose key holds a String, a Number or a Binary of another type than the key
// attribute's cancels the transaction with the type mismatch as its message and no reasons, ahead
// of ReturnConsumedCapacity and of any item after it, as DynamoDB Local does (#367). The other
// problems of an item keep their order.
func TestTransactGetItemsKeyTypeMismatchOrder(t *testing.T) {
	client := setupClient(tableName)
	require.NoError(t, ensurePokemonTable(client))
	require.NoError(t, createPokemon(client, pokemon{ID: "001", Name: "Bulbasaur"}))

	good := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}}
	wrong := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberN{Value: "1"}}
	binary := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberB{Value: []byte("a")}}
	set := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberSS{Value: []string{"a"}}}
	badNumber := map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberN{Value: "abc"}}
	get := func(table string, key map[string]dynamodbtypes.AttributeValue) dynamodbtypes.TransactGetItem {
		return dynamodbtypes.TransactGetItem{Get: &dynamodbtypes.Get{TableName: aws.String(table), Key: key}}
	}
	const mismatch = "One or more parameter values were invalid: Type mismatch for key | field: id; expected: S; actual: "

	tests := []struct {
		name     string
		items    []dynamodbtypes.TransactGetItem
		capacity dynamodbtypes.ReturnConsumedCapacity
		want     string // the message of a cancelled transaction
		invalid  string // the message of a ValidationException
	}{
		{name: "Wrong", items: []dynamodbtypes.TransactGetItem{get(tableName, wrong)}, want: mismatch + "N"},
		{name: "Binary", items: []dynamodbtypes.TransactGetItem{get(tableName, binary)}, want: mismatch + "B"},
		{name: "AfterAValidOne", items: []dynamodbtypes.TransactGetItem{get(tableName, good), get(tableName, wrong)}, want: mismatch + "N"},
		{name: "BeforeABadNumber", items: []dynamodbtypes.TransactGetItem{get(tableName, wrong), get(tableName, badNumber)}, want: mismatch + "N"},
		{name: "BeforeASet", items: []dynamodbtypes.TransactGetItem{get(tableName, wrong), get(tableName, set)}, want: mismatch + "N"},
		{name: "BeforeAMissingTable", items: []dynamodbtypes.TransactGetItem{get(tableName, wrong), get("nope", good)}, want: mismatch + "N"},
		{name: "AfterABadNumber", items: []dynamodbtypes.TransactGetItem{get(tableName, badNumber), get(tableName, wrong)}, invalid: "A value provided cannot be converted into a number | path: id; number: abc"},
		{name: "AfterAMissingTable", items: []dynamodbtypes.TransactGetItem{get("nope", good), get(tableName, wrong)}},
		{name: "AfterADuplicate", items: []dynamodbtypes.TransactGetItem{get(tableName, good), get(tableName, good), get(tableName, wrong)}, invalid: "Transaction request cannot include multiple operations on one item | table: pokemons; key: id=001"},
		{name: "ASetIsNotAMismatch", items: []dynamodbtypes.TransactGetItem{get(tableName, set)}, invalid: "Invalid attribute value type | field: id; expected: S; actual: SS"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := client.TransactGetItems(context.Background(), &dynamodb.TransactGetItemsInput{
				TransactItems: tt.items, ReturnConsumedCapacity: tt.capacity,
			})

			switch {
			case tt.want != "":
				requireGetKeyCancellation(t, err, tt.want)
			case tt.invalid != "":
				requireValidationError(t, err, tt.invalid)
			default:
				require.ErrorContains(t, err, "ResourceNotFoundException")
			}
		})
	}
}
