package server

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// A transactional ConditionCheck or Get with an invalid key fails as a ValidationException, with
// the message of the same key in a GetItem. Two kinds of problem are a cancelled transaction, as on
// DynamoDB Local: a key type mismatch (a ConditionCheck item is cancelled with ValidationError, #274)
// and, for a Get only, a key of the wrong shape (the transaction is cancelled with no reasons, #367,
// #181).
func TestServerTransactInvalidKeys(t *testing.T) {
	cli := newPokemonsClient(t)
	putNamedItem(t, cli, "001", "Bulbasaur")

	s := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }
	n := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberN{Value: v} }

	tests := []struct {
		name string
		key  map[string]ddbtypes.AttributeValue
		want string
	}{
		{"NoAttributes", map[string]ddbtypes.AttributeValue{}, "The number of conditions on the keys is invalid | expected keys: 1; got keys: 0"},
		{"ExtraAttribute", map[string]ddbtypes.AttributeValue{"id": s("1"), "x": s("2")}, "The number of conditions on the keys is invalid | expected keys: 1; got keys: 2"},
		{"NotTheKeyAttribute", map[string]ddbtypes.AttributeValue{"zzz": s("1")}, "One of the required keys was not given a value | missing: hash key"},
		{"WrongType", map[string]ddbtypes.AttributeValue{"id": n("1")}, "One or more parameter values were invalid: Type mismatch for key | field: id; expected: S; actual: N"},
		{"InvalidNumber", map[string]ddbtypes.AttributeValue{"id": n("abc")}, "A value provided cannot be converted into a number | path: id; number: abc"},
		{"EmptyString", map[string]ddbtypes.AttributeValue{"id": s("")}, "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: id"},
	}

	requireTransactKeyErrors(t, cli, "pokemons", tests)
}

// A ConditionCheck on a missing item evaluates its condition against an empty item: it passes
// attribute_not_exists, and reports no item with ReturnValuesOnConditionCheckFailure ALL_OLD.
func TestServerTransactConditionCheckMissingItem(t *testing.T) {
	cli := newPokemonsClient(t)
	key := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: "404"}}

	_, err := cli.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{
		TransactItems: []ddbtypes.TransactWriteItem{{ConditionCheck: &ddbtypes.ConditionCheck{
			TableName: aws.String("pokemons"), Key: key, ConditionExpression: aws.String("attribute_not_exists(id)"),
		}}},
	})
	require.NoError(t, err)

	_, err = cli.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{
		TransactItems: []ddbtypes.TransactWriteItem{{ConditionCheck: &ddbtypes.ConditionCheck{
			TableName: aws.String("pokemons"), Key: key, ConditionExpression: aws.String("attribute_exists(id)"),
			ReturnValuesOnConditionCheckFailure: ddbtypes.ReturnValuesOnConditionCheckFailureAllOld,
		}}},
	})

	var canceled *ddbtypes.TransactionCanceledException

	require.ErrorAs(t, err, &canceled)
	require.Len(t, canceled.CancellationReasons, 1)
	require.Equal(t, "ConditionalCheckFailed", aws.ToString(canceled.CancellationReasons[0].Code))
	require.Empty(t, canceled.CancellationReasons[0].Item)
}

func requireTransactKeyErrors(t *testing.T, cli *dynamodb.Client, table string, tests []struct {
	name string
	key  map[string]ddbtypes.AttributeValue
	want string
},
) {
	t.Helper()

	for _, tt := range tests {
		t.Run("ConditionCheck"+tt.name, func(t *testing.T) {
			_, err := cli.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{
				TransactItems: []ddbtypes.TransactWriteItem{{ConditionCheck: &ddbtypes.ConditionCheck{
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
			_, err := cli.TransactGetItems(context.Background(), &dynamodb.TransactGetItemsInput{
				TransactItems: []ddbtypes.TransactGetItem{{Get: &ddbtypes.Get{TableName: aws.String(table), Key: tt.key}}},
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

	var canceled *ddbtypes.TransactionCanceledException

	require.ErrorAs(t, err, &canceled)
	require.Equal(t, want, aws.ToString(canceled.Message))
	require.Nil(t, canceled.CancellationReasons)
}

// The same guard on a table with a hash and a range key.
func TestServerTransactInvalidKeysHashAndRange(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	t.Cleanup(ts.Close)

	cli := newTestDynamoClient(t, ts.URL)

	_, err := cli.CreateTable(context.Background(), &dynamodb.CreateTableInput{
		TableName: aws.String("ranged"),
		KeySchema: []ddbtypes.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash},
			{AttributeName: aws.String("name"), KeyType: ddbtypes.KeyTypeRange},
		},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("name"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
		BillingMode: ddbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)

	s := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }
	n := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberN{Value: v} }

	tests := []struct {
		name string
		key  map[string]ddbtypes.AttributeValue
		want string
	}{
		{"MissingRangeKey", map[string]ddbtypes.AttributeValue{"id": s("1")}, "The number of conditions on the keys is invalid | expected keys: 2; got keys: 1"},
		{"WrongRangeType", map[string]ddbtypes.AttributeValue{"id": s("1"), "name": n("1")}, "One or more parameter values were invalid: Type mismatch for key | field: name; expected: S; actual: N"},
		{"EmptyHash", map[string]ddbtypes.AttributeValue{"id": s(""), "name": s("x")}, "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: id"},
	}

	requireTransactKeyErrors(t, cli, "ranged", tests)
}

func requireCancellationReason(t *testing.T, err error, code, message string) {
	t.Helper()

	var canceled *ddbtypes.TransactionCanceledException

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
func TestServerTransactGetItemsKeyTypeMismatchOrder(t *testing.T) {
	cli := newPokemonsClient(t)
	putNamedItem(t, cli, "001", "Bulbasaur")

	good := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: "001"}}
	wrong := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberN{Value: "1"}}
	binary := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberB{Value: []byte("a")}}
	set := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberSS{Value: []string{"a"}}}
	badNumber := map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberN{Value: "abc"}}
	get := func(table string, key map[string]ddbtypes.AttributeValue) ddbtypes.TransactGetItem {
		return ddbtypes.TransactGetItem{Get: &ddbtypes.Get{TableName: aws.String(table), Key: key}}
	}
	const mismatch = "One or more parameter values were invalid: Type mismatch for key | field: id; expected: S; actual: "

	tests := []struct {
		name     string
		items    []ddbtypes.TransactGetItem
		capacity ddbtypes.ReturnConsumedCapacity
		want     string // the message of a cancelled transaction
		invalid  string // the message of a ValidationException
	}{
		{name: "Wrong", items: []ddbtypes.TransactGetItem{get("pokemons", wrong)}, want: mismatch + "N"},
		{name: "Binary", items: []ddbtypes.TransactGetItem{get("pokemons", binary)}, want: mismatch + "B"},
		{name: "AfterAValidOne", items: []ddbtypes.TransactGetItem{get("pokemons", good), get("pokemons", wrong)}, want: mismatch + "N"},
		{name: "BeforeABadNumber", items: []ddbtypes.TransactGetItem{get("pokemons", wrong), get("pokemons", badNumber)}, want: mismatch + "N"},
		{name: "BeforeASet", items: []ddbtypes.TransactGetItem{get("pokemons", wrong), get("pokemons", set)}, want: mismatch + "N"},
		{name: "BeforeAMissingTable", items: []ddbtypes.TransactGetItem{get("pokemons", wrong), get("nope", good)}, want: mismatch + "N"},
		{name: "AfterABadNumber", items: []ddbtypes.TransactGetItem{get("pokemons", badNumber), get("pokemons", wrong)}, invalid: "A value provided cannot be converted into a number | path: id; number: abc"},
		{name: "AfterAMissingTable", items: []ddbtypes.TransactGetItem{get("nope", good), get("pokemons", wrong)}},
		{name: "AfterADuplicate", items: []ddbtypes.TransactGetItem{get("pokemons", good), get("pokemons", good), get("pokemons", wrong)}, invalid: "Transaction request cannot include multiple operations on one item | table: pokemons; key: id=001"},
		{name: "ASetIsNotAMismatch", items: []ddbtypes.TransactGetItem{get("pokemons", set)}, invalid: "Invalid attribute value type | field: id; expected: S; actual: SS"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := cli.TransactGetItems(context.Background(), &dynamodb.TransactGetItemsInput{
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
