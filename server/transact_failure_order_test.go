package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// failureScope arms an emulated failure on a client, either for every call or for the
// "pokemons" table only.
type failureScope struct {
	name string
	arm  func(c *Client)
}

var transactFailureScopes = []failureScope{
	{"Global", func(c *Client) { c.setFailureCondition(emulatedInternalServerError) }},
	{"Table", func(c *Client) { c.setTableFailureCondition("pokemons", "", emulatedInternalServerError) }},
}

const bogusShapeMessage = "returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]"

const invalidModeMessage = "1 validation error detected: Value 'FOO' at 'returnConsumedCapacity' failed to " +
	"satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"

func requireValidation(t *testing.T, err error, message string) {
	t.Helper()

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, "ValidationException", apiErr.ErrorCode())
	require.Contains(t, apiErr.ErrorMessage(), message)
}

func putTransactItem(table, id string) TransactWriteItem {
	return TransactWriteItem{Put: &Put{TableName: aws.String(table), Item: idKey(id)}}
}

func getTransactItem(table, id string) TransactGetItem {
	return TransactGetItem{Get: &Get{TableName: aws.String(table), Key: idKey(id)}}
}

// The transaction operations check, in order: the input shape, ReturnConsumedCapacity, the
// emulated failure, then each item (#275). That is the order of the batches (D13).
func TestServerTransactWriteItemsCheckOrder(t *testing.T) {
	bogus := ddbtypes.ReturnValuesOnConditionCheckFailure("BOGUS")

	for _, scope := range transactFailureScopes {
		t.Run(scope.name, func(t *testing.T) {
			run := func(input *TransactWriteItemsInput) error {
				client := newServerWithPokemonTable(t)
				scope.arm(client)

				_, err := client.TransactWriteItems(context.Background(), input)

				return err
			}

			// ReturnValuesOnConditionCheckFailure is an item-level check, after the failure, as in
			// the single-item operations.
			t.Run("FailureBeatsInvalidRVOCCF", func(t *testing.T) {
				item := putTransactItem("pokemons", "001")
				item.Put.ReturnValuesOnConditionCheckFailure = bogus

				err := run(&TransactWriteItemsInput{TransactItems: []TransactWriteItem{item}})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})

			t.Run("InvalidModeBeatsInvalidRVOCCF", func(t *testing.T) {
				item := putTransactItem("pokemons", "001")
				item.Put.ReturnValuesOnConditionCheckFailure = bogus

				requireValidation(t, run(&TransactWriteItemsInput{
					ReturnConsumedCapacity: "FOO", TransactItems: []TransactWriteItem{item},
				}), invalidModeMessage)
			})

			t.Run("FailureBeatsInvalidKey", func(t *testing.T) {
				err := run(&TransactWriteItemsInput{TransactItems: []TransactWriteItem{
					{Put: &Put{TableName: aws.String("pokemons"), Item: map[string]*AttributeValue{}}},
				}})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})

			t.Run("InvalidModeBeatsFailure", func(t *testing.T) {
				requireValidation(t, run(&TransactWriteItemsInput{
					ReturnConsumedCapacity: "FOO", TransactItems: []TransactWriteItem{putTransactItem("pokemons", "001")},
				}), invalidModeMessage)
			})

			t.Run("FailureBeatsMissingTable", func(t *testing.T) {
				err := run(&TransactWriteItemsInput{TransactItems: []TransactWriteItem{
					putTransactItem("missing", "001"), putTransactItem("pokemons", "002"),
				}})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})

			t.Run("FailureBeatsDuplicateItems", func(t *testing.T) {
				err := run(&TransactWriteItemsInput{TransactItems: []TransactWriteItem{
					putTransactItem("pokemons", "001"), putTransactItem("pokemons", "001"),
				}})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})
		})
	}
}

func TestServerTransactGetItemsCheckOrder(t *testing.T) {
	for _, scope := range transactFailureScopes {
		t.Run(scope.name, func(t *testing.T) {
			run := func(input *TransactGetItemsInput) error {
				client := newServerWithPokemonTable(t)
				scope.arm(client)

				_, err := client.TransactGetItems(context.Background(), input)

				return err
			}

			// An entry without a Get is an item-level check, in request order (#319): the emulated
			// failure and the mode come before it.
			malformed := []TransactGetItem{getTransactItem("pokemons", "001"), {Get: nil}}

			t.Run("FailureBeatsNoGet", func(t *testing.T) {
				require.ErrorIs(t, run(&TransactGetItemsInput{TransactItems: malformed}), emulatedInternalServerError)
			})

			t.Run("InvalidModeBeatsNoGet", func(t *testing.T) {
				requireValidation(t, run(&TransactGetItemsInput{ReturnConsumedCapacity: "FOO", TransactItems: malformed}),
					invalidModeMessage)
			})

			t.Run("InvalidModeBeatsFailure", func(t *testing.T) {
				requireValidation(t, run(&TransactGetItemsInput{
					ReturnConsumedCapacity: "FOO", TransactItems: []TransactGetItem{getTransactItem("pokemons", "001")},
				}), invalidModeMessage)
			})

			t.Run("FailureBeatsMissingTable", func(t *testing.T) {
				err := run(&TransactGetItemsInput{TransactItems: []TransactGetItem{
					getTransactItem("missing", "001"), getTransactItem("pokemons", "002"),
				}})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})

			t.Run("FailureBeatsDuplicateItems", func(t *testing.T) {
				err := run(&TransactGetItemsInput{TransactItems: []TransactGetItem{
					getTransactItem("pokemons", "001"), getTransactItem("pokemons", "001"),
				}})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})

			t.Run("FailureBeatsInvalidKey", func(t *testing.T) {
				err := run(&TransactGetItemsInput{TransactItems: []TransactGetItem{
					{Get: &Get{TableName: aws.String("pokemons"), Key: map[string]*AttributeValue{}}},
				}})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})
		})
	}
}

// An entry without a Get is checked with the tables and keys, in request order, as DynamoDB
// Local does (#319): an earlier item's missing table answers first, a later one's does not.
func TestServerTransactGetItemsNoGetIsCheckedInOrder(t *testing.T) {
	run := func(items ...TransactGetItem) error {
		_, err := newServerWithPokemonTable(t).TransactGetItems(context.Background(), &TransactGetItemsInput{TransactItems: items})

		return err
	}

	require.ErrorContains(t, run(getTransactItem("missing", "001"), TransactGetItem{}), "non-existent table")
	requireValidation(t, run(TransactGetItem{}, getTransactItem("missing", "001")), transactGetNullMessage)
}
