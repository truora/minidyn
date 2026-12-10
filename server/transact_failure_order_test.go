package server

import (
	"context"
	"strings"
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

// The transaction operations check, in order: the input shape (the item count), the
// ClientRequestToken, the emulated failure, then each item, and ReturnConsumedCapacity last
// (#275, #448). That is the order of the batches (D13).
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

			t.Run("FailureBeatsInvalidRVOCCFAndInvalidMode", func(t *testing.T) {
				item := putTransactItem("pokemons", "001")
				item.Put.ReturnValuesOnConditionCheckFailure = bogus

				err := run(&TransactWriteItemsInput{
					ReturnConsumedCapacity: "FOO", TransactItems: []TransactWriteItem{item},
				})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})

			t.Run("FailureBeatsInvalidKey", func(t *testing.T) {
				err := run(&TransactWriteItemsInput{TransactItems: []TransactWriteItem{
					{Put: &Put{TableName: aws.String("pokemons"), Item: map[string]*AttributeValue{}}},
				}})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})

			// ReturnConsumedCapacity is checked after everything else, the emulated failure included (#448).
			t.Run("FailureBeatsInvalidMode", func(t *testing.T) {
				err := run(&TransactWriteItemsInput{
					ReturnConsumedCapacity: "FOO", TransactItems: []TransactWriteItem{putTransactItem("pokemons", "001")},
				})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})

			// The ClientRequestToken is checked right after the item count, before the emulated
			// failure, the items and the mode.
			t.Run("TokenBeatsFailure", func(t *testing.T) {
				for name, tt := range map[string]struct{ token, want string }{
					"TooLong": {strings.Repeat("x", 37), "Value " + strings.Repeat("x", 37) + tokenSuffix},
					"Empty":   {"", tokenEmptyMessage},
				} {
					t.Run(name, func(t *testing.T) {
						requireValidation(t, run(&TransactWriteItemsInput{
							ClientRequestToken: aws.String(tt.token),
							TransactItems:      []TransactWriteItem{putTransactItem("pokemons", "001")},
						}), tt.want)
					})
				}
			})

			t.Run("TokenBeatsInvalidMode", func(t *testing.T) {
				long := strings.Repeat("x", 37)

				requireValidation(t, run(&TransactWriteItemsInput{
					ClientRequestToken:     aws.String(long),
					ReturnConsumedCapacity: "FOO",
					TransactItems:          []TransactWriteItem{putTransactItem("pokemons", "001")},
				}), "Value "+long+tokenSuffix)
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

			// The second item has no Get, so the failure scoped to pokemons would apply to the
			// first one if the order were wrong. A Get-less entry is checked before the mode and
			// the failure, as DynamoDB Local does (#319).
			malformed := []TransactGetItem{getTransactItem("pokemons", "001"), {Get: nil}}

			t.Run("ShapeErrorBeatsFailure", func(t *testing.T) {
				requireValidation(t, run(&TransactGetItemsInput{TransactItems: malformed}), transactGetNullMessage)
			})

			t.Run("ShapeErrorBeatsInvalidMode", func(t *testing.T) {
				requireValidation(t, run(&TransactGetItemsInput{ReturnConsumedCapacity: "FOO", TransactItems: malformed}),
					transactGetNullMessage)
			})

			// An invalid ReturnConsumedCapacity is rejected only when the read has nothing else to
			// report (#243): the failure comes first.
			t.Run("FailureBeatsInvalidMode", func(t *testing.T) {
				err := run(&TransactGetItemsInput{
					ReturnConsumedCapacity: "FOO", TransactItems: []TransactGetItem{getTransactItem("pokemons", "001")},
				})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})

			t.Run("FailureBeatsMissingTable", func(t *testing.T) {
				err := run(&TransactGetItemsInput{TransactItems: []TransactGetItem{
					getTransactItem("missing", "001"), getTransactItem("pokemons", "002"),
				}})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})

			// An empty table name is a missing table: it answers after the failure, as a named one
			// does.
			t.Run("FailureBeatsEmptyTableName", func(t *testing.T) {
				err := run(&TransactGetItemsInput{TransactItems: []TransactGetItem{
					getTransactItem("pokemons", "001"), getTransactItem("", "002"),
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

			// A key of the wrong type cancels the transaction, but the table is looked up to know
			// it, so it is an item error: it answers after the failure, and before an invalid mode (#367, #243, D13).
			wrongType := []TransactGetItem{{Get: &Get{
				TableName: aws.String("pokemons"), Key: map[string]*AttributeValue{"id": {N: aws.String("1")}},
			}}}

			t.Run("FailureBeatsInvalidModeAndKeyTypeMismatch", func(t *testing.T) {
				err := run(&TransactGetItemsInput{ReturnConsumedCapacity: "FOO", TransactItems: wrongType})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})

			t.Run("FailureBeatsKeyTypeMismatch", func(t *testing.T) {
				err := run(&TransactGetItemsInput{TransactItems: wrongType})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})
		})
	}
}

// The entries are checked in request order (#319): a Get-less entry answers before the mode and
// the emulated failure, and a missing table (an empty table name is one) answers after them. A
// missing table named earlier answers before a later Get-less entry, as DynamoDB Local does.
func TestServerTransactGetItemsEntriesAreCheckedInOrder(t *testing.T) {
	run := func(mode string, items ...TransactGetItem) error {
		_, err := newServerWithPokemonTable(t).TransactGetItems(context.Background(),
			&TransactGetItemsInput{ReturnConsumedCapacity: ddbtypes.ReturnConsumedCapacity(mode), TransactItems: items})

		return err
	}
	noTable := getTransactItem("", "001")

	require.ErrorContains(t, run("", getTransactItem("missing", "001"), TransactGetItem{}), "non-existent table")
	requireValidation(t, run("", TransactGetItem{}, getTransactItem("missing", "001")), transactGetNullMessage)
	requireValidation(t, run("FOO", TransactGetItem{}), transactGetNullMessage)
	requireValidation(t, run("", TransactGetItem{}, noTable), transactGetNullMessage)
	require.ErrorContains(t, run("", noTable, TransactGetItem{}), "non-existent table")
	require.ErrorContains(t, run("", noTable), "non-existent table")
	// the invalid mode is rejected only when nothing else fails: a missing table answers first (#243)
	require.ErrorContains(t, run("FOO", noTable), "non-existent table")
	require.ErrorContains(t, run("FOO", getTransactItem("missing", "001")), "non-existent table")
}
