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

// transactFailureScope arms an emulated failure, either for every call or for the pokemons
// table only.
type transactFailureScope struct {
	name string
	arm  func(c FakeClient)
}

var transactFailureScopes = []transactFailureScope{
	{"Global", func(c FakeClient) { EmulateFailure(c, FailureConditionInternalServerError) }},
	{"Table", func(c FakeClient) { EmulateFailureForTable(c, tableName, FailureConditionInternalServerError) }},
}

const (
	transactBogusShapeMessage  = "returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]"
	transactInvalidModeMessage = "1 validation error detected: Value 'FOO' at 'returnConsumedCapacity' failed to " +
		"satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"
)

func requireTransactValidation(t *testing.T, err error, message string) {
	t.Helper()

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, "ValidationException", apiErr.ErrorCode())
	require.Contains(t, apiErr.ErrorMessage(), message)
}

func putTransactItem(table, id string) dynamodbtypes.TransactWriteItem {
	return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: aws.String(table), Item: keyID(id)}}
}

func getTransactItem(table, id string) dynamodbtypes.TransactGetItem {
	return dynamodbtypes.TransactGetItem{Get: &dynamodbtypes.Get{TableName: aws.String(table), Key: keyID(id)}}
}

// The transaction operations check, in order: the input shape (the item count), the
// ClientRequestToken, the emulated failure, then each item, and ReturnConsumedCapacity last
// (#275, #448). That is the order of the batches (D13).
func TestTransactWriteItemsCheckOrder(t *testing.T) {
	bogus := dynamodbtypes.ReturnValuesOnConditionCheckFailure("BOGUS")

	for _, scope := range transactFailureScopes {
		t.Run(scope.name, func(t *testing.T) {
			run := func(input *dynamodb.TransactWriteItemsInput) error {
				client := NewClient()
				require.NoError(t, ensurePokemonTable(client))
				scope.arm(client)

				_, err := client.TransactWriteItems(context.Background(), input)

				return err
			}

			// ReturnValuesOnConditionCheckFailure is an item-level check, after the failure, as in
			// the single-item operations.
			t.Run("FailureBeatsInvalidRVOCCF", func(t *testing.T) {
				item := putTransactItem(tableName, "001")
				item.Put.ReturnValuesOnConditionCheckFailure = bogus

				err := run(&dynamodb.TransactWriteItemsInput{
					TransactItems: []dynamodbtypes.TransactWriteItem{item},
				})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})

			t.Run("FailureBeatsInvalidRVOCCFAndInvalidMode", func(t *testing.T) {
				item := putTransactItem(tableName, "001")
				item.Put.ReturnValuesOnConditionCheckFailure = bogus

				err := run(&dynamodb.TransactWriteItemsInput{
					ReturnConsumedCapacity: "FOO", TransactItems: []dynamodbtypes.TransactWriteItem{item},
				})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})

			t.Run("FailureBeatsInvalidKey", func(t *testing.T) {
				err := run(&dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
					{Put: &dynamodbtypes.Put{TableName: aws.String(tableName), Item: map[string]dynamodbtypes.AttributeValue{}}},
				}})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})

			// ReturnConsumedCapacity is checked after everything else, the emulated failure included (#448).
			t.Run("FailureBeatsInvalidMode", func(t *testing.T) {
				err := run(&dynamodb.TransactWriteItemsInput{
					ReturnConsumedCapacity: "FOO",
					TransactItems:          []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "001")},
				})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})

			// The ClientRequestToken is checked right after the item count, before the emulated
			// failure, the items and the mode.
			t.Run("TokenBeatsFailure", func(t *testing.T) {
				for name, tt := range map[string]struct{ token, want string }{
					"TooLong": {strings.Repeat("x", 37), "Value " + strings.Repeat("x", 37) + tokenSuffix},
					"Empty":   {"", tokenEmptyMessage},
				} {
					t.Run(name, func(t *testing.T) {
						requireTransactValidation(t, run(&dynamodb.TransactWriteItemsInput{
							ClientRequestToken: aws.String(tt.token),
							TransactItems:      []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "001")},
						}), tt.want)
					})
				}
			})

			t.Run("TokenBeatsInvalidMode", func(t *testing.T) {
				long := strings.Repeat("x", 37)

				requireTransactValidation(t, run(&dynamodb.TransactWriteItemsInput{
					ClientRequestToken:     aws.String(long),
					ReturnConsumedCapacity: "FOO",
					TransactItems:          []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "001")},
				}), "Value "+long+tokenSuffix)
			})

			t.Run("FailureBeatsMissingTable", func(t *testing.T) {
				err := run(&dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
					putTransactItem("missing", "001"), putTransactItem(tableName, "002"),
				}})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})

			t.Run("FailureBeatsDuplicateItems", func(t *testing.T) {
				err := run(&dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
					putTransactItem(tableName, "001"), putTransactItem(tableName, "001"),
				}})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})
		})
	}
}

func TestTransactGetItemsCheckOrder(t *testing.T) {
	for _, scope := range transactFailureScopes {
		t.Run(scope.name, func(t *testing.T) {
			run := func(input *dynamodb.TransactGetItemsInput) error {
				client := NewClient()
				require.NoError(t, ensurePokemonTable(client))
				scope.arm(client)

				_, err := client.TransactGetItems(context.Background(), input)

				return err
			}

			// The second item has no Get, so the failure scoped to the table would apply to the
			// first one if the order were wrong. A Get-less entry is checked before the mode and
			// the failure, as DynamoDB Local does (#319).
			malformed := []dynamodbtypes.TransactGetItem{getTransactItem(tableName, "001"), {Get: nil}}

			t.Run("ShapeErrorBeatsFailure", func(t *testing.T) {
				requireTransactValidation(t, run(&dynamodb.TransactGetItemsInput{TransactItems: malformed}), transactGetNullMessage)
			})

			t.Run("ShapeErrorBeatsInvalidMode", func(t *testing.T) {
				requireTransactValidation(t, run(&dynamodb.TransactGetItemsInput{
					ReturnConsumedCapacity: "FOO", TransactItems: malformed,
				}), transactGetNullMessage)
			})

			// An invalid ReturnConsumedCapacity is rejected only when the read has nothing else to
			// report (#243): the failure comes first.
			t.Run("FailureBeatsInvalidMode", func(t *testing.T) {
				err := run(&dynamodb.TransactGetItemsInput{
					ReturnConsumedCapacity: "FOO",
					TransactItems:          []dynamodbtypes.TransactGetItem{getTransactItem(tableName, "001")},
				})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})

			t.Run("FailureBeatsMissingTable", func(t *testing.T) {
				err := run(&dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{
					getTransactItem("missing", "001"), getTransactItem(tableName, "002"),
				}})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})

			// An empty table name is a missing table: it answers after the failure, as a named one
			// does.
			t.Run("FailureBeatsEmptyTableName", func(t *testing.T) {
				err := run(&dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{
					getTransactItem(tableName, "001"), getTransactItem("", "002"),
				}})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})

			t.Run("FailureBeatsDuplicateItems", func(t *testing.T) {
				err := run(&dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{
					getTransactItem(tableName, "001"), getTransactItem(tableName, "001"),
				}})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})

			t.Run("FailureBeatsInvalidKey", func(t *testing.T) {
				err := run(&dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{
					{Get: &dynamodbtypes.Get{TableName: aws.String(tableName), Key: map[string]dynamodbtypes.AttributeValue{}}},
				}})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})

			// A key of the wrong type cancels the transaction, but the table is looked up to know
			// it, so it is an item error: it answers after the failure, and before an invalid mode (#367, #243, D13).
			wrongType := []dynamodbtypes.TransactGetItem{{Get: &dynamodbtypes.Get{
				TableName: aws.String(tableName),
				Key:       map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberN{Value: "1"}},
			}}}

			t.Run("FailureBeatsInvalidModeAndKeyTypeMismatch", func(t *testing.T) {
				err := run(&dynamodb.TransactGetItemsInput{ReturnConsumedCapacity: "FOO", TransactItems: wrongType})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})

			t.Run("FailureBeatsKeyTypeMismatch", func(t *testing.T) {
				err := run(&dynamodb.TransactGetItemsInput{TransactItems: wrongType})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})
		})
	}
}

// The entries are checked in request order (#319): a Get-less entry answers before the mode and
// the emulated failure, and a missing table (an empty table name is one) answers after them. A
// missing table named earlier answers before a later Get-less entry, as DynamoDB Local does.
func TestTransactGetItemsEntriesAreCheckedInOrder(t *testing.T) {
	run := func(mode dynamodbtypes.ReturnConsumedCapacity, items ...dynamodbtypes.TransactGetItem) error {
		client := NewClient()
		require.NoError(t, ensurePokemonTable(client))

		_, err := client.TransactGetItems(context.Background(),
			&dynamodb.TransactGetItemsInput{ReturnConsumedCapacity: mode, TransactItems: items})

		return err
	}
	empty := dynamodbtypes.TransactGetItem{}
	noTable := getTransactItem("", "001")

	require.ErrorContains(t, run("", getTransactItem("missing", "001"), empty), "non-existent table")
	requireTransactValidation(t, run("", empty, getTransactItem("missing", "001")), transactGetNullMessage)
	requireTransactValidation(t, run("FOO", empty), transactGetNullMessage)
	requireTransactValidation(t, run("", empty, noTable), transactGetNullMessage)
	require.ErrorContains(t, run("", noTable, empty), "non-existent table")
	require.ErrorContains(t, run("", noTable), "non-existent table")
	// the invalid mode is rejected only when nothing else fails: a missing table answers first (#243)
	require.ErrorContains(t, run("FOO", noTable), "non-existent table")
	require.ErrorContains(t, run("FOO", getTransactItem("missing", "001")), "non-existent table")
}
