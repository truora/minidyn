package client

import (
	"context"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const (
	transactNullMessage     = "Value null at 'transactItems' failed to satisfy constraint: Member must not be null"
	transactEmptyMessage    = "Value [] at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
	transactTooManyMessage  = "Member must have length less than or equal to 100"
	transactNoOpMessage     = "Invalid Request: TransactWriteRequest should contain Delete or Put or Update request"
	transactTwoOpsMessage   = "TransactItems can only contain one of Check, Put, Update or Delete"
	transactInvalidNumberVE = "A value provided cannot be converted into a number"
)

func putManyItems(n int) []dynamodbtypes.TransactWriteItem {
	items := make([]dynamodbtypes.TransactWriteItem, n)
	for i := range items {
		items[i] = putTransactItem(tableName, strconv.Itoa(i))
	}

	return items
}

func deleteTransactItem(table, id string) *dynamodbtypes.Delete {
	return &dynamodbtypes.Delete{TableName: aws.String(table), Key: keyID(id)}
}

// TransactWriteItems checks the shape of the request before any table is read (#291): the item
// count, then, item by item, that each sets exactly one operation. The texts are DynamoDB
// Local's.
func TestTransactWriteItemsShape(t *testing.T) {
	both := putTransactItem(tableName, "001")
	both.Delete = deleteTransactItem(tableName, "001")

	badNumber := putTransactItem(tableName, "002")
	badNumber.Put.Item["n"] = &dynamodbtypes.AttributeValueMemberN{Value: "abc"}

	tests := []struct {
		name  string
		items []dynamodbtypes.TransactWriteItem
		want  string
	}{
		{"Null", nil, transactNullMessage},
		{"Empty", []dynamodbtypes.TransactWriteItem{}, transactEmptyMessage},
		{"HundredAndOne", putManyItems(101), transactTooManyMessage},
		{"NoOperation", []dynamodbtypes.TransactWriteItem{{}}, transactNoOpMessage},
		{"TwoOperations", []dynamodbtypes.TransactWriteItem{both}, transactTwoOpsMessage},
		{"PutAndConditionCheck", []dynamodbtypes.TransactWriteItem{{
			Put: putTransactItem(tableName, "001").Put,
			ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName: aws.String(tableName), Key: keyID("001"), ConditionExpression: aws.String("attribute_exists(id)"),
			},
		}}, transactTwoOpsMessage},
		{"ValidThenNoOperation", []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "001"), {}}, transactNoOpMessage},
		{"NoOperationBeatsMissingTable", []dynamodbtypes.TransactWriteItem{putTransactItem("missing", "001"), {}}, transactNoOpMessage},
		{"TwoOperationsBeatsMissingTable", []dynamodbtypes.TransactWriteItem{{
			Put:    putTransactItem("missing", "001").Put,
			Delete: deleteTransactItem(tableName, "001"),
		}}, transactTwoOpsMessage},
		{"NoOperationBeatsDuplicate", []dynamodbtypes.TransactWriteItem{
			putTransactItem(tableName, "001"), putTransactItem(tableName, "001"), {},
		}, transactNoOpMessage},
		{"NoOperationBeatsInvalidKey", []dynamodbtypes.TransactWriteItem{
			{Put: &dynamodbtypes.Put{TableName: aws.String(tableName), Item: map[string]dynamodbtypes.AttributeValue{}}}, {},
		}, transactNoOpMessage},
		// Items are checked in order: an invalid number in an item comes before the shape of a
		// later one, and the shape of an item before the numbers of a later one.
		{"NumberBeforeNoOperation", []dynamodbtypes.TransactWriteItem{badNumber, {}}, transactInvalidNumberVE},
		{"NoOperationBeforeNumber", []dynamodbtypes.TransactWriteItem{{}, badNumber}, transactNoOpMessage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := NewClient()
			require.NoError(t, ensurePokemonTable(client))

			_, err := client.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{TransactItems: tt.items})

			requireTransactValidation(t, err, tt.want)

			// A rejected request applies nothing.
			out, getErr := client.GetItem(context.Background(), &dynamodb.GetItemInput{TableName: aws.String(tableName), Key: keyID("001")})
			require.NoError(t, getErr)
			require.Empty(t, out.Item)
		})
	}

	t.Run("HundredItemsAreAccepted", func(t *testing.T) {
		client := NewClient()
		require.NoError(t, ensurePokemonTable(client))

		_, err := client.TransactWriteItems(context.Background(), &dynamodb.TransactWriteItemsInput{TransactItems: putManyItems(100)})
		require.NoError(t, err)
	})
}

// The item count is part of the input shape: it comes before the ClientRequestToken, the
// emulated failure and ReturnConsumedCapacity. An item that sets no operation or two is an
// item-level check, after the count and the failure and before ReturnConsumedCapacity (#448),
// like the numbers (D13), because DynamoDB Local checks the numbers and the shape of the items
// in one pass, in request order.
func TestTransactWriteItemsShapeOrder(t *testing.T) {
	for _, scope := range transactFailureScopes {
		t.Run(scope.name, func(t *testing.T) {
			run := func(input *dynamodb.TransactWriteItemsInput) error {
				client := NewClient()
				require.NoError(t, ensurePokemonTable(client))
				scope.arm(client)

				_, err := client.TransactWriteItems(context.Background(), input)

				return err
			}

			t.Run("EmptyBeatsFailure", func(t *testing.T) {
				requireTransactValidation(t, run(&dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{}}),
					transactEmptyMessage)
			})

			t.Run("TooManyBeatsFailure", func(t *testing.T) {
				requireTransactValidation(t, run(&dynamodb.TransactWriteItemsInput{TransactItems: putManyItems(101)}), transactTooManyMessage)
			})

			t.Run("TooManyBeatsInvalidMode", func(t *testing.T) {
				requireTransactValidation(t, run(&dynamodb.TransactWriteItemsInput{ReturnConsumedCapacity: "FOO", TransactItems: putManyItems(101)}),
					transactTooManyMessage)
			})

			malformed := []dynamodbtypes.TransactWriteItem{putTransactItem(tableName, "001"), {}}

			t.Run("FailureBeatsNoOperationAndInvalidMode", func(t *testing.T) {
				err := run(&dynamodb.TransactWriteItemsInput{ReturnConsumedCapacity: "FOO", TransactItems: malformed})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})

			t.Run("FailureBeatsNoOperation", func(t *testing.T) {
				err := run(&dynamodb.TransactWriteItemsInput{TransactItems: malformed})

				require.ErrorIs(t, err, &emulatedInternalServeError)
			})
		})
	}
}
