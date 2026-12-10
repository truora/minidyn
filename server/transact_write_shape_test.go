package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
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

func deleteTransactItem(table, id string) *Delete {
	return &Delete{TableName: aws.String(table), Key: idKey(id)}
}

func putManyItems(n int) []TransactWriteItem {
	items := make([]TransactWriteItem, n)
	for i := range items {
		items[i] = putTransactItem("pokemons", strconv.Itoa(i))
	}

	return items
}

// TransactWriteItems checks the shape of the request before any table is read (#291): the item
// count, then, item by item, that each sets exactly one operation. The texts are DynamoDB
// Local's.
func TestServerTransactWriteItemsShape(t *testing.T) {
	both := putTransactItem("pokemons", "001")
	both.Delete = deleteTransactItem("pokemons", "001")

	badNumber := putTransactItem("pokemons", "002")
	badNumber.Put.Item["n"] = &AttributeValue{N: aws.String("abc")}

	tests := []struct {
		name  string
		items []TransactWriteItem
		want  string
	}{
		{"Null", nil, transactNullMessage},
		{"Empty", []TransactWriteItem{}, transactEmptyMessage},
		{"HundredAndOne", putManyItems(101), transactTooManyMessage},
		{"NoOperation", []TransactWriteItem{{}}, transactNoOpMessage},
		{"TwoOperations", []TransactWriteItem{both}, transactTwoOpsMessage},
		{"PutAndConditionCheck", []TransactWriteItem{{
			Put:            putTransactItem("pokemons", "001").Put,
			ConditionCheck: &ConditionCheck{TableName: aws.String("pokemons"), Key: idKey("001"), ConditionExpression: aws.String("attribute_exists(id)")},
		}}, transactTwoOpsMessage},
		{"ValidThenNoOperation", []TransactWriteItem{putTransactItem("pokemons", "001"), {}}, transactNoOpMessage},
		{"NoOperationBeatsMissingTable", []TransactWriteItem{putTransactItem("missing", "001"), {}}, transactNoOpMessage},
		{"TwoOperationsBeatsMissingTable", []TransactWriteItem{{
			Put:    putTransactItem("missing", "001").Put,
			Delete: deleteTransactItem("pokemons", "001"),
		}}, transactTwoOpsMessage},
		{"NoOperationBeatsDuplicate", []TransactWriteItem{
			putTransactItem("pokemons", "001"), putTransactItem("pokemons", "001"), {},
		}, transactNoOpMessage},
		{"NoOperationBeatsInvalidKey", []TransactWriteItem{
			{Put: &Put{TableName: aws.String("pokemons"), Item: map[string]*AttributeValue{}}}, {},
		}, transactNoOpMessage},
		// Items are checked in order: an invalid number in an item comes before the shape of a
		// later one, and the shape of an item before the numbers of a later one.
		{"NumberBeforeNoOperation", []TransactWriteItem{badNumber, {}}, transactInvalidNumberVE},
		{"NoOperationBeforeNumber", []TransactWriteItem{{}, badNumber}, transactNoOpMessage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newServerWithPokemonTable(t)

			_, err := client.TransactWriteItems(context.Background(), &TransactWriteItemsInput{TransactItems: tt.items})

			requireValidation(t, err, tt.want)

			// A rejected request applies nothing.
			out, getErr := client.GetItem(context.Background(), &GetItemInput{TableName: aws.String("pokemons"), Key: idKey("001")})
			require.NoError(t, getErr)
			require.Empty(t, out.Item)
		})
	}

	t.Run("HundredItemsAreAccepted", func(t *testing.T) {
		client := newServerWithPokemonTable(t)

		_, err := client.TransactWriteItems(context.Background(), &TransactWriteItemsInput{TransactItems: putManyItems(100)})
		require.NoError(t, err)
	})
}

// The item count is part of the input shape: it comes before the ClientRequestToken, the
// emulated failure and ReturnConsumedCapacity. An item that sets no operation or two is an
// item-level check, after the count and the failure and before ReturnConsumedCapacity (#448),
// like the numbers (D13), because DynamoDB Local checks the numbers and the shape of the items
// in one pass, in request order.
func TestServerTransactWriteItemsShapeOrder(t *testing.T) {
	for _, scope := range transactFailureScopes {
		t.Run(scope.name, func(t *testing.T) {
			run := func(input *TransactWriteItemsInput) error {
				client := newServerWithPokemonTable(t)
				scope.arm(client)

				_, err := client.TransactWriteItems(context.Background(), input)

				return err
			}

			t.Run("EmptyBeatsFailure", func(t *testing.T) {
				requireValidation(t, run(&TransactWriteItemsInput{TransactItems: []TransactWriteItem{}}), transactEmptyMessage)
			})

			t.Run("TooManyBeatsFailure", func(t *testing.T) {
				requireValidation(t, run(&TransactWriteItemsInput{TransactItems: putManyItems(101)}), transactTooManyMessage)
			})

			t.Run("TooManyBeatsInvalidMode", func(t *testing.T) {
				requireValidation(t, run(&TransactWriteItemsInput{ReturnConsumedCapacity: "FOO", TransactItems: putManyItems(101)}),
					transactTooManyMessage)
			})

			t.Run("FailureBeatsNoOperationAndInvalidMode", func(t *testing.T) {
				err := run(&TransactWriteItemsInput{
					ReturnConsumedCapacity: "FOO", TransactItems: []TransactWriteItem{putTransactItem("pokemons", "001"), {}},
				})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})

			t.Run("FailureBeatsNoOperation", func(t *testing.T) {
				err := run(&TransactWriteItemsInput{TransactItems: []TransactWriteItem{putTransactItem("pokemons", "001"), {}}})

				require.ErrorIs(t, err, emulatedInternalServerError)
			})
		})
	}
}

// The SDK cannot leave out TransactItems or an item's operation, so the raw JSON of the
// shapes is sent here (#291).
func TestServerTransactWriteItemsShapeRawJSON(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	t.Cleanup(ts.Close)

	status, body := postRawJSON(t, ts.URL, "CreateTable", `{"TableName":"pokemons","BillingMode":"PAY_PER_REQUEST",
		"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}]}`)
	require.Equal(t, http.StatusOK, status, body)

	put := `"Put":{"TableName":"pokemons","Item":{"id":{"S":"001"}}}`
	del := `"Delete":{"TableName":"pokemons","Key":{"id":{"S":"001"}}}`

	tests := []struct {
		name string
		body string
		want string
	}{
		{"NoTransactItems", `{}`, transactNullMessage},
		{"NullTransactItems", `{"TransactItems":null}`, transactNullMessage},
		{"EmptyTransactItems", `{"TransactItems":[]}`, transactEmptyMessage},
		{"EmptyItem", `{"TransactItems":[{}]}`, transactNoOpMessage},
		{"NullOperation", `{"TransactItems":[{"Put":null}]}`, transactNoOpMessage},
		{"TwoOperations", `{"TransactItems":[{` + put + `,` + del + `}]}`, transactTwoOpsMessage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, body := postRawJSON(t, ts.URL, "TransactWriteItems", tt.body)

			require.Equal(t, http.StatusBadRequest, status, body)
			require.Contains(t, body, "ValidationException")
			require.Contains(t, body, tt.want)
		})
	}
}
