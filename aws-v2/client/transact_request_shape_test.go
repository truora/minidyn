package client

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const (
	// DynamoDB Local words an empty TransactGetItems list as a null one (#319).
	transactGetNullMessage = "Value null at 'transactItems' failed to satisfy constraint: Member must not be null"
	tokenEmptyMessage      = "Value '' at 'clientRequestToken' failed to satisfy constraint: Member must have length greater than or equal to 1" //nolint:gosec // an error text, not a credential
	tokenSuffix            = " at 'clientRequestToken' failed to satisfy constraint: Member must have length less than or equal to 36"           //nolint:gosec // an error text, not a credential
)

func getManyItems(n int) []dynamodbtypes.TransactGetItem {
	items := make([]dynamodbtypes.TransactGetItem, n)
	for i := range items {
		items[i] = getTransactItem(tableName, strconv.Itoa(i))
	}

	return items
}

// TransactGetItems rejects an empty list, as a null one, and one over 100 items, in Local's
// words, before any item (#319). An entry without a Get (what a null entry decodes to) is
// rejected with the text of a null list, in request order with the table checks.
func TestTransactGetItemsCount(t *testing.T) {
	tests := []struct {
		name  string
		items []dynamodbtypes.TransactGetItem
		want  string
	}{
		{"Null", nil, transactGetNullMessage},
		{"Empty", []dynamodbtypes.TransactGetItem{}, transactGetNullMessage},
		{"HundredAndOne", getManyItems(101), transactTooManyMessage},
		{"HundredAndOneBeatsMissingTable", append(getManyItems(100), getTransactItem("missing", "x")), transactTooManyMessage},
		{"HundredAndOneBeatsNoGet", append(getManyItems(100), dynamodbtypes.TransactGetItem{}), transactTooManyMessage},
		{"NoGet", []dynamodbtypes.TransactGetItem{{}}, transactGetNullMessage + " | index: 0; field: Get"},
		{"NoGetAfterValid", []dynamodbtypes.TransactGetItem{getTransactItem(tableName, "1"), {}}, transactGetNullMessage + " | index: 1; field: Get"},
		{"NoGetBeforeValid", []dynamodbtypes.TransactGetItem{{}, getTransactItem(tableName, "1")}, transactGetNullMessage + " | index: 0; field: Get"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := NewClient()
			require.NoError(t, ensurePokemonTable(client))

			_, err := client.TransactGetItems(context.Background(), &dynamodb.TransactGetItemsInput{TransactItems: tt.items})

			requireTransactValidation(t, err, tt.want)
		})
	}

	t.Run("HundredItemsAreAccepted", func(t *testing.T) {
		client := NewClient()
		require.NoError(t, ensurePokemonTable(client))

		_, err := client.TransactGetItems(context.Background(), &dynamodb.TransactGetItemsInput{TransactItems: getManyItems(100)})
		require.NoError(t, err)
	})
}

// TransactWriteItems rejects a ClientRequestToken that is set and empty (the API reference gives
// a minimum length of 1; DynamoDB Local accepts it) or over 36 characters (UTF-16 code units, as
// DynamoDB counts them) after the item count and before every other check, the mode and the
// items included (#319).
func TestTransactWriteItemsClientRequestToken(t *testing.T) {
	long := strings.Repeat("x", 37)
	emoji := strings.Repeat("\U0001F600", 19)
	badNumber := putTransactItem(tableName, "n")
	badNumber.Put.Item["n"] = &dynamodbtypes.AttributeValueMemberN{Value: "abc"}

	tests := []struct {
		name  string
		input *dynamodb.TransactWriteItemsInput
		want  string
	}{
		{"OverLimit", &dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(long), TransactItems: putManyItems(1)}, "Value " + long + tokenSuffix},
		{"Emoji", &dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(emoji), TransactItems: putManyItems(1)}, "Value " + emoji + tokenSuffix},
		{"EmptyToken", &dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(""), TransactItems: putManyItems(1)}, tokenEmptyMessage},
		{"EmptyTokenBeforeMode", &dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(""), ReturnConsumedCapacity: "FOO", TransactItems: putManyItems(1)}, tokenEmptyMessage},
		{"EmptyTokenAfterEmptyList", &dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(""), TransactItems: []dynamodbtypes.TransactWriteItem{}}, transactEmptyMessage},
		{"EmptyListFirst", &dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(long), TransactItems: []dynamodbtypes.TransactWriteItem{}}, transactEmptyMessage},
		{"TooManyFirst", &dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(long), TransactItems: putManyItems(101)}, transactTooManyMessage},
		{
			"BeforeMode", &dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(long), ReturnConsumedCapacity: "FOO", TransactItems: putManyItems(1)},
			"Value " + long + tokenSuffix,
		},
		{
			"BeforeNoOperation", &dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(long), TransactItems: []dynamodbtypes.TransactWriteItem{{}}},
			"Value " + long + tokenSuffix,
		},
		{
			"BeforeNumber", &dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(long), TransactItems: []dynamodbtypes.TransactWriteItem{badNumber}},
			"Value " + long + tokenSuffix,
		},
		{
			"BeforeMissingTable", &dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(long), TransactItems: []dynamodbtypes.TransactWriteItem{putTransactItem("missing", "1")}},
			"Value " + long + tokenSuffix,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := NewClient()
			require.NoError(t, ensurePokemonTable(client))

			_, err := client.TransactWriteItems(context.Background(), tt.input)

			requireTransactValidation(t, err, tt.want)

			// A rejected request applies nothing.
			out, getErr := client.GetItem(context.Background(), &dynamodb.GetItemInput{TableName: aws.String(tableName), Key: keyID("0")})
			require.NoError(t, getErr)
			require.Empty(t, out.Item)
		})
	}

	for name, token := range map[string]string{
		"AtLimit": strings.Repeat("x", 36), "AccentsAtLimit": strings.Repeat("é", 36), "OneCharacter": "x",
	} {
		t.Run(name+"IsAccepted", func(t *testing.T) {
			client := NewClient()
			require.NoError(t, ensurePokemonTable(client))

			_, err := client.TransactWriteItems(context.Background(),
				&dynamodb.TransactWriteItemsInput{ClientRequestToken: aws.String(token), TransactItems: putManyItems(1)})
			require.NoError(t, err)
		})
	}
}
