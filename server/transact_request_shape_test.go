package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
)

const (
	// DynamoDB Local words an empty TransactGetItems list as a null one (#319).
	transactGetNullMessage = "Value null at 'transactItems' failed to satisfy constraint: Member must not be null"
	tokenEmptyMessage      = "Value '' at 'clientRequestToken' failed to satisfy constraint: Member must have length greater than or equal to 1" //nolint:gosec // an error text, not a credential
	tokenSuffix            = " at 'clientRequestToken' failed to satisfy constraint: Member must have length less than or equal to 36"           //nolint:gosec // an error text, not a credential
)

func getManyItems(n int) []TransactGetItem {
	items := make([]TransactGetItem, n)
	for i := range items {
		items[i] = getTransactItem("pokemons", strconv.Itoa(i))
	}

	return items
}

// TransactGetItems rejects an empty list, as a null one, and one over 100 items, in Local's
// words, before any item (#319).
func TestServerTransactGetItemsCount(t *testing.T) {
	tests := []struct {
		name  string
		items []TransactGetItem
		want  string
	}{
		{"Null", nil, transactGetNullMessage},
		{"Empty", []TransactGetItem{}, transactGetNullMessage},
		{"HundredAndOne", getManyItems(101), transactTooManyMessage},
		{"HundredAndOneBeatsMissingTable", append(getManyItems(100), getTransactItem("missing", "x")), transactTooManyMessage},
		{"HundredAndOneBeatsNoGet", append(getManyItems(100), TransactGetItem{}), transactTooManyMessage},
		{"NoGet", []TransactGetItem{{}}, transactGetNullMessage + " | index: 0; field: Get"},
		{"NoGetAfterValid", []TransactGetItem{getTransactItem("pokemons", "1"), {}}, transactGetNullMessage + " | index: 1; field: Get"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := newServerWithPokemonTable(t).TransactGetItems(context.Background(), &TransactGetItemsInput{TransactItems: tt.items})

			requireValidation(t, err, tt.want)
		})
	}

	t.Run("HundredItemsAreAccepted", func(t *testing.T) {
		_, err := newServerWithPokemonTable(t).TransactGetItems(context.Background(), &TransactGetItemsInput{TransactItems: getManyItems(100)})
		require.NoError(t, err)
	})
}

// TransactWriteItems rejects a ClientRequestToken that is set and empty (the API reference gives
// a minimum length of 1; DynamoDB Local accepts it) or over 36 characters (UTF-16 code units, as
// DynamoDB counts them) after the item count and before every other check, the mode and the
// items included (#319).
func TestServerTransactWriteItemsClientRequestToken(t *testing.T) {
	long := strings.Repeat("x", 37)
	badNumber := putTransactItem("pokemons", "n")
	badNumber.Put.Item["n"] = &AttributeValue{N: aws.String("abc")}

	tests := []struct {
		name  string
		input *TransactWriteItemsInput
		want  string
	}{
		{"OverLimit", &TransactWriteItemsInput{ClientRequestToken: aws.String(long), TransactItems: putManyItems(1)}, "Value " + long + tokenSuffix},
		{
			"Emoji", &TransactWriteItemsInput{ClientRequestToken: aws.String(strings.Repeat("\U0001F600", 19)), TransactItems: putManyItems(1)},
			"Value " + strings.Repeat("\U0001F600", 19) + tokenSuffix,
		},
		{"EmptyToken", &TransactWriteItemsInput{ClientRequestToken: aws.String(""), TransactItems: putManyItems(1)}, tokenEmptyMessage},
		{"EmptyTokenBeforeMode", &TransactWriteItemsInput{ClientRequestToken: aws.String(""), ReturnConsumedCapacity: "FOO", TransactItems: putManyItems(1)}, tokenEmptyMessage},
		{"EmptyTokenAfterEmptyList", &TransactWriteItemsInput{ClientRequestToken: aws.String(""), TransactItems: []TransactWriteItem{}}, transactEmptyMessage},
		{"EmptyListFirst", &TransactWriteItemsInput{ClientRequestToken: aws.String(long), TransactItems: []TransactWriteItem{}}, transactEmptyMessage},
		{"TooManyFirst", &TransactWriteItemsInput{ClientRequestToken: aws.String(long), TransactItems: putManyItems(101)}, transactTooManyMessage},
		{
			"BeforeMode", &TransactWriteItemsInput{ClientRequestToken: aws.String(long), ReturnConsumedCapacity: "FOO", TransactItems: putManyItems(1)},
			"Value " + long + tokenSuffix,
		},
		{
			"BeforeNoOperation", &TransactWriteItemsInput{ClientRequestToken: aws.String(long), TransactItems: []TransactWriteItem{{}}},
			"Value " + long + tokenSuffix,
		},
		{
			"BeforeNumber", &TransactWriteItemsInput{ClientRequestToken: aws.String(long), TransactItems: []TransactWriteItem{badNumber}},
			"Value " + long + tokenSuffix,
		},
		{
			"BeforeMissingTable", &TransactWriteItemsInput{ClientRequestToken: aws.String(long), TransactItems: []TransactWriteItem{putTransactItem("missing", "1")}},
			"Value " + long + tokenSuffix,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newServerWithPokemonTable(t)

			_, err := client.TransactWriteItems(context.Background(), tt.input)

			requireValidation(t, err, tt.want)

			// A rejected request applies nothing.
			out, getErr := client.GetItem(context.Background(), &GetItemInput{TableName: aws.String("pokemons"), Key: idKey("0")})
			require.NoError(t, getErr)
			require.Empty(t, out.Item)
		})
	}

	for name, token := range map[string]string{
		"AtLimit": strings.Repeat("x", 36), "AccentsAtLimit": strings.Repeat("é", 36), "OneCharacter": "x",
	} {
		t.Run(name+"IsAccepted", func(t *testing.T) {
			_, err := newServerWithPokemonTable(t).TransactWriteItems(context.Background(),
				&TransactWriteItemsInput{ClientRequestToken: aws.String(token), TransactItems: putManyItems(1)})
			require.NoError(t, err)
		})
	}
}

// A null entry in TransactItems is a ValidationException for TransactWriteItems (the text of an
// item with no operation), where DynamoDB Local answers 500 InternalFailure (#319), and, for
// TransactGetItems, the text of a null list, as in Local.
func TestServerTransactNullEntry(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	t.Cleanup(ts.Close)

	status, body := postRawJSON(t, ts.URL, "CreateTable", `{"TableName":"pokemons","BillingMode":"PAY_PER_REQUEST",
		"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}]}`)
	require.Equal(t, http.StatusOK, status, body)

	put := `{"Put":{"TableName":"pokemons","Item":{"id":{"S":"001"}}}}`
	get := `{"Get":{"TableName":"pokemons","Key":{"id":{"S":"001"}}}}`

	tests := []struct {
		name   string
		target string
		body   string
		want   string
	}{
		{"WriteOnlyNull", "TransactWriteItems", `{"TransactItems":[null]}`, transactNoOpMessage},
		{"WriteNullAfterValid", "TransactWriteItems", `{"TransactItems":[` + put + `,null]}`, transactNoOpMessage},
		{"WriteNullBeforeValid", "TransactWriteItems", `{"TransactItems":[null,` + put + `]}`, transactNoOpMessage},
		{"GetOnlyNull", "TransactGetItems", `{"TransactItems":[null]}`, transactGetNullMessage},
		{"GetNullAfterValid", "TransactGetItems", `{"TransactItems":[` + get + `,null]}`, transactGetNullMessage},
		{"GetNullBeforeValid", "TransactGetItems", `{"TransactItems":[null,` + get + `]}`, transactGetNullMessage},
		{"GetEmptyEntry", "TransactGetItems", `{"TransactItems":[{}]}`, transactGetNullMessage},
		{"GetNoItems", "TransactGetItems", `{}`, transactGetNullMessage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, body := postRawJSON(t, ts.URL, tt.target, tt.body)

			require.Equal(t, http.StatusBadRequest, status, body)
			require.Contains(t, body, "ValidationException")
			require.Contains(t, body, tt.want)
		})
	}
}
