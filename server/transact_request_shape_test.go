package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	// real DynamoDB's text for a null entry of TransactItems (#472).
	transactNullEntryMessage = "TransactItems can't be null"
	// DynamoDB Local words an empty TransactGetItems list as a null one (#319).
	transactGetNullMessage = "Value null at 'transactItems' failed to satisfy constraint: Member must not be null"
)

// A null entry in TransactItems is a ValidationException, where DynamoDB Local answers 500
// InternalFailure for TransactWriteItems (#319), with real DynamoDB's text (#472). An entry of
// TransactGetItems that sets no Get gets the text of a null list, as in Local.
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
		{"WriteOnlyNull", "TransactWriteItems", `{"TransactItems":[null]}`, transactNullEntryMessage},
		{"WriteNullAfterValid", "TransactWriteItems", `{"TransactItems":[` + put + `,null]}`, transactNullEntryMessage},
		{"WriteNullBeforeValid", "TransactWriteItems", `{"TransactItems":[null,` + put + `]}`, transactNullEntryMessage},
		{"GetOnlyNull", "TransactGetItems", `{"TransactItems":[null]}`, transactNullEntryMessage},
		{"GetNullAfterValid", "TransactGetItems", `{"TransactItems":[` + get + `,null]}`, transactNullEntryMessage},
		{"GetNullBeforeValid", "TransactGetItems", `{"TransactItems":[null,` + get + `]}`, transactNullEntryMessage},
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
