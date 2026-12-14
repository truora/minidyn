package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	// DynamoDB Local words an empty TransactGetItems list as a null one (#319).
	transactGetNullMessage = "Value null at 'transactItems' failed to satisfy constraint: Member must not be null"
)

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
