package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	transactNullMessage  = "Value null at 'transactItems' failed to satisfy constraint: Member must not be null"
	transactEmptyMessage = "Value [] at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1"

	transactNoOpMessage   = "Invalid Request: TransactWriteRequest should contain Delete or Put or Update request"
	transactTwoOpsMessage = "TransactItems can only contain one of Check, Put, Update or Delete"
)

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
