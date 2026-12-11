package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// httpPage is the part of the answer to a Query or a Scan that the tests below read.
type httpPage struct {
	Count            int                            `json:"Count"`
	Items            []map[string]map[string]string `json:"Items"`
	LastEvaluatedKey map[string]map[string]string   `json:"LastEvaluatedKey"`
}

// readOverHTTP posts a request that is accepted and decodes the page it answers.
func readOverHTTP(t *testing.T, url, target, request string) (httpPage, string) {
	t.Helper()

	status, body := postRawJSON(t, url, target, request)
	require.Equal(t, http.StatusOK, status, body)

	var out httpPage

	require.NoError(t, json.Unmarshal([]byte(body), &out))

	return out, body
}

// rejectedOverHTTP posts a request that is a ValidationException and checks its text.
func rejectedOverHTTP(t *testing.T, url, target, request, want string) {
	t.Helper()

	status, body := postRawJSON(t, url, target, request)
	require.Equal(t, http.StatusBadRequest, status, body)
	require.Contains(t, body, "ValidationException")
	require.Contains(t, body, want)
}

// The request members of a Query, a Scan and a transaction are read from the JSON by their names, and
// only a request over HTTP sends them by those names: the tests in process build the Go structs. Each
// member below is sent as raw JSON, and what the server does with it is asserted, so a member that is
// read under another name is ignored and the effect is missing.
func TestTheHandlerReadsTheMembersOfASearchAndATransactionOverHTTP(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	status, body := postRawJSON(t, ts.URL, "CreateTable", `{"TableName":"orders","BillingMode":"PAY_PER_REQUEST",
		"KeySchema":[{"AttributeName":"customer","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],
		"AttributeDefinitions":[{"AttributeName":"customer","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"status","AttributeType":"S"}],
		"GlobalSecondaryIndexes":[{"IndexName":"by-status","KeySchema":[{"AttributeName":"status","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}`)
	require.Equal(t, http.StatusOK, status, body)

	for _, item := range []string{"order#1", "order#2", "order#3", "order#4"} {
		status, body = postRawJSON(t, ts.URL, "PutItem", `{"TableName":"orders","Item":{"customer":{"S":"alice"},"sk":{"S":"`+item+`"},"status":{"S":"shipped"}}}`)
		require.Equal(t, http.StatusOK, status, body)
	}

	withQuery := func(extra string) string {
		return `{"TableName":"orders","KeyConditionExpression":"customer = :c","ExpressionAttributeValues":{":c":{"S":"alice"}}` + extra + `}`
	}

	t.Run("Query ScanIndexForward", func(t *testing.T) {
		forward, _ := readOverHTTP(t, ts.URL, "Query", withQuery(``))
		require.Equal(t, "order#1", forward.Items[0]["sk"]["S"])

		backward, _ := readOverHTTP(t, ts.URL, "Query", withQuery(`,"ScanIndexForward":false`))
		require.Equal(t, "order#4", backward.Items[0]["sk"]["S"])
	})

	t.Run("Query ConsistentRead", func(t *testing.T) {
		rejectedOverHTTP(t, ts.URL, "Query", `{"TableName":"orders","IndexName":"by-status","ConsistentRead":true,"KeyConditionExpression":"#s = :s",
			"ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":s":{"S":"shipped"}}}`, gsiConsistentReadText)
	})

	t.Run("Scan ConsistentRead", func(t *testing.T) {
		rejectedOverHTTP(t, ts.URL, "Scan", `{"TableName":"orders","IndexName":"by-status","ConsistentRead":true}`, gsiConsistentReadText)
	})

	t.Run("Scan IndexName", func(t *testing.T) {
		rejectedOverHTTP(t, ts.URL, "Scan", `{"TableName":"orders","IndexName":"nope"}`, "The table does not have the specified index: nope | table: orders")
	})

	t.Run("Scan Limit", func(t *testing.T) {
		out, body := readOverHTTP(t, ts.URL, "Scan", `{"TableName":"orders","Limit":1}`)
		require.Equal(t, 1, out.Count, body)
		require.NotEmpty(t, out.LastEvaluatedKey, body)

		rejectedOverHTTP(t, ts.URL, "Scan", `{"TableName":"orders","Limit":0}`, scanLimitText)
	})

	t.Run("Scan Segment and TotalSegments", func(t *testing.T) {
		first, body := readOverHTTP(t, ts.URL, "Scan", `{"TableName":"orders","Segment":0,"TotalSegments":2}`)
		second, other := readOverHTTP(t, ts.URL, "Scan", `{"TableName":"orders","Segment":1,"TotalSegments":2}`)
		require.Equal(t, 4, first.Count+second.Count, body+other)

		rejectedOverHTTP(t, ts.URL, "Scan", `{"TableName":"orders","Segment":2,"TotalSegments":2}`, segmentRangeText)
	})

	t.Run("Scan Select", func(t *testing.T) {
		out, body := readOverHTTP(t, ts.URL, "Scan", `{"TableName":"orders","Select":"COUNT"}`)
		require.Equal(t, 4, out.Count, body)
		require.Empty(t, out.Items, body)
		require.NotContains(t, body, `"Items"`)
	})

	t.Run("TransactWriteItems Update and Delete ReturnValuesOnConditionCheckFailure", func(t *testing.T) {
		key := `{"customer":{"S":"alice"},"sk":{"S":"order#1"}}`

		rejectedOverHTTP(t, ts.URL, "TransactWriteItems", `{"TransactItems":[{"Update":{"TableName":"orders","Key":`+key+`,
			"UpdateExpression":"SET #n = :v","ExpressionAttributeNames":{"#n":"note"},"ExpressionAttributeValues":{":v":{"S":"x"}},
			"ReturnValuesOnConditionCheckFailure":"BOGUS"}}]}`, bogusModeText("update"))

		rejectedOverHTTP(t, ts.URL, "TransactWriteItems", `{"TransactItems":[{"Delete":{"TableName":"orders","Key":`+key+`,
			"ReturnValuesOnConditionCheckFailure":"BOGUS"}}]}`, bogusModeText("delete"))
	})
}
