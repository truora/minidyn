package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// answerOverHTTP posts a request the server accepts and decodes its answer into a generic object.
func answerOverHTTP(t *testing.T, url, target, request string) map[string]any {
	t.Helper()

	status, body := postRawJSON(t, url, target, request)
	require.Equal(t, http.StatusOK, status, body)

	var out map[string]any

	require.NoError(t, json.Unmarshal([]byte(body), &out))

	return out
}

// failedOverHTTP posts a request the server answers with the error type and checks the text.
func failedOverHTTP(t *testing.T, url, target, request, errType, want string) {
	t.Helper()

	status, body := postRawJSON(t, url, target, request)
	require.Equal(t, http.StatusBadRequest, status, body)

	var failure struct {
		Type    string `json:"__type"`
		Message string `json:"message"`
	}

	require.NoError(t, json.Unmarshal([]byte(body), &failure))
	require.Contains(t, failure.Type, errType, body)
	require.Contains(t, failure.Message, want, body)
}

// The expression members of a request, the ones that name an expression and the ones that fill it,
// and ReturnConsumedCapacity, are read from the JSON by their names, and the ConsumedCapacity of the
// answer is written under its own: only a request over HTTP sends and reads them by those names, as the
// tests in process build the Go structs. Each member is sent as raw JSON to every operation that takes
// it, and what the server does with it is asserted.
func TestTheHandlerReadsTheExpressionMembersOfEveryOperationOverHTTP(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	status, body := postRawJSON(t, ts.URL, "CreateTable", `{"TableName":"items","BillingMode":"PAY_PER_REQUEST",
		"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}]}`)
	require.Equal(t, http.StatusOK, status, body)

	status, body = postRawJSON(t, ts.URL, "PutItem", `{"TableName":"items","Item":{"id":{"S":"001"},"a":{"S":"A"}}}`)
	require.Equal(t, http.StatusOK, status, body)

	const (
		names    = `"ExpressionAttributeNames":{"#a":"a"}`
		wantItem = `{"a":{"S":"A"}}`
	)

	consumed := func(t *testing.T, out map[string]any, units float64) {
		t.Helper()

		cc, ok := out["ConsumedCapacity"].(map[string]any)
		require.True(t, ok, "ConsumedCapacity in %v", out)
		require.Equal(t, "items", cc["TableName"])
		require.Equal(t, units, cc["CapacityUnits"])
	}
	consumedList := func(t *testing.T, out map[string]any, units float64) {
		t.Helper()

		list, ok := out["ConsumedCapacity"].([]any)
		require.True(t, ok, "ConsumedCapacity in %v", out)
		require.Len(t, list, 1)

		cc, ok := list[0].(map[string]any)
		require.True(t, ok)
		require.Equal(t, "items", cc["TableName"])
		require.Equal(t, units, cc["CapacityUnits"])
	}
	jsonOf := func(t *testing.T, v any) string {
		t.Helper()

		raw, err := json.Marshal(v)
		require.NoError(t, err)

		return string(raw)
	}

	t.Run("GetItem", func(t *testing.T) {
		out := answerOverHTTP(t, ts.URL, "GetItem", `{"TableName":"items","Key":{"id":{"S":"001"}},"ProjectionExpression":"#a",`+names+`,
			"ConsistentRead":true,"ReturnConsumedCapacity":"TOTAL"}`)
		require.JSONEq(t, wantItem, jsonOf(t, out["Item"]))
		consumed(t, out, 1)

		failedOverHTTP(t, ts.URL, "GetItem", `{"TableName":"items","Key":{"id":{"S":"001"}},"ProjectionExpression":"id",`+names+`}`,
			"ValidationException", "Value provided in ExpressionAttributeNames unused in expressions")
	})

	t.Run("Query", func(t *testing.T) {
		out := answerOverHTTP(t, ts.URL, "Query", `{"TableName":"items","KeyConditionExpression":"id = :id","FilterExpression":"#a = :a",
			"ProjectionExpression":"#a",`+names+`,"ExpressionAttributeValues":{":id":{"S":"001"},":a":{"S":"A"}},"ReturnConsumedCapacity":"TOTAL"}`)
		require.JSONEq(t, `[`+wantItem+`]`, jsonOf(t, out["Items"]))
		consumed(t, out, 0.5)

		failedOverHTTP(t, ts.URL, "Query", `{"TableName":"items","KeyConditionExpression":"id = :id","FilterExpression":"#a = :zz",`+names+`,
			"ExpressionAttributeValues":{":id":{"S":"001"}}}`, "ValidationException", "attribute value: :zz")
	})

	t.Run("Scan", func(t *testing.T) {
		out := answerOverHTTP(t, ts.URL, "Scan", `{"TableName":"items","FilterExpression":"#a = :a","ProjectionExpression":"#a",`+names+`,
			"ExpressionAttributeValues":{":a":{"S":"A"}},"ReturnConsumedCapacity":"TOTAL"}`)
		require.JSONEq(t, `[`+wantItem+`]`, jsonOf(t, out["Items"]))
		consumed(t, out, 0.5)

		failedOverHTTP(t, ts.URL, "Scan", `{"TableName":"items","FilterExpression":"#a = :a AND"}`,
			"ValidationException", `Invalid FilterExpression: Syntax error; token: "<EOF>", near: "AND"`)
	})

	t.Run("BatchGetItem", func(t *testing.T) {
		out := answerOverHTTP(t, ts.URL, "BatchGetItem", `{"RequestItems":{"items":{"Keys":[{"id":{"S":"001"}}],"ProjectionExpression":"#a",`+names+`}},
			"ReturnConsumedCapacity":"TOTAL"}`)
		require.JSONEq(t, `{"items":[`+wantItem+`]}`, jsonOf(t, out["Responses"]))
		consumedList(t, out, 0.5)
	})

	t.Run("BatchGetItem consistent", func(t *testing.T) {
		out := answerOverHTTP(t, ts.URL, "BatchGetItem", `{"RequestItems":{"items":{"Keys":[{"id":{"S":"001"}}],"ConsistentRead":true}},
			"ReturnConsumedCapacity":"TOTAL"}`)
		consumedList(t, out, 1)
	})

	t.Run("TransactGetItems", func(t *testing.T) {
		out := answerOverHTTP(t, ts.URL, "TransactGetItems", `{"TransactItems":[{"Get":{"TableName":"items","Key":{"id":{"S":"001"}},
			"ProjectionExpression":"#a",`+names+`}}],"ReturnConsumedCapacity":"TOTAL"}`)
		require.JSONEq(t, `[{"Item":`+wantItem+`}]`, jsonOf(t, out["Responses"]))
		consumedList(t, out, 2)
	})

	t.Run("PutItem and DeleteItem", func(t *testing.T) {
		failing := `"ConditionExpression":"#a = :other",` + names + `,"ExpressionAttributeValues":{":other":{"S":"B"}}`

		failedOverHTTP(t, ts.URL, "PutItem", `{"TableName":"items","Item":{"id":{"S":"001"}},`+failing+`}`,
			"ConditionalCheckFailedException", "The conditional request failed")
		failedOverHTTP(t, ts.URL, "DeleteItem", `{"TableName":"items","Key":{"id":{"S":"001"}},`+failing+`}`,
			"ConditionalCheckFailedException", "The conditional request failed")

		out := answerOverHTTP(t, ts.URL, "PutItem", `{"TableName":"items","Item":{"id":{"S":"002"},"a":{"S":"B"}},
			"ConditionExpression":"attribute_not_exists(#a)",`+names+`,"ReturnConsumedCapacity":"TOTAL"}`)
		consumed(t, out, 1)

		out = answerOverHTTP(t, ts.URL, "DeleteItem", `{"TableName":"items","Key":{"id":{"S":"002"}},
			"ConditionExpression":"#a = :b",`+names+`,"ExpressionAttributeValues":{":b":{"S":"B"}},"ReturnConsumedCapacity":"TOTAL"}`)
		consumed(t, out, 1)
	})

	t.Run("UpdateItem", func(t *testing.T) {
		answerOverHTTP(t, ts.URL, "PutItem", `{"TableName":"items","Item":{"id":{"S":"upd"},"a":{"S":"A"}}}`)

		out := answerOverHTTP(t, ts.URL, "UpdateItem", `{"TableName":"items","Key":{"id":{"S":"upd"}},"UpdateExpression":"SET #a = :v",
			"ConditionExpression":"#a = :a",`+names+`,"ExpressionAttributeValues":{":v":{"S":"Z"},":a":{"S":"A"}},
			"ReturnValues":"UPDATED_NEW","ReturnConsumedCapacity":"TOTAL"}`)
		require.JSONEq(t, `{"a":{"S":"Z"}}`, jsonOf(t, out["Attributes"]))
		consumed(t, out, 1)

		failedOverHTTP(t, ts.URL, "UpdateItem", `{"TableName":"items","Key":{"id":{"S":"upd"}},"UpdateExpression":"SET n = ="}`,
			"ValidationException", `Invalid UpdateExpression: Syntax error; token: "=", near: "= ="`)
	})

	t.Run("a number of 38 digits keeps its digits over the wire", func(t *testing.T) {
		const digits = "12345678901234567890123456789012345678"

		answerOverHTTP(t, ts.URL, "UpdateItem", `{"TableName":"items","Key":{"id":{"S":"num"}},"UpdateExpression":"SET n = :n",
			"ExpressionAttributeValues":{":n":{"N":"`+digits+`"}}}`)

		out := answerOverHTTP(t, ts.URL, "GetItem", `{"TableName":"items","Key":{"id":{"S":"num"}},"ProjectionExpression":"n"}`)
		require.JSONEq(t, `{"n":{"N":"`+digits+`"}}`, jsonOf(t, out["Item"]))

		out = answerOverHTTP(t, ts.URL, "UpdateItem", `{"TableName":"items","Key":{"id":{"S":"num"}},"UpdateExpression":"SET n = n + :one",
			"ExpressionAttributeValues":{":one":{"N":"1"}},"ReturnValues":"UPDATED_NEW"}`)
		require.JSONEq(t, `{"n":{"N":"12345678901234567890123456789012345679"}}`, jsonOf(t, out["Attributes"]))

		failedOverHTTP(t, ts.URL, "UpdateItem", `{"TableName":"items","Key":{"id":{"S":"num"}},"UpdateExpression":"ADD n :half",
			"ExpressionAttributeValues":{":half":{"N":"0.5"}}}`, "ValidationException", "DynamoDB only supports precision up to 38 digits")
	})

	t.Run("BatchWriteItem", func(t *testing.T) {
		out := answerOverHTTP(t, ts.URL, "BatchWriteItem", `{"RequestItems":{"items":[{"PutRequest":{"Item":{"id":{"S":"003"}}}}]},
			"ReturnConsumedCapacity":"TOTAL"}`)
		consumedList(t, out, 1)
	})

	// The item of this subtest is its own, so it runs alone too (-run .../TransactWriteItems).
	t.Run("TransactWriteItems", func(t *testing.T) {
		answerOverHTTP(t, ts.URL, "PutItem", `{"TableName":"items","Item":{"id":{"S":"tx"},"a":{"S":"A"}}}`)

		out := answerOverHTTP(t, ts.URL, "TransactWriteItems", `{"TransactItems":[{"Update":{"TableName":"items","Key":{"id":{"S":"tx"}},
			"UpdateExpression":"SET #a = :v","ConditionExpression":"#a = :a",`+names+`,
			"ExpressionAttributeValues":{":v":{"S":"Y"},":a":{"S":"A"}}}}],"ReturnConsumedCapacity":"TOTAL"}`)
		consumedList(t, out, 2)

		failedOverHTTP(t, ts.URL, "TransactWriteItems", `{"TransactItems":[{"ConditionCheck":{"TableName":"items","Key":{"id":{"S":"tx"}},
			"ConditionExpression":"#a = :other",`+names+`,"ExpressionAttributeValues":{":other":{"S":"B"}}}}]}`,
			"TransactionCanceledException", "ConditionalCheckFailed")

		failedOverHTTP(t, ts.URL, "TransactWriteItems", `{"TransactItems":[{"Delete":{"TableName":"items","Key":{"id":{"S":"tx"}},
			"ConditionExpression":"#a = "}}]}`, "ValidationException", `Invalid ConditionExpression: Syntax error`)
	})

	// A Put and a Delete of a TransactWriteItems read the names and values their condition declares
	// from their own members, as an Update does.
	t.Run("TransactWriteItems Put and Delete with a declared name and value", func(t *testing.T) {
		out := answerOverHTTP(t, ts.URL, "TransactWriteItems", `{"TransactItems":[{"Put":{"TableName":"items","Item":{"id":{"S":"004"},"a":{"S":"P"}},
			"ConditionExpression":"attribute_not_exists(#a) OR #a = :v",`+names+`,"ExpressionAttributeValues":{":v":{"S":"P"}}}}],
			"ReturnConsumedCapacity":"TOTAL"}`)
		consumedList(t, out, 2)

		out = answerOverHTTP(t, ts.URL, "GetItem", `{"TableName":"items","Key":{"id":{"S":"004"}}}`)
		require.JSONEq(t, `{"id":{"S":"004"},"a":{"S":"P"}}`, jsonOf(t, out["Item"]))

		failedOverHTTP(t, ts.URL, "TransactWriteItems", `{"TransactItems":[{"Delete":{"TableName":"items","Key":{"id":{"S":"004"}},
			"ConditionExpression":"#a = :v",`+names+`,"ExpressionAttributeValues":{":v":{"S":"other"}}}}]}`,
			"TransactionCanceledException", "ConditionalCheckFailed")

		out = answerOverHTTP(t, ts.URL, "TransactWriteItems", `{"TransactItems":[{"Delete":{"TableName":"items","Key":{"id":{"S":"004"}},
			"ConditionExpression":"#a = :v",`+names+`,"ExpressionAttributeValues":{":v":{"S":"P"}}}}],"ReturnConsumedCapacity":"TOTAL"}`)
		consumedList(t, out, 2)

		out = answerOverHTTP(t, ts.URL, "GetItem", `{"TableName":"items","Key":{"id":{"S":"004"}}}`)
		require.Empty(t, out["Item"])
	})
}

// The breakdown of ReturnConsumedCapacity INDEXES is written under the names of DynamoDB's Capacity:
// CapacityUnits for the request, the table and each index, in Table, GlobalSecondaryIndexes and
// LocalSecondaryIndexes, and never the ReadCapacityUnits or WriteCapacityUnits of a provisioned table.
func TestTheHandlerWritesTheIndexBreakdownOfConsumedCapacityUnderItsNames(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	status, body := postRawJSON(t, ts.URL, "CreateTable", `{"TableName":"indexed","BillingMode":"PAY_PER_REQUEST",
		"KeySchema":[{"AttributeName":"id","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],
		"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},
			{"AttributeName":"gk","AttributeType":"S"},{"AttributeName":"lk","AttributeType":"S"}],
		"GlobalSecondaryIndexes":[{"IndexName":"by-gk","KeySchema":[{"AttributeName":"gk","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}],
		"LocalSecondaryIndexes":[{"IndexName":"by-lk","KeySchema":[{"AttributeName":"id","KeyType":"HASH"},{"AttributeName":"lk","KeyType":"RANGE"}],
			"Projection":{"ProjectionType":"ALL"}}]}`)
	require.Equal(t, http.StatusOK, status, body)

	out := answerOverHTTP(t, ts.URL, "PutItem", `{"TableName":"indexed","ReturnConsumedCapacity":"INDEXES",
		"Item":{"id":{"S":"1"},"sk":{"S":"a"},"gk":{"S":"g"},"lk":{"S":"l"}}}`)

	cc, ok := out["ConsumedCapacity"].(map[string]any)
	require.True(t, ok, "ConsumedCapacity in %v", out)
	require.Equal(t, "indexed", cc["TableName"])
	require.Equal(t, 3.0, cc["CapacityUnits"])
	require.NotContains(t, cc, "ReadCapacityUnits")
	require.NotContains(t, cc, "WriteCapacityUnits")

	table, ok := cc["Table"].(map[string]any)
	require.True(t, ok, "Table in %v", cc)
	require.Equal(t, map[string]any{"CapacityUnits": 1.0}, table)

	gsi, ok := cc["GlobalSecondaryIndexes"].(map[string]any)
	require.True(t, ok, "GlobalSecondaryIndexes in %v", cc)
	require.Equal(t, map[string]any{"by-gk": map[string]any{"CapacityUnits": 1.0}}, gsi)

	lsi, ok := cc["LocalSecondaryIndexes"].(map[string]any)
	require.True(t, ok, "LocalSecondaryIndexes in %v", cc)
	require.Equal(t, map[string]any{"by-lk": map[string]any{"CapacityUnits": 1.0}}, lsi)
}
