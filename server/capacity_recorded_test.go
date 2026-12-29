package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The consumed capacity real DynamoDB reports (#464, records R2CapConditionCheckBilling,
// R2CapTokenReplayBilling and R2CapScanProvisioned).
func TestConsumedCapacityAsRecorded(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	post := func(op, body string) string {
		req, err := http.NewRequest(http.MethodPost, ts.URL, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("X-Amz-Target", targetPrefix+"."+op)

		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)

		defer func() { require.NoError(t, resp.Body.Close()) }()

		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode, string(raw))

		var out struct{ ConsumedCapacity json.RawMessage }

		require.NoError(t, json.Unmarshal(raw, &out))

		return strings.ReplaceAll(string(out.ConsumedCapacity), `"TableName":"units",`, "")
	}

	post("CreateTable", `{"TableName":"units","BillingMode":"PAY_PER_REQUEST",
		"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],
		"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
		"GlobalSecondaryIndexes":[{"IndexName":"by-g","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}`)

	const (
		empty5    = `{"CapacityUnits":0.5,"Table":{"CapacityUnits":0.5}}`
		emptyGSI  = `{"CapacityUnits":0.5,"GlobalSecondaryIndexes":{"by-g":{"CapacityUnits":0.5}},"Table":{"CapacityUnits":0}}`
		queryTail = `"ExpressionAttributeValues":{":v":{"S":"none"}},"ReturnConsumedCapacity":`
	)

	// Reads that find nothing cost the minimum read.
	for _, tc := range []struct{ op, body, want string }{
		{"Scan", `{"TableName":"units","ReturnConsumedCapacity":"TOTAL"}`, `{"CapacityUnits":0.5}`},
		{"Scan", `{"TableName":"units","ReturnConsumedCapacity":"INDEXES"}`, empty5},
		{"Scan", `{"TableName":"units","ConsistentRead":true,"ReturnConsumedCapacity":"TOTAL"}`, `{"CapacityUnits":1}`},
		{"Scan", `{"TableName":"units","IndexName":"by-g","ReturnConsumedCapacity":"INDEXES"}`, emptyGSI},
		{"Query", `{"TableName":"units","KeyConditionExpression":"pk = :v",` + queryTail + `"INDEXES"}`, empty5},
		{"Query", `{"TableName":"units","ConsistentRead":true,"KeyConditionExpression":"pk = :v",` + queryTail + `"TOTAL"}`, `{"CapacityUnits":1}`},
		{"Query", `{"TableName":"units","IndexName":"by-g","KeyConditionExpression":"g = :v",` + queryTail + `"INDEXES"}`, emptyGSI},
	} {
		require.JSONEq(t, tc.want, post(tc.op, tc.body), "%s %s", tc.op, tc.body)
	}

	item := func(pk string, kb int, g string) string {
		return `{"pk":{"S":"` + pk + `"},` + g + `"data":{"S":"` + strings.Repeat("x", kb*1024-200) + `"}}`
	}
	put := func(items ...string) string {
		for i := range items {
			items[i] = `{"Put":{"TableName":"units","Item":` + items[i] + `}}`
		}

		return strings.Join(items, ",")
	}
	check := func(pks ...string) string {
		for i := range pks {
			pks[i] = `{"ConditionCheck":{"TableName":"units","Key":{"pk":{"S":"` + pks[i] + `"}},"ConditionExpression":"attribute_exists(pk) OR attribute_not_exists(pk)"}}`
		}

		return strings.Join(pks, ",")
	}

	const inG = `"g":{"S":"g"},`

	// The steps depend on each other. A step with a token is sent twice more, and bills reads then.
	for _, step := range []struct{ name, items, token, total, indexes, replay string }{
		{
			name: "puts without the index key", items: put(item("five", 5, ""), item("nine", 9, "")), token: "a",
			total: "28", indexes: `"Table":{"CapacityUnits":28,"WriteCapacityUnits":28}`, replay: "10",
		},
		{
			name: "puts that enter the index", items: put(item("g5", 5, inG), item("g9", 9, inG)), token: "b", total: "42",
			indexes: `"GlobalSecondaryIndexes":{"by-g":{"CapacityUnits":14,"WriteCapacityUnits":14}},"Table":{"CapacityUnits":28,"WriteCapacityUnits":28}`,
			replay:  "10",
		},
		{name: "check of 5 KB", items: check("five"), total: "10", indexes: `"Table":{"CapacityUnits":10,"WriteCapacityUnits":10}`},
		{name: "check of 9 KB in the index", items: check("g9"), total: "18", indexes: `"Table":{"CapacityUnits":18,"WriteCapacityUnits":18}`},
		{name: "two checks", items: check("five", "nine"), total: "28", indexes: `"Table":{"CapacityUnits":28,"WriteCapacityUnits":28}`},
		{name: "check of a missing item", items: check("none"), total: "2", indexes: `"Table":{"CapacityUnits":2,"WriteCapacityUnits":2}`},
	} {
		body := `{"TransactItems":[` + step.items + `],"ReturnConsumedCapacity":"INDEXES"`
		if step.token != "" {
			body += `,"ClientRequestToken":"` + step.token + `"`
		}

		require.JSONEq(t, `[{"CapacityUnits":`+step.total+`,"WriteCapacityUnits":`+step.total+`,`+step.indexes+`}]`,
			post("TransactWriteItems", body+"}"), step.name)

		if step.token == "" {
			continue
		}

		for range 2 {
			require.JSONEq(t, `[{"CapacityUnits":`+step.replay+`,"ReadCapacityUnits":`+step.replay+
				`,"Table":{"CapacityUnits":`+step.replay+`,"ReadCapacityUnits":`+step.replay+`}}]`,
				post("TransactWriteItems", body+"}"), step.name+", repeated")
		}
	}

	require.JSONEq(t, `[{"CapacityUnits":4,"ReadCapacityUnits":4}]`, post("TransactGetItems",
		`{"TransactItems":[{"Get":{"TableName":"units","Key":{"pk":{"S":"five"}}}}],"ReturnConsumedCapacity":"TOTAL"}`))
	require.JSONEq(t, `[{"CapacityUnits":10,"WriteCapacityUnits":10}]`, post("TransactWriteItems",
		`{"TransactItems":[`+put(item("g5", 5, inG))+`],"ReturnConsumedCapacity":"TOTAL"}`), "an overwrite that does not change the index entry")
}
