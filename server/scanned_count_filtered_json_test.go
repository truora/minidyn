package server

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A filter keeps some of the items it reads, so Count is smaller than ScannedCount. Both numbers are
// members of the response body, and only the raw JSON shows their wire names: the SDK client reads
// them by the same names, and would answer 0 for one the server sent under another.
func TestServerFilteredQueryAndScanSendCountAndScannedCountOverTheWire(t *testing.T) {
	srv := NewServer()

	rawCall(t, srv, "CreateTable", `{"TableName":"orders",
		"KeySchema":[{"AttributeName":"customer","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],
		"AttributeDefinitions":[{"AttributeName":"customer","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}],
		"BillingMode":"PAY_PER_REQUEST"}`)

	for i, status := range []string{"shipped", "pending", "shipped", "pending"} {
		rawCall(t, srv, "PutItem", `{"TableName":"orders","Item":{"customer":{"S":"alice"},"sk":{"S":"order#`+
			string(rune('1'+i))+`"},"status":{"S":"`+status+`"}}}`)
	}

	filter := `"FilterExpression":"#s = :s","ExpressionAttributeNames":{"#s":"status"}`

	out := rawCall(t, srv, "Query", `{"TableName":"orders","KeyConditionExpression":"customer = :c",`+filter+
		`,"ExpressionAttributeValues":{":c":{"S":"alice"},":s":{"S":"shipped"}}}`)
	require.JSONEq(t, `2`, string(out["Count"]))
	require.JSONEq(t, `4`, string(out["ScannedCount"]))
	require.True(t, strings.HasPrefix(string(out["Items"]), "["), string(out["Items"]))

	out = rawCall(t, srv, "Scan", `{"TableName":"orders",`+filter+`,"ExpressionAttributeValues":{":s":{"S":"shipped"}}}`)
	require.JSONEq(t, `2`, string(out["Count"]))
	require.JSONEq(t, `4`, string(out["ScannedCount"]))
	require.True(t, strings.HasPrefix(string(out["Items"]), "["), string(out["Items"]))
}
