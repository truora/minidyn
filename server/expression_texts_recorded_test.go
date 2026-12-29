package server

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The texts of real DynamoDB for four mistakes in an expression (#473), each recorded 10 times out of
// 10 (R3TextAttributeType, R3TextOverlap, R3TextPlaceholderKeys).
func TestExpressionTextsAsRecorded(t *testing.T) {
	const (
		pathAsType = "Incorrect operand type for operator or function; operator or function: attribute_type, operand type: " +
			"{S,SS,N,NS,B,BS,BOOL,NULL,L,M,HD,DOUBLE,FLOAT,HDS,FS,DOUBLESET,DICT,DECIMAL,INT,DECIMALSET,INTSET}"
		overlap = "Two document paths overlap with each other; must remove or rewrite one of these paths; "
		noName  = "An expression attribute name used in the document path is not defined; attribute name: "
		noValue = "An expression attribute value used in expression is not defined; attribute value: "
	)

	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	post := func(op, body string) (int, string) {
		status, raw := postRawJSON(t, ts.URL, op, body)

		var answer struct {
			Message string `json:"message"`
		}

		require.NoError(t, json.Unmarshal([]byte(raw), &answer))

		text, _, _ := strings.Cut(answer.Message, " | ")

		return status, text
	}

	status, text := post("CreateTable", `{"TableName":"texts","BillingMode":"PAY_PER_REQUEST",
		"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]}`)
	require.Equal(t, 200, status, text)

	status, text = post("PutItem", `{"TableName":"texts","Item":{"pk":{"S":"a"},"a":{"S":"x"},"b":{"S":"S"}}}`)
	require.Equal(t, 200, status, text)

	const key = `"Key":{"pk":{"S":"a"}},`

	for _, tt := range []struct{ op, params, want string }{
		{"Scan", `"FilterExpression":"attribute_type(a, b)"`, "Invalid FilterExpression: " + pathAsType},
		{"Scan", `"FilterExpression":"attribute_type(a, #b)","ExpressionAttributeNames":{"#b":"b"}`, "Invalid FilterExpression: " + pathAsType},
		{"Scan", `"FilterExpression":"attribute_type(a, b.c)"`, "Invalid FilterExpression: " + pathAsType},
		{"Scan", `"FilterExpression":"attribute_type(a, b[0])"`, "Invalid FilterExpression: " + pathAsType},
		{"Scan", `"FilterExpression":"attribute_type(a, zz)"`, "Invalid FilterExpression: " + pathAsType},
		{"Scan", `"FilterExpression":"NOT attribute_type(a, b)"`, "Invalid FilterExpression: " + pathAsType},
		{"Scan", `"FilterExpression":"attribute_type(a, b) AND c = :zz"`, "Invalid FilterExpression: " + pathAsType},
		{
			"Scan", `"FilterExpression":"attribute_type(a, a)"`,
			"Invalid FilterExpression: The first operand must be distinct from the remaining operands for this operator or function; operator: attribute_type, first operand: [a]",
		},
		{
			"Scan", `"FilterExpression":"attribute_type(a, :t)","ExpressionAttributeValues":{":t":{"S":"X"}}`,
			"Invalid FilterExpression: Invalid attribute type name found; type: X, valid types: {S,SS,N,NS,B,BS,BOOL,NULL,L,M}",
		},
		{
			"Query", `"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"a"}},"FilterExpression":"attribute_type(a, b)"`,
			"Invalid FilterExpression: " + pathAsType,
		},
		{"DeleteItem", key + `"ConditionExpression":"attribute_type(a, b)"`, "Invalid ConditionExpression: " + pathAsType},
		{"PutItem", `"Item":{"pk":{"S":"a"}},"ConditionExpression":"attribute_type(a, b)"`, "Invalid ConditionExpression: " + pathAsType},
		{
			"UpdateItem", key + `"UpdateExpression":"REMOVE c","ConditionExpression":"attribute_type(a, b)"`,
			"Invalid ConditionExpression: " + pathAsType,
		},

		{"GetItem", key + `"ProjectionExpression":"a, b, a, b"`, "Invalid ProjectionExpression: " + overlap + "path one: [a], path two: [a]"},
		{"GetItem", key + `"ProjectionExpression":"b, a, b, a"`, "Invalid ProjectionExpression: " + overlap + "path one: [b], path two: [b]"},
		{"GetItem", key + `"ProjectionExpression":"a, b, b, a"`, "Invalid ProjectionExpression: " + overlap + "path one: [b], path two: [b]"},
		{"GetItem", key + `"ProjectionExpression":"a.b.c, a.b, a"`, "Invalid ProjectionExpression: " + overlap + "path one: [a, b, c], path two: [a, b]"},
		{"Scan", `"ProjectionExpression":"b, a, b, a"`, "Invalid ProjectionExpression: " + overlap + "path one: [b], path two: [b]"},
		{
			"UpdateItem", key + `"UpdateExpression":"SET b = :w, a = :w, b = :w, a = :w","ExpressionAttributeValues":{":w":{"N":"1"}}`,
			"Invalid UpdateExpression: " + overlap + "path one: [a], path two: [a]",
		},

		{
			"UpdateItem", key + `"UpdateExpression":"SET #zeta = :v, #alpha = :v","ExpressionAttributeValues":{":v":{"N":"1"}}`,
			"Invalid UpdateExpression: " + noName + "#zeta",
		},
		{
			"UpdateItem", key + `"UpdateExpression":"SET #alpha = :v, #zeta = :v","ExpressionAttributeValues":{":v":{"N":"1"}}`,
			"Invalid UpdateExpression: " + noName + "#alpha",
		},
		{"UpdateItem", key + `"UpdateExpression":"SET a = :zeta, b = :alpha"`, "Invalid UpdateExpression: " + noValue + ":zeta"},
		{"UpdateItem", key + `"UpdateExpression":"SET a = :alpha, b = :zeta"`, "Invalid UpdateExpression: " + noValue + ":alpha"},
	} {
		status, text := post(tt.op, `{"TableName":"texts",`+tt.params+`}`)
		require.Equal(t, 400, status, tt.params)
		require.Equal(t, tt.want, text, tt.params)
	}
}
