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

// postRead sends a raw request to a server with the items a/1 to a/4 in table ints, and describes
// the answer: Count and whether there is a LastEvaluatedKey, or the error.
func postRead(t *testing.T, url, op, body string) string {
	t.Helper()

	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("X-Amz-Target", targetPrefix+"."+op)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	defer func() { require.NoError(t, resp.Body.Close()) }()

	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	var out struct {
		Type             string `json:"__type"`
		Message          string `json:"message"`
		Count            int
		TableNames       []string
		LastEvaluatedKey map[string]any
	}

	require.NoError(t, json.Unmarshal(raw, &out), string(raw))

	switch {
	case resp.StatusCode != http.StatusOK:
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)

		return out.Type + ": " + out.Message
	case op == "ListTables":
		return strings.Join(out.TableNames, ",")
	case out.LastEvaluatedKey != nil:
		return string(rune('0'+out.Count)) + " more"
	default:
		return string(rune('0' + out.Count))
	}
}

// An integer parameter of a read that is not a JSON integer is read as real DynamoDB does (#466,
// record R4IntegerValues): a number loses its fraction and is held to 32 bits, and any other
// value is a SerializationException, ahead of every other check.
func TestReadIntegerValues(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	postRead(t, ts.URL, "CreateTable", `{"TableName":"ints","BillingMode":"PAY_PER_REQUEST",
		"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}],
		"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]}`)

	for _, sk := range []string{"1", "2", "3", "4"} {
		postRead(t, ts.URL, "PutItem", `{"TableName":"ints","Item":{"pk":{"S":"a"},"sk":{"S":"`+sk+`"}}}`)
	}

	const (
		text   = "SerializationException: STRING_VALUE cannot be converted to Integer"
		tooLow = "ValidationException: Limit must be greater than or equal to 1"
	)

	for value, want := range map[string]string{
		"2": "2 more", "2.0": "2 more", "1.5": "1 more", "1.999": "1 more", "2e0": "2 more", "15e-1": "1 more",
		"0.5": tooLow + " | limit: 0", "-0.5": tooLow + " | limit: 0", "-1.5": tooLow + " | limit: -1",
		"null": "4", "2147483647": "4", "2147483648": "4", "2147483648.5": "4", "4294967296": "4", "4294967297": "4",
		"9223372036854775808": "4", "18446744073709551617": "4", "1E400": "4",
		"-2147483649": tooLow + " | limit: -2147483648", "-4294967295": tooLow + " | limit: -2147483648", "-1E400": tooLow + " | limit: -2147483648",
		`"2"`: text + ` | value: "2"`, `"x"`: text + ` | value: "x"`, `""`: text + ` | value: ""`,
		"true":  "SerializationException: TRUE_VALUE cannot be converted to Integer | value: true",
		"false": "SerializationException: FALSE_VALUE cannot be converted to Integer | value: false",
		"[1]":   "SerializationException:  | value: [1]",
		"{}":    "SerializationException: Start of structure or map found where not expected | value: {}",
	} {
		require.Equal(t, want, postRead(t, ts.URL, "Query",
			`{"TableName":"ints","KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"a"}},"Limit":`+value+`}`), "Query Limit %s", value)
		require.Equal(t, want, postRead(t, ts.URL, "Scan", `{"TableName":"ints","Limit":`+value+`}`), "Scan Limit %s", value)
	}

	for _, tc := range []struct{ op, body, want string }{
		{"ListTables", `{"Limit":1.5}`, "ints"},
		{"ListTables", `{"Limit":"2"}`, text + ` | value: "2"`},
		{"ListTables", `{"Limit":4294967297}`, "ValidationException: Limit in ListTables must be <= 100 | limit: 2147483647"},
		{"Scan", `{"TableName":"ints","Segment":0.5,"TotalSegments":1.5}`, "4"},
		{"Scan", `{"TableName":"ints","Segment":"0","TotalSegments":1}`, text + ` | value: "0"`},
		{"Scan", `{"TableName":"ints","Segment":0,"TotalSegments":true}`, "SerializationException: TRUE_VALUE cannot be converted to Integer | value: true"},

		// Ahead of the other checks, and the first one sent wins.
		{"Scan", `{"Limit":"2"}`, text + ` | value: "2"`},
		{"Scan", `{"TableName":"missing","Limit":"2"}`, text + ` | value: "2"`},
		{"Scan", `{"TableName":"ints","FilterExpression":"((","Limit":"2"}`, text + ` | value: "2"`},
		{"Scan", `{"TableName":"ints","Limit":"2","Segment":[],"TotalSegments":1}`, text + ` | value: "2"`},
		{"Scan", `{"TableName":"ints","Segment":[],"TotalSegments":1,"Limit":"2"}`, "SerializationException:  | value: []"},

		// The rest of the request is still read, and a long value is not repeated whole.
		{"Scan", `{"TableName":"ints","Limit":2,"FilterExpression":"sk = :s","ExpressionAttributeValues":{":s":{"S":"2"}}}`, "1 more"},
		{"Scan", `{"TableName":"ints","Limit":"` + strings.Repeat("9", 100) + `"}`, text + ` | value: "` + strings.Repeat("9", 39) + "..."},
	} {
		require.Equal(t, tc.want, postRead(t, ts.URL, tc.op, tc.body), "%s %s", tc.op, tc.body)
	}
}
