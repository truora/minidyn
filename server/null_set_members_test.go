package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A JSON null member of a String, Number or Binary Set can only come from raw JSON: the aws-v2
// client cannot send one. Every write rejects it with a ValidationException (#281). Local words
// the SS one and the NS one (a member that is not a number); it answers an InternalFailure to
// the BS one, for which minidyn picks a ValidationException.

const (
	nullSetTable   = `"TableName":"numbers"`
	nullSetKey     = `"pk":{"S":"a"},"sk":{"N":"1"}`
	nullSetEAVText = "ExpressionAttributeValues contains invalid value: "
)

var nullSetMemberCases = []struct {
	kind string
	set  string
	msg  string
}{
	{"SS", `{"SS":[null]}`, "One or more parameter values were invalid: An string set may not have a null string as a member"},
	{"SS after a member", `{"SS":["a",null]}`, "One or more parameter values were invalid: An string set may not have a null string as a member"},
	{"NS", `{"NS":[null]}`, "One or more parameter values were invalid: Numeric sets may not contain null"},
	{"NS after a member", `{"NS":["1",null]}`, "One or more parameter values were invalid: Numeric sets may not contain null"},
	{"BS", `{"BS":[null]}`, "One or more parameter values were invalid: Binary sets may not contain null or empty values"},
	{"BS after a member", `{"BS":["YQ==",null]}`, "One or more parameter values were invalid: Binary sets may not contain null or empty values"},
}

func requireRawValidationError(t *testing.T, url, target, body, msg string) {
	t.Helper()

	status, resp := postRawJSON(t, url, target, body)

	require.Equal(t, http.StatusBadRequest, status, resp)
	require.Contains(t, resp, "ValidationException")
	require.Contains(t, resp, msg)
}

func nullSetServer(t *testing.T) string {
	t.Helper()

	ts := httptest.NewServer(NewServer())
	t.Cleanup(ts.Close)

	status, body := postRawJSON(t, ts.URL, "CreateTable", `{`+nullSetTable+`,"BillingMode":"PAY_PER_REQUEST",`+
		`"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"N"}],`+
		`"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]}`)
	require.Equal(t, http.StatusOK, status, body)

	return ts.URL
}

func TestNullSetMembersAreRejectedOnEveryWrite(t *testing.T) {
	for _, tc := range nullSetMemberCases {
		t.Run(tc.kind, func(t *testing.T) {
			url := nullSetServer(t)
			eav := nullSetEAVText + tc.msg + " for key :v"

			shapes := map[string]string{
				"top level": tc.set,
				"list":      `{"L":[` + tc.set + `]}`,
				"map":       `{"M":{"a":` + tc.set + `}}`,
				"deep":      `{"L":[{"M":{"a":{"L":[` + tc.set + `]}}}]}`,
			}

			for _, av := range shapes {
				item := `{` + nullSetKey + `,"x":` + av + `}`
				vals := `"ExpressionAttributeValues":{":v":` + av + `}`

				requireRawValidationError(t, url, "PutItem", `{`+nullSetTable+`,"Item":`+item+`}`, tc.msg)
				requireRawValidationError(t, url, "BatchWriteItem", `{"RequestItems":{"numbers":[{"PutRequest":{"Item":`+item+`}}]}}`, tc.msg)
				requireRawValidationError(t, url, "TransactWriteItems", `{"TransactItems":[{"Put":{`+nullSetTable+`,"Item":`+item+`}}]}`, tc.msg)

				for _, expr := range []string{"SET x = :v", "ADD x :v", "DELETE x :v"} {
					requireRawValidationError(t, url, "UpdateItem",
						`{`+nullSetTable+`,"Key":{`+nullSetKey+`},"UpdateExpression":"`+expr+`",`+vals+`}`, eav)
				}
			}

			vals := `"ExpressionAttributeValues":{":v":` + tc.set + `}`
			cond := `"ConditionExpression":"x = :v"`

			requireRawValidationError(t, url, "PutItem", `{`+nullSetTable+`,"Item":{`+nullSetKey+`},`+cond+`,`+vals+`}`, eav)
			requireRawValidationError(t, url, "DeleteItem", `{`+nullSetTable+`,"Key":{`+nullSetKey+`},`+cond+`,`+vals+`}`, eav)
			requireRawValidationError(t, url, "UpdateItem",
				`{`+nullSetTable+`,"Key":{`+nullSetKey+`},"UpdateExpression":"SET y = :w",`+cond+`,"ExpressionAttributeValues":{":v":`+tc.set+`,":w":{"N":"1"}}}`, eav)
			requireRawValidationError(t, url, "TransactWriteItems",
				`{"TransactItems":[{"ConditionCheck":{`+nullSetTable+`,"Key":{`+nullSetKey+`},`+cond+`,`+vals+`}}]}`, eav)
			requireRawValidationError(t, url, "Scan", `{`+nullSetTable+`,"FilterExpression":"x = :v",`+vals+`}`, eav)
			requireRawValidationError(t, url, "Query",
				`{`+nullSetTable+`,"KeyConditionExpression":"pk = :p","FilterExpression":"x = :v",`+
					`"ExpressionAttributeValues":{":p":{"S":"a"},":v":`+tc.set+`}}`, eav)

			status, body := postRawJSON(t, url, "Scan", `{`+nullSetTable+`}`)
			require.Equal(t, http.StatusOK, status, body)
			require.True(t, strings.Contains(body, `"Count":0`), "nothing was written: "+body)
		})
	}
}

// Local checks the members of a request in order, with the checks of the sets of a value among
// them; a null Binary Set member is found first (see types.ValidateItemAttributeValue).
func TestNullSetMembersOrder(t *testing.T) {
	url := nullSetServer(t)

	const (
		nullSS = "One or more parameter values were invalid: An string set may not have a null string as a member"
		nullNS = "One or more parameter values were invalid: Numeric sets may not contain null"
		nullBS = "One or more parameter values were invalid: Binary sets may not contain null or empty values"
		empty  = "An string set  may not be empty"
		dup    = "contains duplicates"
	)

	tests := []struct {
		name string
		list string
		want string
	}{
		{"null SS then empty SS", `{"SS":[null]},{"SS":[]}`, nullSS},
		{"empty SS then null SS", `{"SS":[]},{"SS":[null]}`, empty},
		{"null SS then bad number", `{"SS":[null]},{"N":"abc"}`, nullSS},
		{"bad number then null SS", `{"N":"abc"},{"SS":[null]}`, "The parameter cannot be converted to a numeric value: abc"},
		{"duplicate SS then null SS", `{"SS":["a","a"]},{"SS":[null]}`, dup},
		{"null SS then duplicate SS", `{"SS":[null]},{"SS":["a","a"]}`, nullSS},
		{"SS two nulls", `{"SS":[null,null]}`, dup},
		{"SS empty member and null", `{"SS":["",null]}`, nullSS},
		{"NS duplicate then null", `{"NS":["1","1",null]}`, dup},
		{"NS null then duplicate", `{"NS":[null,"1","1"]}`, nullNS},
		{"null NS then null SS", `{"NS":[null]},{"SS":[null]}`, nullNS},
		{"bad number then null BS", `{"N":"abc"},{"BS":[null]}`, nullBS},
		{"empty SS then null BS", `{"SS":[]},{"BS":[null]}`, nullBS},
		{"duplicate SS then null BS", `{"SS":["a","a"]},{"BS":[null]}`, nullBS},
		{"null SS then null BS", `{"SS":[null]},{"BS":[null]}`, nullBS},
		{"BS empty member and null", `{"BS":["",null]}`, nullBS},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			item := `{` + nullSetKey + `,"x":{"L":[` + tt.list + `]}}`

			requireRawValidationError(t, url, "PutItem", `{`+nullSetTable+`,"Item":`+item+`}`, tt.want)
		})
	}
}

// A BS member that is empty is stored; only a null one is rejected.
func TestEmptyBinarySetMemberIsAccepted(t *testing.T) {
	url := nullSetServer(t)

	status, body := postRawJSON(t, url, "PutItem", `{`+nullSetTable+`,"Item":{`+nullSetKey+`,"x":{"BS":["",null]}}}`)
	require.Equal(t, http.StatusBadRequest, status, body)

	status, body = postRawJSON(t, url, "PutItem", `{`+nullSetTable+`,"Item":{`+nullSetKey+`,"x":{"BS":[""]}}}`)
	require.Equal(t, http.StatusOK, status, body)
}

// A key of a BatchGetItem is checked as a whole first: its null BS member comes before the
// number of another attribute, as it does in every other operation.
func TestBatchGetItemKeyNullBinarySetBeforeNumber(t *testing.T) {
	url := nullSetServer(t)

	requireRawValidationError(t, url, "BatchGetItem",
		`{"RequestItems":{"numbers":{"Keys":[{"pk":{"N":"abc"},"sk":{"BS":[null]}}]}}}`,
		"One or more parameter values were invalid: Binary sets may not contain null or empty values")
}
