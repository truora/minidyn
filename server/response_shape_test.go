package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const noAttributeName = "Attribute name must be specified."

func TestUnsetFieldsOmittedMarshalError(t *testing.T) {
	_, err := json.Marshal(unsetFieldsOmitted{make(chan int)})
	require.Error(t, err)
}

func TestDescribeTableJSONNil(t *testing.T) {
	require.Nil(t, describeTableJSON(nil))
}

// The boundary of what a response leaves out: a null and an empty string are unset, and everything
// else is a value, however empty it looks. Asserted as bytes, field by field, at every depth.
func TestUnsetFieldsOmittedDropsOnlyNullsAndEmptyStrings(t *testing.T) {
	tests := []struct {
		name string
		in   any
		want string
	}{
		{"a null", map[string]any{"a": nil, "b": "x"}, `{"b":"x"}`},
		{"an empty string", map[string]any{"a": "", "b": "x"}, `{"b":"x"}`},
		{"a string of one blank", map[string]any{"a": " "}, `{"a":" "}`},
		{"a string that starts with a quote", map[string]any{"a": `""`}, `{"a":"\"\""}`},
		{"a zero and a false", map[string]any{"a": 0, "b": false}, `{"a":0,"b":false}`},
		{"an empty list and an empty map", map[string]any{"a": []any{}, "b": map[string]any{}}, `{"a":[],"b":{}}`},
		{"a null in a map in a list", map[string]any{"a": []any{map[string]any{"x": nil, "y": "", "z": "keep"}}}, `{"a":[{"z":"keep"}]}`},
		{"a null in a list is kept", map[string]any{"a": []any{nil, "x"}}, `{"a":[null,"x"]}`},
		{"a number with many digits is not rounded", map[string]any{"a": json.Number("12345678901234567890.123")}, `{"a":12345678901234567890.123}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := json.Marshal(unsetFieldsOmitted{tt.in})
			require.NoError(t, err)
			require.Equal(t, tt.want, string(got))
		})
	}
}

func TestUnsetFieldsOmittedKeepsSetValues(t *testing.T) {
	out, err := json.Marshal(unsetFieldsOmitted{map[string]any{
		"zero":  0,
		"no":    false,
		"gone":  nil,
		"blank": "",
		"list":  []any{map[string]any{"keep": "x", "drop": nil}},
	}})
	require.NoError(t, err)
	require.JSONEq(t, `{"zero":0,"no":false,"list":[{"keep":"x"}]}`, string(out))
}

// A null entry can only come from raw JSON.
func TestServerRejectsNullAttributeDefinition(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	body := `{"TableName":"tbl","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[null],` +
		`"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}`

	req, err := http.NewRequest(http.MethodPost, ts.URL, bytes.NewReader([]byte(body)))
	require.NoError(t, err)

	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.CreateTable")
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.True(t, strings.Contains(string(raw), noAttributeName), string(raw))
}

func TestServerTableDescriptionOmitsUnsetFields(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	makeBasicTable(t, cli, "pokemons", "id")

	req, err := http.NewRequest(http.MethodPost, ts.URL, strings.NewReader(`{"TableName":"pokemons"}`))
	require.NoError(t, err)

	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.DescribeTable")
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.NotContains(t, string(body), "null")
	require.Contains(t, string(body), `"TableStatus":"ACTIVE"`)
}
