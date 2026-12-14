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
