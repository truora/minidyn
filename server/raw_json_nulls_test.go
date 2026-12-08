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

// rawErrorCall posts body to the server as the operation and returns the status and the error message.
func rawErrorCall(t *testing.T, url, operation, body string) (int, string) {
	t.Helper()

	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	require.NoError(t, err)

	req.Header.Set("X-Amz-Target", "DynamoDB_20120810."+operation)
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	var parsed map[string]any

	require.NoError(t, json.Unmarshal(raw, &parsed), string(raw))

	msg, _ := parsed["message"].(string)
	if msg == "" {
		msg, _ = parsed["Message"].(string)
	}

	head, _, _ := strings.Cut(msg, " | ")

	return resp.StatusCode, head
}

// Raw JSON can send what the SDK cannot: a null or empty member. DynamoDB Local tells them apart
// from a member left out, so the server does too (#417).
func TestServerRawJSONNullsAndEmptyMembers(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	const (
		attrs  = `[{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}]`
		idKey  = `[{"AttributeName":"id","KeyType":"HASH"}]`
		gsiTpl = `,"GlobalSecondaryIndexes":[{"IndexName":"gsi417","KeySchema":%s,"Projection":%s}]`
	)

	create := func(keys, rest string) string {
		return `{"TableName":"raw417","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":` + attrs +
			`,"KeySchema":` + keys + rest + `}`
	}

	gsiOf := func(keys, projection string) string {
		out := strings.Replace(gsiTpl, "%s", keys, 1)

		return strings.Replace(out, "%s", projection, 1)
	}

	const (
		noAttrName = "Attribute name must be specified."
		nameSize   = "Names of key attributes and attributes projected into an index must be between 1 and 255 characters, inclusive"
		notHashOr  = "One or more keys is not specified as being hash or range."
		noHash     = "No Hash Key specified in schema.  All Dynamo DB tables must have exactly one hash key"
		nullName   = "Value null at 'tableName' failed to satisfy constraint: Member must not be null"
	)

	tests := []struct {
		name, operation, body, want string
	}{
		{
			"CreateTable null name is an invalid name", "CreateTable", `{"TableName":null}`,
			"Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'",
		},
		{"DescribeTable null name", "DescribeTable", `{"TableName":null}`, nullName},
		{"DeleteTable null name", "DeleteTable", `{"TableName":null}`, nullName},
		{"UpdateTable null name", "UpdateTable", `{"TableName":null}`, nullName},
		{"GetItem null name", "GetItem", `{"TableName":null}`, nullName},
		{"PutItem null name", "PutItem", `{"TableName":null}`, nullName},
		{"Query null name", "Query", `{"TableName":null}`, nullName},
		{"Scan null name", "Scan", `{"TableName":null}`, nullName},
		{
			"empty name is still invalid", "DescribeTable", `{"TableName":""}`,
			"Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'",
		},
		{"key without KeyType", "CreateTable", create(`[{"AttributeName":"id"}]`, ``), notHashOr},
		{"empty KeyType", "CreateTable", create(`[{"AttributeName":"id","KeyType":""}]`, ``), noHash},
		{"key without AttributeName", "CreateTable", create(`[{"KeyType":"HASH"}]`, ``), noAttrName},
		{
			"empty AttributeName", "CreateTable", create(`[{"AttributeName":"","KeyType":"HASH"}]`, ``),
			"Hash Key not specified in Attribute Definitions.  Type unknown.",
		},
		{
			"empty AttributeName in a GSI key", "CreateTable",
			create(idKey, gsiOf(`[{"AttributeName":"","KeyType":"HASH"}]`, `{"ProjectionType":"ALL"}`)),
			"Attribute  is not defined in AttributeDefinitions",
		},
		{
			"null NonKeyAttributes entry", "CreateTable",
			create(idKey, gsiOf(`[{"AttributeName":"g","KeyType":"HASH"}]`, `{"ProjectionType":"INCLUDE","NonKeyAttributes":[null]}`)),
			noAttrName,
		},
		{
			"empty NonKeyAttributes entry", "CreateTable",
			create(idKey, gsiOf(`[{"AttributeName":"g","KeyType":"HASH"}]`, `{"ProjectionType":"INCLUDE","NonKeyAttributes":[""]}`)),
			nameSize,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status, msg := rawErrorCall(t, ts.URL, tt.operation, tt.body)
			require.Equal(t, http.StatusBadRequest, status)
			require.Equal(t, tt.want, msg)
		})
	}

	t.Run("UpdateTable null NonKeyAttributes entry", func(t *testing.T) {
		status, msg := rawErrorCall(t, ts.URL, "CreateTable", `{"TableName":"raw417","BillingMode":"PAY_PER_REQUEST",`+
			`"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":`+idKey+`}`)
		require.Equal(t, http.StatusOK, status, msg)

		body := `{"TableName":"raw417","AttributeDefinitions":` + attrs +
			`,"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"gsi417","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],` +
			`"Projection":{"ProjectionType":"INCLUDE","NonKeyAttributes":[null]}}}]}`

		status, msg = rawErrorCall(t, ts.URL, "UpdateTable", body)
		require.Equal(t, http.StatusBadRequest, status)
		require.Equal(t, noAttrName, msg)
	})
}
