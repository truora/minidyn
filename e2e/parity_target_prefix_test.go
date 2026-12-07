package e2e

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// rawTargetAnswer posts an empty body with the given X-Amz-Target, as the SDK never does with a wrong
// one, and returns the status, the error code (without its namespace) and the message of the answer,
// plus whether it carries an x-amzn-RequestId.
func rawTargetAnswer(t *testing.T, endpoint, target string, wantNamespace bool) (status int, code, message string, hasID bool) {
	t.Helper()

	req, err := http.NewRequest(http.MethodPost, endpoint, strings.NewReader(`{}`))
	require.NoError(t, err)

	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=a/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=x")

	if target != "" {
		req.Header.Set("X-Amz-Target", target)
	}

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	var parsed map[string]any

	require.NoError(t, json.Unmarshal(body, &parsed))

	typ, _ := parsed["__type"].(string)
	// Local namespaces the code; minidyn writes it bare.
	require.Equal(t, wantNamespace, strings.HasPrefix(typ, "com.amazonaws.dynamodb.v20120810#"), typ)

	if i := strings.LastIndexByte(typ, '#'); i >= 0 {
		typ = typ[i+1:]
	}

	msg, ok := parsed["Message"].(string)
	if !ok {
		msg, _ = parsed["message"].(string)
	}

	return resp.StatusCode, typ, msg, resp.Header.Get("x-amzn-RequestId") != ""
}

// A target that is not a known DynamoDB_20120810.<Operation> is answered by minidyn with 400
// UnknownOperationException, as the AWS Common Errors page documents (#408). DynamoDB Local differs
// and each engine's own answer is asserted: a wrong service prefix or version is a 400
// InvalidAction (the old version with "DynamoDB Local does not support v1 API."), and a target
// with no dot, an empty one or one with nothing after the dot is a 500 InternalFailure. minidyn
// adds a reason detail for any other DynamoDB_ prefix, such as an old version (D4). Every answer carries an x-amzn-RequestId. Verification
// against real DynamoDB is tracked in #224.
func TestE2E_TargetPrefix(t *testing.T) {
	const (
		unknown = "An unknown operation was requested."
		version = unknown + " | reason: minidyn serves only DynamoDB_20120810"
		invalid = "The action or operation requested is invalid. Verify that the action is typed correctly."
		v1      = "DynamoDB Local does not support v1 API."
		failure = "The request processing has failed because of an unknown error, exception or failure."
	)

	tests := []struct {
		target, minidynMsg  string
		localStatus         int
		localCode, localMsg string
	}{
		{"Foo_2012.ListTables", unknown, 400, "InvalidAction", invalid},
		{".ListTables", unknown, 400, "InvalidAction", invalid},
		{"dynamodb_20120810.ListTables", unknown, 400, "InvalidAction", invalid},
		{"a.b.ListTables", unknown, 400, "InvalidAction", invalid},
		{"DynamoDB_20111205.ListTables", version, 400, "InvalidAction", v1},
		{"DynamoDB_20120810.Nope", unknown, 400, "UnknownOperationException", unknown},
		{"DynamoDB_20120810.listtables", unknown, 400, "UnknownOperationException", unknown},
		{"", unknown, 500, "InternalFailure", failure},
		{"garbage", unknown, 500, "InternalFailure", failure},
		{"DynamoDB_20120810.", unknown, 500, "InternalFailure", failure},
	}

	for _, tt := range tests {
		t.Run(tt.target, func(t *testing.T) {
			status, code, msg, hasID := rawTargetAnswer(t, setupMinidynEndpoint(t), tt.target, false)
			require.Equal(t, 400, status)
			require.Equal(t, "UnknownOperationException", code)
			require.Equal(t, tt.minidynMsg, msg)
			require.True(t, hasID)

			status, code, msg, hasID = rawTargetAnswer(t, sharedDynamoDBLocalEndpoint(t), tt.target, true)
			require.Equal(t, tt.localStatus, status)
			require.Equal(t, tt.localCode, code)
			require.Equal(t, tt.localMsg, msg)
			require.True(t, hasID)
		})
	}
}
