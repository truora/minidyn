package server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

const (
	unknownOperationCode = "UnknownOperationException"
	// real DynamoDB sends no message (#472).
	unknownOperationMessage = ""
)

// An operation minidyn does not implement is answered as DynamoDB answers an unknown one (#400):
// the SDK decodes a typed error, not a response it cannot read.
func TestServerUnsupportedOperationIsUnknownOperationException(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)

	_, err := cli.CancelBulkOperation(context.Background(), &dynamodb.CancelBulkOperationInput{
		BulkOperationArn: aws.String("arn:aws:dynamodb:us-east-1:000000000000:bulkoperation/x"),
	})
	require.Error(t, err)

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, unknownOperationCode, apiErr.ErrorCode())
	// the SDK words an answer with no message so
	require.Equal(t, "UnknownError", apiErr.ErrorMessage())
	require.Contains(t, err.Error(), "StatusCode: 400")
}

// The raw answer, for an unknown target, a target with no operation and no target at all: HTTP 400,
// the DynamoDB JSON content type and the same body.
func TestServerUnknownOperationWire(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	for name, target := range map[string]string{
		"unknown": "DynamoDB_20120810.DropEverything",
		"garbage": "garbage",
		"empty":   "",
	} {
		t.Run(name, func(t *testing.T) {
			resp, body := postTarget(t, ts.URL, target)

			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
			require.Equal(t, "application/x-amz-json-1.0", resp.Header.Get("Content-Type"))
			require.JSONEq(t, `{"__type":"UnknownOperationException","message":""}`, body)
		})
	}
}

func postTarget(t *testing.T, url, target string) (*http.Response, string) {
	t.Helper()

	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(`{}`))
	require.NoError(t, err)

	if target != "" {
		req.Header.Set("X-Amz-Target", target)
	}

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp, string(body)
}

// A target whose service prefix is not DynamoDB_20120810 is an unknown operation (#408), whatever
// the operation after the last dot is. Any other DynamoDB_ prefix (for example an old version) adds a
// minidyn-only detail.
func TestServerWrongTargetPrefixIsUnknownOperation(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	const versionDetail = unknownOperationMessage + " | reason: minidyn serves only DynamoDB_20120810"

	for target, message := range map[string]string{
		"Foo_2012.ListTables":                 unknownOperationMessage,
		"a.b.ListTables":                      unknownOperationMessage,
		".ListTables":                         unknownOperationMessage,
		"dynamodb_20120810.ListTables":        unknownOperationMessage,
		"DynamoDBStreams_20120810.ListTables": unknownOperationMessage,
		"DynamoDB_20111205.ListTables":        versionDetail,
		"DynamoDB_20120810x.ListTables":       versionDetail,
	} {
		t.Run(target, func(t *testing.T) {
			resp, body := postTarget(t, ts.URL, target)

			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
			require.Equal(t, "application/x-amz-json-1.0", resp.Header.Get("Content-Type"))
			require.JSONEq(t, `{"__type":"UnknownOperationException","message":"`+message+`"}`, body)
		})
	}
}

// A request is answered with a fresh x-amzn-RequestId, on success and on every kind of error (#408).
func TestServerSendsRequestID(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	seen := map[string]bool{}

	for _, target := range []string{
		"DynamoDB_20120810.ListTables",
		"DynamoDB_20120810.DescribeTable",
		"DynamoDB_20120810.Nope",
		"Foo_2012.ListTables",
		"garbage",
		"",
	} {
		resp, _ := postTarget(t, ts.URL, target)
		id := resp.Header.Get("x-amzn-RequestId")

		require.Regexp(t, `^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`, id, target)
		require.False(t, seen[id], "request id repeated")

		seen[id] = true
	}

	resp, err := http.Get(ts.URL)
	require.NoError(t, err)

	defer resp.Body.Close()

	require.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
	require.NotEmpty(t, resp.Header.Get("x-amzn-RequestId"))
}
