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
	unknownOperationCode    = "UnknownOperationException"
	unknownOperationMessage = "An unknown operation was requested."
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
	require.Equal(t, unknownOperationMessage, apiErr.ErrorMessage())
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
			req, err := http.NewRequest(http.MethodPost, ts.URL, strings.NewReader(`{}`))
			require.NoError(t, err)

			if target != "" {
				req.Header.Set("X-Amz-Target", target)
			}

			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)

			defer resp.Body.Close()

			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)

			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
			require.Equal(t, "application/x-amz-json-1.0", resp.Header.Get("Content-Type"))
			require.JSONEq(t, `{"__type":"UnknownOperationException","message":"An unknown operation was requested."}`, string(body))
		})
	}
}
