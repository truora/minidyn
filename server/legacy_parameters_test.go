package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

const legacyMessage = "minidyn does not support the legacy parameter "

// A parameter that is present and empty is none: DynamoDB reads an empty map or list as absent,
// and so does the decoder here, which cannot tell it from a missing one (#156).
func TestServerLegacyParametersEmptyAreNotRejected(t *testing.T) {
	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	status, body := postRawJSON(t, ts.URL, "CreateTable", `{"TableName":"orders","BillingMode":"PAY_PER_REQUEST",`+
		`"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],`+
		`"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}`)
	require.Equal(t, http.StatusOK, status, body)

	tests := []struct {
		target string
		body   string
	}{
		{"PutItem", `{"TableName":"orders","Item":{"id":{"S":"1"}},"Expected":{}}`},
		{"UpdateItem", `{"TableName":"orders","Key":{"id":{"S":"1"}},"AttributeUpdates":{},"UpdateExpression":"SET a = :a","ExpressionAttributeValues":{":a":{"S":"x"}}}`},
		{"UpdateItem", `{"TableName":"orders","Key":{"id":{"S":"1"}},"Expected":{},"UpdateExpression":"SET a = :a","ExpressionAttributeValues":{":a":{"S":"y"}}}`},
		{"DeleteItem", `{"TableName":"orders","Key":{"id":{"S":"2"}},"Expected":{}}`},
		{"GetItem", `{"TableName":"orders","Key":{"id":{"S":"1"}},"AttributesToGet":[]}`},
		{"Scan", `{"TableName":"orders","ScanFilter":{},"AttributesToGet":[]}`},
		{"Query", `{"TableName":"orders","KeyConditions":{},"KeyConditionExpression":"id = :i","ExpressionAttributeValues":{":i":{"S":"1"}}}`},
		{"BatchGetItem", `{"RequestItems":{"orders":{"Keys":[{"id":{"S":"1"}}],"AttributesToGet":null}}}`},
	}

	for _, tt := range tests {
		t.Run(tt.target, func(t *testing.T) {
			code, answer := postRawJSON(t, ts.URL, tt.target, tt.body)
			require.Equal(t, http.StatusOK, code, answer)
		})
	}

	status, body = postRawJSON(t, ts.URL, "PutItem", `{"TableName":"orders","Item":{"id":{"S":"1"}},"Expected":{"id":{"Exists":false}}}`)
	require.Equal(t, http.StatusBadRequest, status, body)
	require.Contains(t, body, "ValidationException")
	require.Contains(t, body, legacyMessage+"Expected; use ConditionExpression")
}

// A BatchGetItem reports a legacy parameter before ReturnConsumedCapacity, as Local reports the
// mixed-parameter error ahead of everything, and before an emulated failure, which comes after the
// validation of the input (D13).
func TestServerBatchGetItemLegacyParametersComeFirst(t *testing.T) {
	srv := NewServer()
	ts := httptest.NewServer(srv)

	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()
	makeBasicTable(t, cli, "orders", "customer")

	legacy := map[string]ddbtypes.KeysAndAttributes{
		"orders": {
			Keys:            []map[string]ddbtypes.AttributeValue{{"customer": &ddbtypes.AttributeValueMemberS{Value: "alice"}}},
			AttributesToGet: []string{"note"},
		},
	}

	t.Run("an invalid ReturnConsumedCapacity", func(t *testing.T) {
		_, err := cli.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: legacy, ReturnConsumedCapacity: "FOO"})
		require.ErrorContains(t, err, legacyMessage+"AttributesToGet")
	})

	t.Run("an emulated failure", func(t *testing.T) {
		srv.EmulateFailure(FailureConditionInternalServerError)
		defer srv.EmulateFailure(FailureConditionNone)

		_, err := cli.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: legacy})
		require.ErrorContains(t, err, legacyMessage+"AttributesToGet")
	})
}
