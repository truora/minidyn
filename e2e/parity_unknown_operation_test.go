package e2e

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/require"
)

// An operation the engine does not implement is answered with UnknownOperationException and HTTP 400
// (#400). CancelBulkOperation is one DynamoDB Local does not implement and minidyn does not emulate
// (see tools/parity-surface/allowlist.txt).
func TestE2E_UnsupportedOperationIsUnknownOperation(t *testing.T) {
	RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		_, err := client.CancelBulkOperation(context.Background(), &dynamodb.CancelBulkOperationInput{
			BulkOperationArn: aws.String("arn:aws:dynamodb:us-east-1:000000000000:bulkoperation/x"),
		})
		require.Error(t, err)

		return normalizeSDKErrorString(err.Error())
	}))
}
