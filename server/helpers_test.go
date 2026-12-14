package server

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

func requireServerAPIError(t *testing.T, err error, code, message string) {
	t.Helper()

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, code, apiErr.ErrorCode())
	require.Equal(t, message, apiErr.ErrorMessage())
}

func newSegmentTestClient(t *testing.T) *dynamodb.Client {
	t.Helper()

	ts := httptest.NewServer(NewServer())
	t.Cleanup(ts.Close)

	cli := newTestDynamoClient(t, ts.URL)

	_, err := cli.CreateTable(context.Background(), &dynamodb.CreateTableInput{
		TableName:            aws.String("orders"),
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("customer"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("customer"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		BillingMode:          ddbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)

	return cli
}

// requireAPIErrorStarting is requireServerAPIError for an answer that goes on with minidyn's own detail,
// after " | " (D4).
func requireAPIErrorStarting(t *testing.T, err error, code, message string) {
	t.Helper()

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, code, apiErr.ErrorCode())
	require.True(t, apiErr.ErrorMessage() == message || strings.HasPrefix(apiErr.ErrorMessage(), message+" | "),
		"want %q, optionally followed by \" | \" and a detail; got %q", message, apiErr.ErrorMessage())
}

// allocStr is a string AttributeValue. It lives here, with no build tag, because tests built under
// TinyGo's tag use it too, not only the allocation tests.
func allocStr(v string) *AttributeValue { return &AttributeValue{S: aws.String(v)} }

func idKey(id string) map[string]*AttributeValue {
	return map[string]*AttributeValue{"id": {S: aws.String(id)}}
}

func idTable(t *testing.T, c *Client, name string) {
	t.Helper()

	require.NoError(t, createIDTable(c, name))
}

func createIDTable(c *Client, name string) error {
	_, err := c.CreateTable(context.Background(), &CreateTableInput{
		TableName:   aws.String(name),
		KeySchema:   []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
		BillingMode: ddbtypes.BillingModePayPerRequest,
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
	})

	return err
}
