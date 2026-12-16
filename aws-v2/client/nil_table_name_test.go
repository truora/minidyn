package client

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// noNetwork fails the test when the SDK client reaches the wire: its validation runs before.
type noNetwork struct{ t *testing.T }

func (n noNetwork) Do(*http.Request) (*http.Response, error) {
	n.t.Helper()
	n.t.Fatal("the SDK client sent a request")

	return nil, errors.New("unreachable")
}

// TestNilTableNameIsAClientSideValidationError: the real SDK client never sends a request without
// a TableName; its validator answers a *smithy.OperationError that wraps a smithy.InvalidParamsError
// (#508). The client does the same, and the test compares it with a real SDK client, which stops
// before the network, for every operation whose input requires a TableName.
func TestNilTableNameIsAClientSideValidationError(t *testing.T) {
	ctx := context.Background()
	empty := map[string]dynamodbtypes.AttributeValue{}

	real := dynamodb.New(dynamodb.Options{
		Region:      "us-east-1",
		Credentials: aws.AnonymousCredentials{},
		HTTPClient:  noNetwork{t},
	})
	fake := NewClient()

	// Every other required member is set, so the only missing one is the TableName.
	calls := []struct {
		op   string
		call func(c FakeClient) error
	}{
		{"CreateTable", func(c FakeClient) error {
			_, err := c.CreateTable(ctx, &dynamodb.CreateTableInput{
				AttributeDefinitions: []dynamodbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: dynamodbtypes.ScalarAttributeTypeS}},
				KeySchema:            []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: dynamodbtypes.KeyTypeHash}},
			})

			return err
		}},
		{"UpdateTable", func(c FakeClient) error { _, err := c.UpdateTable(ctx, &dynamodb.UpdateTableInput{}); return err }},
		{"DescribeTable", func(c FakeClient) error { _, err := c.DescribeTable(ctx, &dynamodb.DescribeTableInput{}); return err }},
		{"DeleteTable", func(c FakeClient) error { _, err := c.DeleteTable(ctx, &dynamodb.DeleteTableInput{}); return err }},
		{"PutItem", func(c FakeClient) error { _, err := c.PutItem(ctx, &dynamodb.PutItemInput{Item: empty}); return err }},
		{"GetItem", func(c FakeClient) error { _, err := c.GetItem(ctx, &dynamodb.GetItemInput{Key: empty}); return err }},
		{"UpdateItem", func(c FakeClient) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{Key: empty})
			return err
		}},
		{"DeleteItem", func(c FakeClient) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{Key: empty})
			return err
		}},
		{"Query", func(c FakeClient) error { _, err := c.Query(ctx, &dynamodb.QueryInput{}); return err }},
		{"Scan", func(c FakeClient) error { _, err := c.Scan(ctx, &dynamodb.ScanInput{}); return err }},
	}

	for _, tc := range calls {
		t.Run(tc.op, func(t *testing.T) {
			want := tc.call(real)
			got := tc.call(fake)

			require.Error(t, want)
			require.Error(t, got)

			var opErr *smithy.OperationError

			require.ErrorAs(t, got, &opErr)
			require.Equal(t, "DynamoDB", opErr.ServiceID)
			require.Equal(t, tc.op, opErr.OperationName)

			var invalid smithy.InvalidParamsError

			require.ErrorAs(t, got, &invalid)
			require.Contains(t, invalid.Error(), "missing required field, "+tc.op+"Input.TableName")

			require.Equal(t, want.Error(), got.Error())
		})
	}
}

// A request with a TableName is not affected.
func TestNilTableNameCheckLeavesNamedTablesAlone(t *testing.T) {
	_, err := pokemonsClient(t).DescribeTable(context.Background(), &dynamodb.DescribeTableInput{TableName: aws.String("pokemons")})
	require.NoError(t, err)
}
