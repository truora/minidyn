package server

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

func TestServerTableOperationsEmulatedFailureOverHTTP(t *testing.T) {
	srv := NewServer()
	ts := httptest.NewServer(srv)

	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	makeBasicTable(t, cli, "pokemons", "pk")
	srv.EmulateFailure(FailureConditionInternalServerError)

	var internal *ddbtypes.InternalServerError

	_, err := cli.ListTables(context.Background(), &dynamodb.ListTablesInput{})
	require.ErrorAs(t, err, &internal)

	_, err = cli.DescribeTable(context.Background(), &dynamodb.DescribeTableInput{TableName: aws.String("pokemons")})
	require.NoError(t, err, "a global failure does not apply to the table calls that name a table")

	srv.EmulateFailure(FailureConditionNone)
	srv.EmulateFailureForTable("pokemons", FailureConditionInternalServerError)

	_, err = cli.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{TableName: aws.String("pokemons")})
	require.ErrorAs(t, err, &internal)

	_, err = cli.ListTables(context.Background(), &dynamodb.ListTablesInput{})
	require.NoError(t, err)
}
