package server

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The knobs of the Server, through the SDK client of a running server. The engine tests hold what
// each knob does to the tables; these cases hold that the Server hands each knob its arguments, with
// absolute answers.

func putID(t *testing.T, cli *dynamodb.Client, table, id string) {
	t.Helper()

	_, err := cli.PutItem(context.Background(), &dynamodb.PutItemInput{
		TableName: aws.String(table), Item: map[string]ddbtypes.AttributeValue{"id": avS(id)},
	})
	require.NoError(t, err)
}

func countItems(t *testing.T, cli *dynamodb.Client, table string) int {
	t.Helper()

	out, err := cli.Scan(context.Background(), &dynamodb.ScanInput{TableName: aws.String(table)})
	require.NoError(t, err)

	return int(out.Count)
}

func TestTheServerClearsOneTableAllTablesAndResets(t *testing.T) {
	srv := NewServer()
	ts := httptest.NewServer(srv)

	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()

	makeBasicTable(t, cli, "alpha", "id")
	makeBasicTable(t, cli, "beta", "id")

	for _, table := range []string{"alpha", "beta"} {
		putID(t, cli, table, "1")
		putID(t, cli, table, "2")
	}

	require.NoError(t, srv.ClearTable("alpha"))
	require.Equal(t, 0, countItems(t, cli, "alpha"))
	require.Equal(t, 2, countItems(t, cli, "beta"), "ClearTable leaves the other tables alone")
	require.ErrorContains(t, srv.ClearTable("ghost"), "Cannot do operations on a non-existent table")

	putID(t, cli, "alpha", "3")
	require.NoError(t, srv.ClearAllTables())
	require.Equal(t, 0, countItems(t, cli, "alpha"))
	require.Equal(t, 0, countItems(t, cli, "beta"))

	listed, err := cli.ListTables(ctx, &dynamodb.ListTablesInput{})
	require.NoError(t, err)
	require.Equal(t, []string{"alpha", "beta"}, listed.TableNames, "ClearAllTables keeps the tables")

	require.NoError(t, srv.Reset())

	listed, err = cli.ListTables(ctx, &dynamodb.ListTablesInput{})
	require.NoError(t, err)
	require.Empty(t, listed.TableNames, "Reset drops the tables")
}

func TestTheServerFailsTheTableOrTheIndexItIsToldTo(t *testing.T) {
	srv := NewServer()
	ts := httptest.NewServer(srv)

	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()

	makeBasicTable(t, cli, "alpha", "id")
	makeBasicTable(t, cli, "beta", "id")

	put := func(table string) error {
		_, err := cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: map[string]ddbtypes.AttributeValue{"id": avS("1")}})

		return err
	}

	var internal *ddbtypes.InternalServerError

	srv.EmulateFailureForTable("alpha", FailureConditionInternalServerError)
	require.ErrorAs(t, put("alpha"), &internal)
	require.Equal(t, "emulated error", aws.ToString(internal.Message))
	require.NoError(t, put("beta"), "the failure is scoped to its table")

	srv.EmulateFailureForTable("alpha", FailureConditionNone)
	require.NoError(t, put("alpha"))

	// A failure scoped to an index does not fail the table, and fails a Query on that index.
	_, err := cli.UpdateTable(ctx, &dynamodb.UpdateTableInput{
		TableName:            aws.String("beta"),
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("kind"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		GlobalSecondaryIndexUpdates: []ddbtypes.GlobalSecondaryIndexUpdate{{Create: &ddbtypes.CreateGlobalSecondaryIndexAction{
			IndexName:  aws.String("by-kind"),
			KeySchema:  []ddbtypes.KeySchemaElement{{AttributeName: aws.String("kind"), KeyType: ddbtypes.KeyTypeHash}},
			Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
		}}},
	})
	require.NoError(t, err)

	srv.EmulateFailureForTable("beta", FailureConditionInternalServerError, "by-kind")
	require.NoError(t, put("beta"))

	queryIndex := func() error {
		_, err := cli.Query(ctx, &dynamodb.QueryInput{
			TableName: aws.String("beta"), IndexName: aws.String("by-kind"),
			KeyConditionExpression:    aws.String("kind = :k"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":k": avS("x")},
		})

		return err
	}

	require.ErrorAs(t, queryIndex(), &internal)

	srv.EmulateFailureForTable("beta", FailureConditionNone, "by-kind")
	require.NoError(t, queryIndex(), "the failure of the index clears")
}

func TestTheServerLeavesTheRequestsItIsToldToUnprocessed(t *testing.T) {
	srv := NewServer()
	ts := httptest.NewServer(srv)

	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()

	makeBasicTable(t, cli, "alpha", "id")

	batch := func() *dynamodb.BatchWriteItemOutput {
		var requests []ddbtypes.WriteRequest

		for _, id := range []string{"1", "2", "3"} {
			requests = append(requests, ddbtypes.WriteRequest{PutRequest: &ddbtypes.PutRequest{Item: map[string]ddbtypes.AttributeValue{"id": avS(id)}}})
		}

		out, err := cli.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{"alpha": requests}})
		require.NoError(t, err)

		return out
	}

	srv.EmulateUnprocessedItems("alpha", func(n int, _ map[string]*AttributeValue) bool { return n == 1 })

	out := batch()
	require.Len(t, out.UnprocessedItems["alpha"], 1)
	require.Equal(t, avS("2"), out.UnprocessedItems["alpha"][0].PutRequest.Item["id"], "the request at index 1 is left unprocessed")
	require.Equal(t, 2, countItems(t, cli, "alpha"), "the other two are applied")

	srv.ClearUnprocessedItems()

	require.Empty(t, batch().UnprocessedItems)
	require.Equal(t, 3, countItems(t, cli, "alpha"))

	srv.EmulateUnprocessedItems("alpha", func(int, map[string]*AttributeValue) bool { return true })
	require.Len(t, batch().UnprocessedItems["alpha"], 3)

	srv.EmulateUnprocessedItems("alpha", nil)
	require.Empty(t, batch().UnprocessedItems, "a nil predicate clears the table")
}

func TestTheServerReportsAnIndexAsCreatingForTheDelayItIsGiven(t *testing.T) {
	srv := NewServer()
	ts := httptest.NewServer(srv)

	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)
	ctx := context.Background()

	makeBasicTable(t, cli, "alpha", "id")

	// indexStatus is the status DescribeTable gives the index by-<index> of alpha; a missing index
	// fails the test.
	indexStatus := func(index string) ddbtypes.IndexStatus {
		desc, err := cli.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("alpha")})
		require.NoError(t, err)

		for _, gsi := range desc.Table.GlobalSecondaryIndexes {
			if aws.ToString(gsi.IndexName) == "by-"+index {
				return gsi.IndexStatus
			}
		}

		t.Fatalf("no index by-%s", index)

		return ""
	}

	// status creates the index by-<index> on alpha and gives its status.
	status := func(index string) ddbtypes.IndexStatus {
		_, err := cli.UpdateTable(ctx, &dynamodb.UpdateTableInput{
			TableName:            aws.String("alpha"),
			AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String(index), AttributeType: ddbtypes.ScalarAttributeTypeS}},
			GlobalSecondaryIndexUpdates: []ddbtypes.GlobalSecondaryIndexUpdate{{Create: &ddbtypes.CreateGlobalSecondaryIndexAction{
				IndexName:  aws.String("by-" + index),
				KeySchema:  []ddbtypes.KeySchemaElement{{AttributeName: aws.String(index), KeyType: ddbtypes.KeyTypeHash}},
				Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
			}}},
		})
		require.NoError(t, err)

		return indexStatus(index)
	}

	require.Equal(t, ddbtypes.IndexStatusActive, status("one"), "no delay: active at once")

	srv.SetIndexActivationDelay(time.Hour)
	require.Equal(t, ddbtypes.IndexStatusCreating, status("two"))

	require.Equal(t, ddbtypes.IndexStatusCreating, indexStatus("one"), "the delay reaches the tables that exist")
}
