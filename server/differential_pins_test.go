package server

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/aws-v2/client"
)

// The empty, non-nil LocalSecondaryIndexes of aws-v2 against the nil one of server, in every
// description of a table without them, is asserted for each such output by TestDifferential
// (foldEmptyLSI).

// SetItemCollectionMetrics exists only on aws-v2, so it cannot be a step of the differential test.
// The metrics it sets come back from BatchWriteItem (here the call did not ask for them), and
// server has no such knob.
func TestItemCollectionMetricsKnobIsOnlyOnAWSV2(t *testing.T) {
	c := client.NewClient()
	_, err := c.CreateTable(bg, tableIn(tbl))
	require.NoError(t, err)

	metrics := map[string][]ddbtypes.ItemCollectionMetrics{
		tbl: {{ItemCollectionKey: avs("pk", avS("a")), SizeEstimateRangeGB: []float64{0, 1}}},
	}
	client.SetItemCollectionMetrics(c, metrics)

	out, err := c.BatchWriteItem(bg, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]ddbtypes.WriteRequest{
		tbl: {{PutRequest: &ddbtypes.PutRequest{Item: user("a", "1", "x", "1")}}},
	}})
	require.NoError(t, err)
	require.Equal(t, metrics, out.ItemCollectionMetrics)
}

// Query writes the ScanIndexForward it defaults to into the request it was given, on both front
// ends: a caller that reuses the input sees it set after the call. This is #460, a separate
// issue; the refactoring of #456 leaves it as it is, and this test is to be changed with that fix.
func TestQueryWritesScanIndexForwardIntoTheCallersInput(t *testing.T) {
	t.Run("aws-v2", func(t *testing.T) {
		c := client.NewClient()
		_, err := c.CreateTable(bg, tableIn(tbl))
		require.NoError(t, err)

		in := &dynamodb.QueryInput{
			TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
			ExpressionAttributeValues: avs(":p", avS("a")),
		}
		require.Nil(t, in.ScanIndexForward)

		_, err = c.Query(bg, in)
		require.NoError(t, err)
		require.NotNil(t, in.ScanIndexForward, "#460: the input was written to")
		require.True(t, *in.ScanIndexForward)

		in.ScanIndexForward = aws.Bool(false)
		_, err = c.Query(bg, in)
		require.NoError(t, err)
		require.False(t, *in.ScanIndexForward, "an explicit false is kept")
	})

	t.Run("server", func(t *testing.T) {
		c := NewClient()
		_, err := c.CreateTable(bg, toSrvCreateTable(tableIn(tbl)))
		require.NoError(t, err)

		in := &QueryInput{
			TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
			ExpressionAttributeValues: map[string]*AttributeValue{":p": {S: aws.String("a")}},
		}
		require.Nil(t, in.ScanIndexForward)

		_, err = c.Query(bg, in)
		require.NoError(t, err)
		require.NotNil(t, in.ScanIndexForward, "#460: the input was written to")
		require.True(t, *in.ScanIndexForward)

		in.ScanIndexForward = aws.Bool(false)
		_, err = c.Query(bg, in)
		require.NoError(t, err)
		require.False(t, *in.ScanIndexForward, "an explicit false is kept")
	})
}
