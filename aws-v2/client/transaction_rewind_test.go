package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A cancelled TransactWriteItems leaves the table as it was before, the data, its scan order and its
// indexes, even when a second operation on an item rewinds the tables before the last item is
// applied (#181). The table takes writes as any other afterwards.
func TestTransactWriteItemsCancelledLeavesTheTableAsItWas(t *testing.T) {
	ctx := context.Background()

	s := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }
	item := func(id string) map[string]dynamodbtypes.AttributeValue {
		return map[string]dynamodbtypes.AttributeValue{"id": s(id), "type": s("grass")}
	}
	put := func(id string) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: aws.String(tableName), Item: item(id)}}
	}
	check := func(id, cond string) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
			TableName: aws.String(tableName), Key: map[string]dynamodbtypes.AttributeValue{"id": s(id)}, ConditionExpression: aws.String(cond),
		}}
	}

	tests := []struct {
		name  string
		items []dynamodbtypes.TransactWriteItem
	}{
		{"a failed item on an item written before, then a write", []dynamodbtypes.TransactWriteItem{put("a"), check("a", "attribute_not_exists(id)"), put("c")}},
		{"the same item twice", []dynamodbtypes.TransactWriteItem{put("d"), put("d")}},
		{"an item that was there, twice", []dynamodbtypes.TransactWriteItem{put("before"), put("before")}},
		{"a second operation after a write", []dynamodbtypes.TransactWriteItem{put("a"), check("a", "attribute_exists(id)"), put("c")}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := NewClient()

			require.NoError(t, AddTable(ctx, client, tableName, "id", ""))
			require.NoError(t, AddIndex(ctx, client, tableName, "by-type", "type", "id"))

			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(tableName), Item: item("before")})
			require.NoError(t, err)

			_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: tt.items})
			require.Error(t, err)

			requireTableHolds(t, client, "before")

			_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(tableName), Item: item("later")})
			require.NoError(t, err)

			requireTableHolds(t, client, "before", "later")
		})
	}
}

// requireTableHolds requires the scan, the index and the reads to agree on the items.
func requireTableHolds(t *testing.T, client FakeClient, ids ...string) {
	t.Helper()

	ctx := context.Background()

	scan, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(tableName)})
	require.NoError(t, err)
	require.Len(t, scan.Items, len(ids))

	query, err := client.Query(ctx, &dynamodb.QueryInput{
		TableName:                 aws.String(tableName),
		IndexName:                 aws.String("by-type"),
		KeyConditionExpression:    aws.String("#t = :t"),
		ExpressionAttributeNames:  map[string]string{"#t": "type"},
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":t": &dynamodbtypes.AttributeValueMemberS{Value: "grass"}},
	})
	require.NoError(t, err)
	require.Len(t, query.Items, len(ids))

	for _, id := range ids {
		got, gErr := client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: aws.String(tableName),
			Key:       map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: id}},
		})
		require.NoError(t, gErr)
		require.NotEmpty(t, got.Item, id)
	}

	for _, id := range []string{"a", "c", "d"} {
		got, gErr := client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: aws.String(tableName),
			Key:       map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: id}},
		})
		require.NoError(t, gErr)
		require.Empty(t, got.Item, id)
	}
}
