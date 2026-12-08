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
// indexes, even when it wrote the same item twice before it was rejected (#181, #425). The table takes writes as any other afterwards.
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

	del := func(id string) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{
			TableName: aws.String(tableName), Key: map[string]dynamodbtypes.AttributeValue{"id": s(id)},
		}}
	}

	tests := []struct {
		name  string
		items []dynamodbtypes.TransactWriteItem
	}{
		{"a delete, then a failed check of the item", []dynamodbtypes.TransactWriteItem{del("before"), check("before", "attribute_exists(id)"), put("c")}},
		{"a delete, then a second operation on the item", []dynamodbtypes.TransactWriteItem{del("before"), check("before", "attribute_not_exists(id)"), put("c")}},
		{"a write, then a delete of the item", []dynamodbtypes.TransactWriteItem{put("a"), del("a"), put("c")}},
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

// A repeated item is judged against the state the earlier items of the transaction left, and its
// condition before the second operation is reported (#425, DynamoDB Local).
func TestTransactWriteItemsJudgesARepeatedItemInsideTheTransaction(t *testing.T) {
	ctx := context.Background()

	s := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }
	key := map[string]dynamodbtypes.AttributeValue{"id": s("a")}
	put := dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
		TableName: aws.String(tableName), Item: map[string]dynamodbtypes.AttributeValue{"id": s("a"), "type": s("grass")},
	}}
	update := dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
		TableName: aws.String(tableName), Key: key, UpdateExpression: aws.String("SET #t = :t"),
		ExpressionAttributeNames:  map[string]string{"#t": "type"},
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":t": s("fire")},
	}}
	del := dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: aws.String(tableName), Key: key}}
	check := func(cond string) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
			TableName: aws.String(tableName), Key: key, ConditionExpression: aws.String(cond),
		}}
	}

	const (
		duplicate = "Transaction request cannot include multiple operations on one item"
		failed    = "Transaction cancelled, please refer cancellation reasons for specific reasons [None, ConditionalCheckFailed]"
	)

	tests := []struct {
		name     string
		existing bool
		items    []dynamodbtypes.TransactWriteItem
		want     string
	}{
		{"put, check exists", false, []dynamodbtypes.TransactWriteItem{put, check("attribute_exists(id)")}, duplicate},
		{"put, check not exists", false, []dynamodbtypes.TransactWriteItem{put, check("attribute_not_exists(id)")}, failed},
		{"update, check exists", false, []dynamodbtypes.TransactWriteItem{update, check("attribute_exists(id)")}, duplicate},
		{"update, check not exists", false, []dynamodbtypes.TransactWriteItem{update, check("attribute_not_exists(id)")}, failed},
		{"delete, check exists", true, []dynamodbtypes.TransactWriteItem{del, check("attribute_exists(id)")}, failed},
		{"delete, check not exists", true, []dynamodbtypes.TransactWriteItem{del, check("attribute_not_exists(id)")}, duplicate},
		{"check exists, delete", true, []dynamodbtypes.TransactWriteItem{check("attribute_exists(id)"), del}, duplicate},
		{"update, delete", true, []dynamodbtypes.TransactWriteItem{update, del}, duplicate},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := NewClient()

			require.NoError(t, AddTable(ctx, client, tableName, "id", ""))

			if tt.existing {
				_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(tableName), Item: map[string]dynamodbtypes.AttributeValue{"id": s("a"), "type": s("grass")}})
				require.NoError(t, err)
			}

			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: tt.items})
			require.ErrorContains(t, err, tt.want)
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
