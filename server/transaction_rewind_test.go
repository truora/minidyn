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

// A cancelled TransactWriteItems leaves the table as it was before, the data, its scan order and its
// indexes, even when it wrote the same item twice before it was rejected (#181, #425). The table takes writes as any other afterwards.
func TestServerTransactWriteItemsCancelledLeavesTheTableAsItWas(t *testing.T) {
	ctx := context.Background()
	table := "pokemons"

	s := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }
	item := func(id string) map[string]ddbtypes.AttributeValue {
		return map[string]ddbtypes.AttributeValue{"id": s(id), "type": s("grass")}
	}
	put := func(id string) ddbtypes.TransactWriteItem {
		return ddbtypes.TransactWriteItem{Put: &ddbtypes.Put{TableName: aws.String(table), Item: item(id)}}
	}
	check := func(id, cond string) ddbtypes.TransactWriteItem {
		return ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{
			TableName: aws.String(table), Key: map[string]ddbtypes.AttributeValue{"id": s(id)}, ConditionExpression: aws.String(cond),
		}}
	}

	del := func(id string) ddbtypes.TransactWriteItem {
		return ddbtypes.TransactWriteItem{Delete: &ddbtypes.Delete{
			TableName: aws.String(table), Key: map[string]ddbtypes.AttributeValue{"id": s(id)},
		}}
	}

	tests := []struct {
		name  string
		items []ddbtypes.TransactWriteItem
	}{
		{"a delete, then a failed check of the item", []ddbtypes.TransactWriteItem{del("before"), check("before", "attribute_exists(id)"), put("c")}},
		{"a delete, then a second operation on the item", []ddbtypes.TransactWriteItem{del("before"), check("before", "attribute_not_exists(id)"), put("c")}},
		{"a write, then a delete of the item", []ddbtypes.TransactWriteItem{put("a"), del("a"), put("c")}},
		{"a failed item on an item written before, then a write", []ddbtypes.TransactWriteItem{put("a"), check("a", "attribute_not_exists(id)"), put("c")}},
		{"the same item twice", []ddbtypes.TransactWriteItem{put("d"), put("d")}},
		{"an item that was there, twice", []ddbtypes.TransactWriteItem{put("before"), put("before")}},
		{"a second operation after a write", []ddbtypes.TransactWriteItem{put("a"), check("a", "attribute_exists(id)"), put("c")}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ts := httptest.NewServer(NewServer())
			defer ts.Close()

			client := newTestDynamoClient(t, ts.URL)

			_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
				TableName:   aws.String(table),
				KeySchema:   []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
				BillingMode: ddbtypes.BillingModePayPerRequest,
				AttributeDefinitions: []ddbtypes.AttributeDefinition{
					{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS},
					{AttributeName: aws.String("type"), AttributeType: ddbtypes.ScalarAttributeTypeS},
				},
				GlobalSecondaryIndexes: []ddbtypes.GlobalSecondaryIndex{{
					IndexName:  aws.String("by-type"),
					KeySchema:  []ddbtypes.KeySchemaElement{{AttributeName: aws.String("type"), KeyType: ddbtypes.KeyTypeHash}},
					Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
				}},
			})
			require.NoError(t, err)

			_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: item("before")})
			require.NoError(t, err)

			_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: tt.items})
			require.Error(t, err)

			requireServerTableHolds(t, client, table, "before")

			_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: item("later")})
			require.NoError(t, err)

			requireServerTableHolds(t, client, table, "before", "later")
		})
	}
}

// A repeated item is judged against the state the earlier items of the transaction left, and its
// condition before the second operation is reported (#425, DynamoDB Local).
func TestServerTransactWriteItemsJudgesARepeatedItemInsideTheTransaction(t *testing.T) {
	ctx := context.Background()
	table := "pokemons"

	s := func(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }
	key := map[string]ddbtypes.AttributeValue{"id": s("a")}
	put := ddbtypes.TransactWriteItem{Put: &ddbtypes.Put{
		TableName: aws.String(table), Item: map[string]ddbtypes.AttributeValue{"id": s("a"), "type": s("grass")},
	}}
	update := ddbtypes.TransactWriteItem{Update: &ddbtypes.Update{
		TableName: aws.String(table), Key: key, UpdateExpression: aws.String("SET #t = :t"),
		ExpressionAttributeNames:  map[string]string{"#t": "type"},
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":t": s("fire")},
	}}
	del := ddbtypes.TransactWriteItem{Delete: &ddbtypes.Delete{TableName: aws.String(table), Key: key}}
	check := func(cond string) ddbtypes.TransactWriteItem {
		return ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{
			TableName: aws.String(table), Key: key, ConditionExpression: aws.String(cond),
		}}
	}

	const (
		duplicate = "Transaction request cannot include multiple operations on one item"
		failed    = "Transaction cancelled, please refer cancellation reasons for specific reasons [None, ConditionalCheckFailed]"
	)

	tests := []struct {
		name     string
		existing bool
		items    []ddbtypes.TransactWriteItem
		want     string
	}{
		{"put, check exists", false, []ddbtypes.TransactWriteItem{put, check("attribute_exists(id)")}, duplicate},
		{"put, check not exists", false, []ddbtypes.TransactWriteItem{put, check("attribute_not_exists(id)")}, failed},
		{"update, check exists", false, []ddbtypes.TransactWriteItem{update, check("attribute_exists(id)")}, duplicate},
		{"update, check not exists", false, []ddbtypes.TransactWriteItem{update, check("attribute_not_exists(id)")}, failed},
		{"delete, check exists", true, []ddbtypes.TransactWriteItem{del, check("attribute_exists(id)")}, failed},
		{"delete, check not exists", true, []ddbtypes.TransactWriteItem{del, check("attribute_not_exists(id)")}, duplicate},
		{"check exists, delete", true, []ddbtypes.TransactWriteItem{check("attribute_exists(id)"), del}, duplicate},
		{"update, delete", true, []ddbtypes.TransactWriteItem{update, del}, duplicate},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ts := httptest.NewServer(NewServer())
			defer ts.Close()

			client := newTestDynamoClient(t, ts.URL)

			_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
				TableName:            aws.String(table),
				KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
				BillingMode:          ddbtypes.BillingModePayPerRequest,
				AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
			})
			require.NoError(t, err)

			if tt.existing {
				_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: map[string]ddbtypes.AttributeValue{"id": s("a"), "type": s("grass")}})
				require.NoError(t, err)
			}

			_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: tt.items})
			require.ErrorContains(t, err, tt.want)
		})
	}
}

// requireServerTableHolds requires the scan, the index and the reads to agree on the items.
func requireServerTableHolds(t *testing.T, client *dynamodb.Client, table string, ids ...string) {
	t.Helper()

	ctx := context.Background()

	scan, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(table)})
	require.NoError(t, err)
	require.Len(t, scan.Items, len(ids))

	query, err := client.Query(ctx, &dynamodb.QueryInput{
		TableName:                 aws.String(table),
		IndexName:                 aws.String("by-type"),
		KeyConditionExpression:    aws.String("#t = :t"),
		ExpressionAttributeNames:  map[string]string{"#t": "type"},
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":t": &ddbtypes.AttributeValueMemberS{Value: "grass"}},
	})
	require.NoError(t, err)
	require.Len(t, query.Items, len(ids))

	read := func(id string) map[string]ddbtypes.AttributeValue {
		got, gErr := client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: aws.String(table),
			Key:       map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: id}},
		})
		require.NoError(t, gErr)

		return got.Item
	}

	for _, id := range ids {
		require.NotEmpty(t, read(id), id)
	}

	for _, id := range []string{"a", "c", "d"} {
		require.Empty(t, read(id), id)
	}
}
