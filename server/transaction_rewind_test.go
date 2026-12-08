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
// indexes, even when a second operation on an item rewinds the tables before the last item is
// applied (#181). The table takes writes as any other afterwards.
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

	tests := []struct {
		name  string
		items []ddbtypes.TransactWriteItem
	}{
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
