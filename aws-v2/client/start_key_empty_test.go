package client

import (
	"context"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// An empty ExclusiveStartKey is not an absent one: core rejects it, as DynamoDB Local does
// (#277), so the client must not turn it into nil (D2: the server hands it over too).
func TestEmptyExclusiveStartKeyIsRejected(t *testing.T) {
	c := require.New(t)
	client := setupClient(tableName)
	ctx := context.Background()

	c.NoError(ensurePokemonTable(client))
	c.NoError(ensurePokemonTypeIndex(client))
	c.NoError(createPokemon(client, pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}))

	empty := map[string]dynamodbtypes.AttributeValue{}
	str := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }

	_, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(tableName), ExclusiveStartKey: empty})
	c.ErrorContains(err, "The provided starting key is invalid")

	_, err = client.Query(ctx, &dynamodb.QueryInput{
		TableName:                 aws.String(tableName),
		IndexName:                 aws.String("by-type"),
		KeyConditionExpression:    aws.String("#t = :t"),
		ExpressionAttributeNames:  map[string]string{"#t": "type"},
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":t": str("grass")},
		ExclusiveStartKey:         empty,
	})
	c.ErrorContains(err, "The provided starting key is invalid")

	_, err = client.Query(ctx, &dynamodb.QueryInput{
		TableName:                 aws.String(tableName),
		KeyConditionExpression:    aws.String("id = :id"),
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":id": str("001")},
		ExclusiveStartKey:         empty,
	})
	c.ErrorContains(err, "The provided starting key is invalid")

	// A nil map is no start key.
	query, err := client.Query(ctx, &dynamodb.QueryInput{
		TableName:                 aws.String(tableName),
		KeyConditionExpression:    aws.String("id = :id"),
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":id": str("001")},
		ExclusiveStartKey:         nil,
	})
	c.NoError(err)
	c.Len(query.Items, 1)

	scan, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(tableName)})
	c.NoError(err)
	c.Len(scan.Items, 1)
}

// The last page has no LastEvaluatedKey (nil, not an empty map), so the SDK paginators, which
// feed it back as ExclusiveStartKey, stop instead of failing on an empty start key (#277).
func TestSDKPaginatorsReadEveryPage(t *testing.T) {
	c := require.New(t)
	client := setupClient(tableName)
	ctx := context.Background()

	c.NoError(ensurePokemonTable(client))
	c.NoError(ensurePokemonTypeIndex(client))

	const items = 7

	for i := range items {
		c.NoError(createPokemon(client, pokemon{ID: fmt.Sprintf("%03d", i), Type: "grass", Name: fmt.Sprintf("p%d", i)}))
	}

	str := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }

	queryInput := func(index string) *dynamodb.QueryInput {
		in := &dynamodb.QueryInput{
			TableName:                 aws.String(tableName),
			Limit:                     aws.Int32(2),
			KeyConditionExpression:    aws.String("#t = :t"),
			ExpressionAttributeNames:  map[string]string{"#t": "type"},
			ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":t": str("grass")},
		}

		if index != "" {
			in.IndexName = aws.String(index)
		} else {
			in.KeyConditionExpression = aws.String("id = :t")
			in.ExpressionAttributeNames = nil
			in.ExpressionAttributeValues = map[string]dynamodbtypes.AttributeValue{":t": str("003")}
		}

		return in
	}

	for _, index := range []string{"", "by-type"} {
		paginator := dynamodb.NewQueryPaginator(client, queryInput(index))
		total, pages := 0, 0

		for paginator.HasMorePages() {
			out, err := paginator.NextPage(ctx)
			c.NoError(err, "query index %q page %d", index, pages)

			total += len(out.Items)
			pages++
		}

		if index == "" {
			c.Equal(1, total)
		} else {
			c.Equal(items, total)
			c.Greater(pages, 2)
		}
	}

	for _, index := range []string{"", "by-type"} {
		in := &dynamodb.ScanInput{TableName: aws.String(tableName), Limit: aws.Int32(2)}
		if index != "" {
			in.IndexName = aws.String(index)
		}

		paginator := dynamodb.NewScanPaginator(client, in)
		total, pages := 0, 0

		for paginator.HasMorePages() {
			out, err := paginator.NextPage(ctx)
			c.NoError(err, "scan index %q page %d", index, pages)

			total += len(out.Items)
			pages++
		}

		c.Equal(items, total)
		c.Greater(pages, 2)
	}
}
