package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// Pins of how Query and Scan answer a map sent as {} and one not sent, before the two operations
// move into the engine (#456). The map of each request is mapped once, behind the checks that come
// first, so the answer of {} must not change with where it is mapped. The texts are absolute.
func TestSearchAnswersAnEmptyMapAndAnAbsentOneAsBefore(t *testing.T) {
	client := setupClient(tableName)
	ctx := context.Background()

	require.NoError(t, ensurePokemonTable(client))
	require.NoError(t, createPokemon(client, pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}))

	str := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }
	emptyValues := map[string]dynamodbtypes.AttributeValue{}
	emptyNames := map[string]string{}
	idValue := map[string]dynamodbtypes.AttributeValue{":id": str("001")}

	const (
		valuesEmpty = "api error ValidationException: ExpressionAttributeValues must not be empty"
		namesEmpty  = "api error ValidationException: ExpressionAttributeNames must not be empty"
		startEmpty  = "api error ValidationException: The provided starting key is invalid | reason: empty"
	)

	queries := []struct {
		name string
		in   dynamodb.QueryInput
		want string
	}{
		{"values {} with a key condition", dynamodb.QueryInput{KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeValues: emptyValues}, valuesEmpty},
		{"values {} with a filter", dynamodb.QueryInput{KeyConditionExpression: aws.String("id = :id"), FilterExpression: aws.String("x = :x"), ExpressionAttributeValues: emptyValues}, valuesEmpty},
		{"values absent with a key condition", dynamodb.QueryInput{KeyConditionExpression: aws.String("id = :id")}, "api error ValidationException: Invalid KeyConditionExpression: An expression attribute value used in expression is not defined; attribute value: :id"},
		{"names {} with a key condition", dynamodb.QueryInput{KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeNames: emptyNames, ExpressionAttributeValues: idValue}, namesEmpty},
		{"names {} with a projection", dynamodb.QueryInput{KeyConditionExpression: aws.String("id = :id"), ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: emptyNames, ExpressionAttributeValues: idValue}, namesEmpty},
		{"values {} with no expression", dynamodb.QueryInput{ExpressionAttributeValues: emptyValues}, "api error ValidationException: Either the KeyConditions or KeyConditionExpression parameter must be specified in the request."},
		{"start key {}", dynamodb.QueryInput{KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeValues: idValue, ExclusiveStartKey: map[string]dynamodbtypes.AttributeValue{}}, startEmpty},
	}

	for _, tc := range queries {
		t.Run("Query "+tc.name, func(t *testing.T) {
			in := tc.in
			in.TableName = aws.String(tableName)

			out, err := client.Query(ctx, &in)
			require.EqualError(t, err, tc.want)
			require.Nil(t, out)
		})
	}

	scans := []struct {
		name string
		in   dynamodb.ScanInput
		want string
	}{
		{"values {} with a filter", dynamodb.ScanInput{FilterExpression: aws.String("x = :x"), ExpressionAttributeValues: emptyValues}, valuesEmpty},
		{"values absent with a filter", dynamodb.ScanInput{FilterExpression: aws.String("x = :x")}, "api error ValidationException: Invalid FilterExpression: An expression attribute value used in expression is not defined; attribute value: :x"},
		{"names {} with a filter", dynamodb.ScanInput{FilterExpression: aws.String("#x = :x"), ExpressionAttributeNames: emptyNames, ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":x": str("a")}}, namesEmpty},
		{"names {} with a projection", dynamodb.ScanInput{ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: emptyNames}, namesEmpty},
		{"start key {}", dynamodb.ScanInput{ExclusiveStartKey: map[string]dynamodbtypes.AttributeValue{}}, startEmpty},
	}

	for _, tc := range scans {
		t.Run("Scan "+tc.name, func(t *testing.T) {
			in := tc.in
			in.TableName = aws.String(tableName)

			out, err := client.Scan(ctx, &in)
			require.EqualError(t, err, tc.want)
			require.Nil(t, out)
		})
	}

	// {} next to no expression is no error, and the page is the whole table.
	for name, in := range map[string]dynamodb.ScanInput{
		"values {} with no expression": {ExpressionAttributeValues: emptyValues},
		"names {} with no expression":  {ExpressionAttributeNames: emptyNames},
	} {
		in.TableName = aws.String(tableName)

		out, err := client.Scan(ctx, &in)
		require.NoError(t, err, name)
		require.Equal(t, []int32{1, 1}, []int32{out.Count, out.ScannedCount}, name)
	}
}

// A page with nothing in it answers an empty list of items and no LastEvaluatedKey; a Select of
// COUNT answers no list at all.
func TestSearchAnswersNoItemsAndNoKeyAsBefore(t *testing.T) {
	client := setupClient(tableName)
	ctx := context.Background()

	require.NoError(t, ensurePokemonTable(client))
	require.NoError(t, createPokemon(client, pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}))

	none, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(tableName), FilterExpression: aws.String("attribute_not_exists(id)")})
	require.NoError(t, err)
	require.NotNil(t, none.Items)
	require.Empty(t, none.Items)
	require.Nil(t, none.LastEvaluatedKey)

	count, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(tableName), Select: dynamodbtypes.SelectCount})
	require.NoError(t, err)
	require.Nil(t, count.Items)
	require.Nil(t, count.LastEvaluatedKey)
	require.Equal(t, []int32{1, 1}, []int32{count.Count, count.ScannedCount})

	str := func(v string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: v} }

	qnone, err := client.Query(ctx, &dynamodb.QueryInput{
		TableName:                 aws.String(tableName),
		KeyConditionExpression:    aws.String("id = :id"),
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":id": str("404")},
	})
	require.NoError(t, err)
	require.NotNil(t, qnone.Items)
	require.Empty(t, qnone.Items)
	require.Nil(t, qnone.LastEvaluatedKey)

	qcount, err := client.Query(ctx, &dynamodb.QueryInput{
		TableName:                 aws.String(tableName),
		KeyConditionExpression:    aws.String("id = :id"),
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":id": str("001")},
		Select:                    dynamodbtypes.SelectCount,
	})
	require.NoError(t, err)
	require.Nil(t, qcount.Items)
	require.Nil(t, qcount.LastEvaluatedKey)
	require.Equal(t, []int32{1, 1}, []int32{qcount.Count, qcount.ScannedCount})
}

// A Query leaves the caller's input as it was (#460): with ScanIndexForward nil the default (ascending)
// is applied to the request, never written back, and ScanIndexForward=false still reads descending.
func TestQueryDoesNotWriteScanIndexForwardIntoTheInput(t *testing.T) {
	client := setupClient(tableName)
	ctx := context.Background()

	require.NoError(t, ensurePokemonTable(client))
	require.NoError(t, ensurePokemonTypeIndex(client))

	for _, id := range []string{"002", "001", "003"} {
		require.NoError(t, createPokemon(client, pokemon{ID: id, Type: "grass", Name: "n" + id}))
	}

	values := map[string]dynamodbtypes.AttributeValue{":t": &dynamodbtypes.AttributeValueMemberS{Value: "grass"}}
	ids := func(out *dynamodb.QueryOutput) []string {
		got := make([]string, 0, len(out.Items))
		for _, item := range out.Items {
			got = append(got, item["id"].(*dynamodbtypes.AttributeValueMemberS).Value)
		}

		return got
	}

	in := &dynamodb.QueryInput{
		TableName: aws.String(tableName), IndexName: aws.String("by-type"),
		KeyConditionExpression: aws.String("#t = :t"), ExpressionAttributeValues: values,
		ExpressionAttributeNames: map[string]string{"#t": "type"},
	}
	out, err := client.Query(ctx, in)
	require.NoError(t, err)
	require.Nil(t, in.ScanIndexForward)
	require.Equal(t, []string{"001", "002", "003"}, ids(out))

	in.ScanIndexForward = aws.Bool(false)
	out, err = client.Query(ctx, in)
	require.NoError(t, err)
	require.False(t, *in.ScanIndexForward)
	require.Equal(t, []string{"003", "002", "001"}, ids(out))

	// a request that fails before the mapping, or in core, leaves the input as it was too
	for name, failing := range map[string]*dynamodb.QueryInput{
		"missing table": {TableName: aws.String("missing"), KeyConditionExpression: aws.String("#t = :t"), ExpressionAttributeValues: values},
		"limit zero":    {TableName: aws.String(tableName), KeyConditionExpression: aws.String("id = :t"), ExpressionAttributeValues: values, Limit: aws.Int32(0)},
		"empty values":  {TableName: aws.String(tableName), KeyConditionExpression: aws.String("id = :t"), ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{}},
	} {
		_, err = client.Query(ctx, failing)
		require.Error(t, err, name)
		require.Nil(t, failing.ScanIndexForward, name)
	}

	bad := &dynamodb.QueryInput{TableName: aws.String(tableName), KeyConditionExpression: aws.String("id ="), ExpressionAttributeValues: values}
	_, err = client.Query(ctx, bad)
	require.Error(t, err)
	require.Nil(t, bad.ScanIndexForward)
}
