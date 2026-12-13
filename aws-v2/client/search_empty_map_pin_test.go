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

// A Query writes ScanIndexForward into the caller's input when the request sent none (#460). It does
// so after the checks that come before the mapping, so a request that fails one of them leaves the
// input as it was. Moving the operation must keep both.
func TestQueryWritesScanIndexForwardIntoTheInputAfterTheFirstChecks(t *testing.T) {
	client := setupClient(tableName)
	ctx := context.Background()

	require.NoError(t, ensurePokemonTable(client))
	require.NoError(t, createPokemon(client, pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}))

	values := map[string]dynamodbtypes.AttributeValue{":id": &dynamodbtypes.AttributeValueMemberS{Value: "001"}}

	in := &dynamodb.QueryInput{TableName: aws.String(tableName), KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeValues: values}
	_, err := client.Query(ctx, in)
	require.NoError(t, err)
	require.NotNil(t, in.ScanIndexForward)
	require.True(t, *in.ScanIndexForward)

	backwards := &dynamodb.QueryInput{
		TableName: aws.String(tableName), KeyConditionExpression: aws.String("id = :id"),
		ExpressionAttributeValues: values, ScanIndexForward: aws.Bool(false),
	}
	_, err = client.Query(ctx, backwards)
	require.NoError(t, err)
	require.False(t, *backwards.ScanIndexForward)

	// the table, the Limit and the empty maps are checked before the write
	for name, failing := range map[string]*dynamodb.QueryInput{
		"missing table": {TableName: aws.String("missing"), KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeValues: values},
		"limit zero":    {TableName: aws.String(tableName), KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeValues: values, Limit: aws.Int32(0)},
		"empty values":  {TableName: aws.String(tableName), KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{}},
	} {
		_, err = client.Query(ctx, failing)
		require.Error(t, err, name)
		require.Nil(t, failing.ScanIndexForward, name)
	}

	// a request that fails in core, after the write, keeps what was written
	bad := &dynamodb.QueryInput{TableName: aws.String(tableName), KeyConditionExpression: aws.String("id ="), ExpressionAttributeValues: values}
	_, err = client.Query(ctx, bad)
	require.Error(t, err)
	require.NotNil(t, bad.ScanIndexForward)
	require.True(t, *bad.ScanIndexForward)
}
