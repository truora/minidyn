package server

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// searchPinClient is a client with a table of one item, id "001".
func searchPinClient(t *testing.T) *Client {
	t.Helper()

	ctx := context.Background()
	c := NewClient()

	_, err := c.CreateTable(ctx, &CreateTableInput{
		TableName:            aws.String("pokemons"),
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		BillingMode:          ddbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)

	_, err = c.PutItem(ctx, &PutItemInput{TableName: aws.String("pokemons"), Item: map[string]*AttributeValue{"id": allocStr("001")}})
	require.NoError(t, err)

	return c
}

// Pins of how Query and Scan answer a map sent as {} and one not sent, before the two operations
// move into the engine (#456). The map of each request is mapped once, behind the checks that come
// first, so the answer of {} must not change with where it is mapped. The texts are absolute, and
// the same as aws-v2's.
func TestSearchAnswersAnEmptyMapAndAnAbsentOneAsBefore(t *testing.T) {
	c := searchPinClient(t)
	ctx := context.Background()

	emptyValues := map[string]*AttributeValue{}
	emptyNames := map[string]string{}
	idValue := map[string]*AttributeValue{":id": allocStr("001")}

	const (
		valuesEmpty = "api error ValidationException: ExpressionAttributeValues must not be empty"
		namesEmpty  = "api error ValidationException: ExpressionAttributeNames must not be empty"
		startEmpty  = "api error ValidationException: The provided starting key is invalid | reason: empty"
	)

	queries := []struct {
		name string
		in   QueryInput
		want string
	}{
		{"values {} with a key condition", QueryInput{KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeValues: emptyValues}, valuesEmpty},
		{"values {} with a filter", QueryInput{KeyConditionExpression: aws.String("id = :id"), FilterExpression: aws.String("x = :x"), ExpressionAttributeValues: emptyValues}, valuesEmpty},
		{"values absent with a key condition", QueryInput{KeyConditionExpression: aws.String("id = :id")}, "api error ValidationException: Invalid KeyConditionExpression: An expression attribute value used in expression is not defined; attribute value: :id"},
		{"names {} with a key condition", QueryInput{KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeNames: emptyNames, ExpressionAttributeValues: idValue}, namesEmpty},
		{"names {} with a projection", QueryInput{KeyConditionExpression: aws.String("id = :id"), ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: emptyNames, ExpressionAttributeValues: idValue}, namesEmpty},
		{"values {} with no expression", QueryInput{ExpressionAttributeValues: emptyValues}, "api error ValidationException: Either the KeyConditions or KeyConditionExpression parameter must be specified in the request."},
		{"start key {}", QueryInput{KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeValues: idValue, ExclusiveStartKey: map[string]*AttributeValue{}}, startEmpty},
	}

	for _, tc := range queries {
		t.Run("Query "+tc.name, func(t *testing.T) {
			in := tc.in
			in.TableName = aws.String("pokemons")

			out, err := c.Query(ctx, &in)
			require.EqualError(t, err, tc.want)
			require.Nil(t, out)
		})
	}

	scans := []struct {
		name string
		in   ScanInput
		want string
	}{
		{"values {} with a filter", ScanInput{FilterExpression: aws.String("x = :x"), ExpressionAttributeValues: emptyValues}, valuesEmpty},
		{"values absent with a filter", ScanInput{FilterExpression: aws.String("x = :x")}, "api error ValidationException: Invalid FilterExpression: An expression attribute value used in expression is not defined; attribute value: :x"},
		{"names {} with a filter", ScanInput{FilterExpression: aws.String("#x = :x"), ExpressionAttributeNames: emptyNames, ExpressionAttributeValues: map[string]*AttributeValue{":x": allocStr("a")}}, namesEmpty},
		{"names {} with a projection", ScanInput{ProjectionExpression: aws.String("#n"), ExpressionAttributeNames: emptyNames}, namesEmpty},
		{"start key {}", ScanInput{ExclusiveStartKey: map[string]*AttributeValue{}}, startEmpty},
	}

	for _, tc := range scans {
		t.Run("Scan "+tc.name, func(t *testing.T) {
			in := tc.in
			in.TableName = aws.String("pokemons")

			out, err := c.Scan(ctx, &in)
			require.EqualError(t, err, tc.want)
			require.Nil(t, out)
		})
	}

	// {} next to no expression is no error, and the page is the whole table.
	for name, in := range map[string]ScanInput{
		"values {} with no expression": {ExpressionAttributeValues: emptyValues},
		"names {} with no expression":  {ExpressionAttributeNames: emptyNames},
	} {
		in.TableName = aws.String("pokemons")

		out, err := c.Scan(ctx, &in)
		require.NoError(t, err, name)
		require.Equal(t, []int32{1, 1}, []int32{out.Count, out.ScannedCount}, name)
	}
}

// A page with nothing in it answers an empty list of items and no LastEvaluatedKey; a Select of
// COUNT answers no list at all.
func TestSearchAnswersNoItemsAndNoKeyAsBefore(t *testing.T) {
	c := searchPinClient(t)
	ctx := context.Background()

	none, err := c.Scan(ctx, &ScanInput{TableName: aws.String("pokemons"), FilterExpression: aws.String("attribute_not_exists(id)")})
	require.NoError(t, err)
	require.NotNil(t, none.Items)
	require.Empty(t, none.Items)
	require.Nil(t, none.LastEvaluatedKey)

	count, err := c.Scan(ctx, &ScanInput{TableName: aws.String("pokemons"), Select: ddbtypes.SelectCount})
	require.NoError(t, err)
	require.Nil(t, count.Items)
	require.Nil(t, count.LastEvaluatedKey)
	require.Equal(t, []int32{1, 1}, []int32{count.Count, count.ScannedCount})

	qnone, err := c.Query(ctx, &QueryInput{
		TableName:                 aws.String("pokemons"),
		KeyConditionExpression:    aws.String("id = :id"),
		ExpressionAttributeValues: map[string]*AttributeValue{":id": allocStr("404")},
	})
	require.NoError(t, err)
	require.NotNil(t, qnone.Items)
	require.Empty(t, qnone.Items)
	require.Nil(t, qnone.LastEvaluatedKey)

	qcount, err := c.Query(ctx, &QueryInput{
		TableName:                 aws.String("pokemons"),
		KeyConditionExpression:    aws.String("id = :id"),
		ExpressionAttributeValues: map[string]*AttributeValue{":id": allocStr("001")},
		Select:                    ddbtypes.SelectCount,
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
	c := searchPinClient(t)
	ctx := context.Background()
	values := map[string]*AttributeValue{":id": allocStr("001")}

	in := &QueryInput{TableName: aws.String("pokemons"), KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeValues: values}
	_, err := c.Query(ctx, in)
	require.NoError(t, err)
	require.NotNil(t, in.ScanIndexForward)
	require.True(t, *in.ScanIndexForward)

	backwards := &QueryInput{
		TableName: aws.String("pokemons"), KeyConditionExpression: aws.String("id = :id"),
		ExpressionAttributeValues: values, ScanIndexForward: aws.Bool(false),
	}
	_, err = c.Query(ctx, backwards)
	require.NoError(t, err)
	require.False(t, *backwards.ScanIndexForward)

	// the table, the Limit and the empty maps are checked before the write
	for name, failing := range map[string]*QueryInput{
		"missing table": {TableName: aws.String("missing"), KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeValues: values},
		"limit zero":    {TableName: aws.String("pokemons"), KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeValues: values, Limit: aws.Int32(0)},
		"empty values":  {TableName: aws.String("pokemons"), KeyConditionExpression: aws.String("id = :id"), ExpressionAttributeValues: map[string]*AttributeValue{}},
	} {
		_, err = c.Query(ctx, failing)
		require.Error(t, err, name)
		require.Nil(t, failing.ScanIndexForward, name)
	}

	// a request that fails in core, after the write, keeps what was written
	bad := &QueryInput{TableName: aws.String("pokemons"), KeyConditionExpression: aws.String("id ="), ExpressionAttributeValues: values}
	_, err = c.Query(ctx, bad)
	require.Error(t, err)
	require.NotNil(t, bad.ScanIndexForward)
	require.True(t, *bad.ScanIndexForward)
}
