package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// Moving the batches into the engine must not be observable. These tests pin what a caller of this
// front end sees today, with the exact answers, so a change of any of them is caught: they were
// written before the move and pass on the tree before it.

// A map sent as {} and one sent as nil are answered each as they were. Every case asserts the exact
// answer ("" is a success).
func TestBatchEmptyMapIsAnsweredAsBefore(t *testing.T) {
	ctx := context.Background()
	empty := attrs{}

	answer := func(t *testing.T, call func(c *Client, m attrs) error, m attrs) string {
		t.Helper()

		client := NewClient()
		require.NoError(t, ensurePokemonTable(client))

		if err := call(client, m); err != nil {
			return err.Error()
		}

		return ""
	}

	// {} and nil are answered alike
	same := func(t *testing.T, want string, call func(c *Client, m attrs) error) {
		t.Helper()

		require.Equal(t, want, answer(t, call, nil), "nil")
		require.Equal(t, want, answer(t, call, empty), "{}")
	}

	// {} and nil are answered differently: the keep-empty mapping of the batch writes is for that
	differ := func(t *testing.T, wantEmpty, wantNil string, call func(c *Client, m attrs) error) {
		t.Helper()

		require.NotEqual(t, wantEmpty, wantNil, "the case must tell {} from nil")
		require.Equal(t, wantEmpty, answer(t, call, empty), "{}")
		require.Equal(t, wantNil, answer(t, call, nil), "nil")
	}

	write := func(c *Client, req dynamodbtypes.WriteRequest) error {
		_, err := c.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{tableName: {req}}})

		return err
	}

	t.Run("PutRequest.Item", func(t *testing.T) {
		differ(t,
			"api error ValidationException: Item to put in PutItem cannot be null",
			"api error ValidationException: The supplied Item contains a null AttributeValue",
			func(c *Client, m attrs) error {
				return write(c, dynamodbtypes.WriteRequest{PutRequest: &dynamodbtypes.PutRequest{Item: m}})
			})
	})

	t.Run("DeleteRequest.Key", func(t *testing.T) {
		differ(t,
			"api error ValidationException: The number of conditions on the keys is invalid | expected keys: 1; got keys: 0",
			"api error ValidationException: The supplied Item contains a null AttributeValue",
			func(c *Client, m attrs) error {
				return write(c, dynamodbtypes.WriteRequest{DeleteRequest: &dynamodbtypes.DeleteRequest{Key: m}})
			})
	})

	t.Run("BatchGetItem Keys", func(t *testing.T) {
		same(t, "api error ValidationException: The number of conditions on the keys is invalid | expected keys: 1; got keys: 0", func(c *Client, m attrs) error {
			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				tableName: {Keys: []map[string]dynamodbtypes.AttributeValue{m}},
			}})

			return err
		})
	})
}

// BatchWriteItem answers an error with an empty output, except an emulated failure and an invalid
// ReturnConsumedCapacity, which come with none. That is the answer of this front end, one error at a
// time: callers read it.
func TestBatchWriteItemAnswersAnErrorWithAnEmptyOutputOrNone(t *testing.T) {
	ctx := context.Background()
	put := func(id string) dynamodbtypes.WriteRequest {
		return dynamodbtypes.WriteRequest{PutRequest: &dynamodbtypes.PutRequest{Item: keyID(id)}}
	}

	manyPuts := make([]dynamodbtypes.WriteRequest, 26)
	for i := range manyPuts {
		manyPuts[i] = put(string(rune('a' + i)))
	}

	arn := "arn:aws:dynamodb:us-east-1:000000000000:table/" + tableName

	tests := []struct {
		name  string
		arm   func(c *Client)
		input *dynamodb.BatchWriteItemInput
		// output says the call answers an empty output, not a nil one
		output  bool
		message string
	}{
		{
			name: "a list without requests, by an ARN",
			input: &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				arn: {}, tableName: {put("1")},
			}},
			output:  true,
			message: "api error ValidationException: The batch write request list for a table cannot be null or empty: " + arn,
		},
		{
			name: "a request with neither put nor delete",
			input: &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				tableName: {put("1"), {}},
			}},
			output:  true,
			message: "api error ValidationException: Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes | table: pokemons; request: 1",
		},
		{
			name:    "more than 25 requests",
			input:   &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{tableName: manyPuts}},
			output:  true,
			message: "api error ValidationException: Too many items requested for the BatchWriteItem call | count: 26; limit: 25",
		},
		{
			name: "an emulated failure",
			arm:  func(c *Client) { setFailureForPins(c) },
			input: &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				tableName: {put("1")},
			}},
			output:  false,
			message: "InternalServerError: emulated error",
		},
		{
			name: "a missing table",
			input: &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				"missing": {put("1")},
			}},
			output:  true,
			message: "ResourceNotFoundException: Cannot do operations on a non-existent table | table: missing",
		},
		{
			name: "a duplicate key",
			input: &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				tableName: {put("1"), put("1")},
			}},
			output:  true,
			message: "api error ValidationException: Provided list of item keys contains duplicates | table: pokemons; request: 1",
		},
		{
			name: "an invalid ReturnConsumedCapacity",
			input: &dynamodb.BatchWriteItemInput{
				ReturnConsumedCapacity: "BOGUS",
				RequestItems:           map[string][]dynamodbtypes.WriteRequest{tableName: {put("1")}},
			},
			output:  false,
			message: "api error ValidationException: 1 validation error detected: Value 'BOGUS' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewClient()
			require.NoError(t, ensurePokemonTable(c))

			if tt.arm != nil {
				tt.arm(c)
			}

			out, err := c.BatchWriteItem(ctx, tt.input)
			require.EqualError(t, err, tt.message)

			if tt.output {
				require.Equal(t, &dynamodb.BatchWriteItemOutput{}, out)
			} else {
				require.Nil(t, out)
			}
		})
	}
}

// BatchGetItem answers every error with a nil output.
func TestBatchGetItemAnswersAnErrorWithNoOutput(t *testing.T) {
	c := NewClient()
	require.NoError(t, ensurePokemonTable(c))

	out, err := c.BatchGetItem(context.Background(), &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
		"missing": {Keys: []map[string]dynamodbtypes.AttributeValue{keyID("1")}},
	}})
	require.EqualError(t, err, "ResourceNotFoundException: Cannot do operations on a non-existent table | table: missing")
	require.Nil(t, out)
}

// The shape of what BatchGetItem answers: a table whose keys found nothing is answered with an empty
// list, the unprocessed keys are an empty map when there are none, and a table named twice, by its
// name and by its ARN, is answered once, under its name, with the options of its first entry by the
// order of the references (the ARN) and the keys of every entry that was left unprocessed.
func TestBatchGetItemAnswersByTheNameOfTheTable(t *testing.T) {
	ctx := context.Background()
	c := NewClient()
	require.NoError(t, ensurePokemonTable(c))

	for _, id := range []string{"a", "c"} {
		_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(tableName), Item: keyID(id)})
		require.NoError(t, err)
	}

	out, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
		tableName: {Keys: []map[string]dynamodbtypes.AttributeValue{keyID("zz")}},
	}})
	require.NoError(t, err)
	require.Equal(t, map[string][]map[string]dynamodbtypes.AttributeValue{tableName: {}}, out.Responses)
	require.NotNil(t, out.UnprocessedKeys)
	require.Empty(t, out.UnprocessedKeys)
	require.Nil(t, out.ConsumedCapacity)

	arn := "arn:aws:dynamodb:us-east-1:000000000000:table/" + tableName
	request := map[string]dynamodbtypes.KeysAndAttributes{
		tableName: {Keys: []map[string]dynamodbtypes.AttributeValue{keyID("a")}, ConsistentRead: aws.Bool(true)},
		arn:       {Keys: []map[string]dynamodbtypes.AttributeValue{keyID("c"), keyID("zz")}, ProjectionExpression: aws.String("id")},
	}

	out, err = c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: request})
	require.NoError(t, err)
	require.Equal(t, map[string][]map[string]dynamodbtypes.AttributeValue{tableName: {keyID("c"), keyID("a")}}, out.Responses)

	var seen []int

	EmulateUnprocessedItems(c, tableName, func(n int, raw map[string]dynamodbtypes.AttributeValue) bool {
		seen = append(seen, n)

		return raw["id"].(*dynamodbtypes.AttributeValueMemberS).Value != "zz"
	})

	out, err = c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: request, ReturnConsumedCapacity: dynamodbtypes.ReturnConsumedCapacityTotal})
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2}, seen, "the keys of the entries of a table named twice are counted as one list")
	require.Equal(t, map[string][]map[string]dynamodbtypes.AttributeValue{tableName: {}}, out.Responses)
	require.Equal(t, map[string]dynamodbtypes.KeysAndAttributes{tableName: {
		Keys:                 []map[string]dynamodbtypes.AttributeValue{keyID("c"), keyID("a")},
		ProjectionExpression: aws.String("id"),
	}}, out.UnprocessedKeys)
	require.Len(t, out.ConsumedCapacity, 1)
	require.Equal(t, tableName, aws.ToString(out.ConsumedCapacity[0].TableName))
	require.InDelta(t, 0.5, aws.ToFloat64(out.ConsumedCapacity[0].CapacityUnits), 0)
}

// The metrics set with SetItemCollectionMetrics come with every answer of a BatchWriteItem that
// applied, and with none that failed: an error of a missing table comes with an empty output while
// the metrics are armed.
func TestBatchWriteItemAnswersTheItemCollectionMetricsOfTheKnob(t *testing.T) {
	c := NewClient()
	require.NoError(t, ensurePokemonTable(c))

	metrics := map[string][]dynamodbtypes.ItemCollectionMetrics{
		tableName: {{ItemCollectionKey: keyID("a"), SizeEstimateRangeGB: []float64{0, 1}}},
	}
	SetItemCollectionMetrics(c, metrics)

	in := &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
		tableName: {{PutRequest: &dynamodbtypes.PutRequest{Item: keyID("a")}}},
	}}

	out, err := c.BatchWriteItem(context.Background(), in)
	require.NoError(t, err)
	require.Equal(t, metrics, out.ItemCollectionMetrics)

	SetItemCollectionMetrics(c, nil)

	out, err = c.BatchWriteItem(context.Background(), in)
	require.NoError(t, err)
	require.Nil(t, out.ItemCollectionMetrics)

	SetItemCollectionMetrics(c, metrics)

	out, err = c.BatchWriteItem(context.Background(), &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
		"missing": {{PutRequest: &dynamodbtypes.PutRequest{Item: keyID("a")}}},
	}})
	require.Error(t, err)
	// the metrics are armed, and the output that comes with the error has none
	require.Equal(t, &dynamodb.BatchWriteItemOutput{}, out)
}

// setFailureForPins arms the global failure of the test.
func setFailureForPins(c *Client) { c.setFailureCondition(FailureConditionInternalServerError) }

// An unprocessed request keeps its place: the answer holds the requests the emulation left out, in
// the order of the request, under the name of the table whichever way the request wrote it.
func TestBatchWriteItemAnswersTheUnprocessedRequestsByName(t *testing.T) {
	c := NewClient()
	require.NoError(t, ensurePokemonTable(c))

	arn := "arn:aws:dynamodb:us-east-1:000000000000:table/" + tableName
	put := func(id string) dynamodbtypes.WriteRequest {
		return dynamodbtypes.WriteRequest{PutRequest: &dynamodbtypes.PutRequest{Item: keyID(id)}}
	}

	var seen []int

	EmulateUnprocessedItems(c, tableName, func(n int, raw map[string]dynamodbtypes.AttributeValue) bool {
		seen = append(seen, n)

		return raw["id"].(*dynamodbtypes.AttributeValueMemberS).Value != "b"
	})

	out, err := c.BatchWriteItem(context.Background(), &dynamodb.BatchWriteItemInput{
		RequestItems: map[string][]dynamodbtypes.WriteRequest{
			tableName: {put("a"), put("b")},
			arn:       {put("c")},
		},
	})
	require.NoError(t, err)
	// the entries of a table named twice are one list, by the order of the references: the ARN first
	require.Equal(t, map[string][]dynamodbtypes.WriteRequest{tableName: {put("c"), put("a")}}, out.UnprocessedItems)
	require.Equal(t, []int{0, 1, 2}, seen)

	for id, stored := range map[string]bool{"a": false, "b": true, "c": false} {
		got, err := c.GetItem(context.Background(), &dynamodb.GetItemInput{TableName: aws.String(tableName), Key: keyID(id)})
		require.NoError(t, err)
		require.Equal(t, stored, len(got.Item) > 0, id)
	}
}

// The matcher of a delete sees its Key, as the matcher of a put sees its Item.
func TestBatchWriteItemMatcherSeesTheKeyOfADelete(t *testing.T) {
	c := NewClient()
	require.NoError(t, ensurePokemonTable(c))

	var seen []string

	EmulateUnprocessedItems(c, tableName, func(_ int, raw map[string]dynamodbtypes.AttributeValue) bool {
		seen = append(seen, raw["id"].(*dynamodbtypes.AttributeValueMemberS).Value)

		return true
	})

	remove := dynamodbtypes.WriteRequest{DeleteRequest: &dynamodbtypes.DeleteRequest{Key: keyID("a")}}

	out, err := c.BatchWriteItem(context.Background(), &dynamodb.BatchWriteItemInput{
		RequestItems: map[string][]dynamodbtypes.WriteRequest{tableName: {remove}},
	})
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, seen)
	require.Equal(t, map[string][]dynamodbtypes.WriteRequest{tableName: {remove}}, out.UnprocessedItems)
}
