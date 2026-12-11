package server

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
)

// Moving the batches into the engine must not be observable. These tests pin what a caller of this
// front end sees today, with the exact answers, so a change of any of them is caught: they were
// written before the move and pass on the tree before it.

const pinsTable = "pins"

func pinsClient(t *testing.T) *Client {
	t.Helper()

	c := NewClient()
	lockTestTable(t, c, pinsTable)

	return c
}

// A map sent as {} and one sent as nil are answered each as they were. Every case asserts the exact
// answer ("" is a success).
func TestBatchEmptyMapIsAnsweredAsBefore(t *testing.T) {
	ctx := context.Background()
	empty := map[string]*AttributeValue{}

	answer := func(t *testing.T, call func(c *Client, m map[string]*AttributeValue) error, m map[string]*AttributeValue) string {
		t.Helper()

		if err := call(pinsClient(t), m); err != nil {
			return err.Error()
		}

		return ""
	}

	same := func(t *testing.T, want string, call func(c *Client, m map[string]*AttributeValue) error) {
		t.Helper()

		require.Equal(t, want, answer(t, call, nil), "nil")
		require.Equal(t, want, answer(t, call, empty), "{}")
	}

	differ := func(t *testing.T, wantEmpty, wantNil string, call func(c *Client, m map[string]*AttributeValue) error) {
		t.Helper()

		require.NotEqual(t, wantEmpty, wantNil, "the case must tell {} from nil")
		require.Equal(t, wantEmpty, answer(t, call, empty), "{}")
		require.Equal(t, wantNil, answer(t, call, nil), "nil")
	}

	write := func(c *Client, req WriteRequest) error {
		_, err := c.BatchWriteItem(ctx, &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{pinsTable: {req}}})

		return err
	}

	t.Run("PutRequest.Item", func(t *testing.T) {
		differ(t,
			"api error ValidationException: Item to put in PutItem cannot be null",
			"api error ValidationException: The supplied Item contains a null AttributeValue",
			func(c *Client, m map[string]*AttributeValue) error {
				return write(c, WriteRequest{PutRequest: &PutRequest{Item: m}})
			})
	})

	t.Run("DeleteRequest.Key", func(t *testing.T) {
		differ(t,
			"api error ValidationException: The number of conditions on the keys is invalid | expected keys: 1; got keys: 0",
			"api error ValidationException: The supplied Item contains a null AttributeValue",
			func(c *Client, m map[string]*AttributeValue) error {
				return write(c, WriteRequest{DeleteRequest: &DeleteRequest{Key: m}})
			})
	})

	t.Run("BatchGetItem Keys", func(t *testing.T) {
		same(t, "api error ValidationException: The number of conditions on the keys is invalid | expected keys: 1; got keys: 0", func(c *Client, m map[string]*AttributeValue) error {
			_, err := c.BatchGetItem(ctx, &BatchGetItemInput{RequestItems: map[string]KeysAndAttributes{
				pinsTable: {Keys: []map[string]*AttributeValue{m}},
			}})

			return err
		})
	})
}

// BatchWriteItem answers every error with a nil output.
func TestBatchWriteItemAnswersAnErrorWithNoOutput(t *testing.T) {
	ctx := context.Background()
	put := func(id string) WriteRequest { return WriteRequest{PutRequest: &PutRequest{Item: lockTestKey(id)}} }

	manyPuts := make([]WriteRequest, 26)
	for i := range manyPuts {
		manyPuts[i] = put(string(rune('a' + i)))
	}

	arn := "arn:aws:dynamodb:us-east-1:000000000000:table/" + pinsTable

	tests := []struct {
		name    string
		arm     func(c *Client)
		input   *BatchWriteItemInput
		message string
	}{
		{
			name:    "a list without requests, by an ARN",
			input:   &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{arn: {}, pinsTable: {put("1")}}},
			message: "api error ValidationException: The batch write request list for a table cannot be null or empty: " + arn,
		},
		{
			name:    "a request with neither put nor delete",
			input:   &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{pinsTable: {put("1"), {}}}},
			message: "api error ValidationException: Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes | table: pins; request: 1",
		},
		{
			name:    "more than 25 requests",
			input:   &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{pinsTable: manyPuts}},
			message: "api error ValidationException: Too many items requested for the BatchWriteItem call | count: 26; limit: 25",
		},
		{
			name:    "an emulated failure",
			arm:     func(c *Client) { c.setFailureCondition(errors.New("emulated")) },
			input:   &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{pinsTable: {put("1")}}},
			message: "emulated",
		},
		{
			name:    "a missing table",
			input:   &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{"missing": {put("1")}}},
			message: "ResourceNotFoundException: Cannot do operations on a non-existent table | table: missing",
		},
		{
			name:    "a duplicate key",
			input:   &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{pinsTable: {put("1"), put("1")}}},
			message: "api error ValidationException: Provided list of item keys contains duplicates | table: pins; request: 1",
		},
		{
			name: "an invalid ReturnConsumedCapacity",
			input: &BatchWriteItemInput{
				ReturnConsumedCapacity: "BOGUS",
				RequestItems:           map[string][]WriteRequest{pinsTable: {put("1")}},
			},
			message: "api error ValidationException: 1 validation error detected: Value 'BOGUS' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := pinsClient(t)

			if tt.arm != nil {
				tt.arm(c)
			}

			out, err := c.BatchWriteItem(ctx, tt.input)
			require.EqualError(t, err, tt.message)
			require.Nil(t, out)
		})
	}
}

// The shape of what BatchGetItem answers: a table whose keys found nothing is answered with an empty
// list, the unprocessed keys are an empty map when there are none, and a table named twice, by its
// name and by its ARN, is answered once, under its name, with the options of its first entry by the
// order of the references (the ARN) and the keys of every entry that was left unprocessed.
func TestBatchGetItemAnswersByTheNameOfTheTable(t *testing.T) {
	ctx := context.Background()
	c := pinsClient(t)

	for _, id := range []string{"a", "c"} {
		_, err := c.PutItem(ctx, &PutItemInput{TableName: aws.String(pinsTable), Item: lockTestKey(id)})
		require.NoError(t, err)
	}

	out, err := c.BatchGetItem(ctx, &BatchGetItemInput{RequestItems: map[string]KeysAndAttributes{
		pinsTable: {Keys: []map[string]*AttributeValue{lockTestKey("zz")}},
	}})
	require.NoError(t, err)
	require.Equal(t, map[string][]map[string]*AttributeValue{pinsTable: {}}, out.Responses)
	require.NotNil(t, out.UnprocessedKeys)
	require.Empty(t, out.UnprocessedKeys)
	require.Nil(t, out.ConsumedCapacity)

	arn := "arn:aws:dynamodb:us-east-1:000000000000:table/" + pinsTable
	request := map[string]KeysAndAttributes{
		pinsTable: {Keys: []map[string]*AttributeValue{lockTestKey("a")}, ConsistentRead: aws.Bool(true)},
		arn:       {Keys: []map[string]*AttributeValue{lockTestKey("c"), lockTestKey("zz")}, ProjectionExpression: aws.String("id")},
	}

	out, err = c.BatchGetItem(ctx, &BatchGetItemInput{RequestItems: request})
	require.NoError(t, err)
	require.Equal(t, map[string][]map[string]*AttributeValue{pinsTable: {lockTestKey("c"), lockTestKey("a")}}, out.Responses)

	var seen []int

	c.setUnprocessedMatcher(pinsTable, func(n int, raw map[string]*AttributeValue) bool {
		seen = append(seen, n)

		return aws.ToString(raw["id"].S) != "zz"
	})

	out, err = c.BatchGetItem(ctx, &BatchGetItemInput{RequestItems: request, ReturnConsumedCapacity: "TOTAL"})
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2}, seen, "the keys of the entries of a table named twice are counted as one list")
	require.Equal(t, map[string][]map[string]*AttributeValue{pinsTable: {}}, out.Responses)
	require.Equal(t, map[string]KeysAndAttributes{pinsTable: {
		Keys:                 []map[string]*AttributeValue{lockTestKey("c"), lockTestKey("a")},
		ProjectionExpression: aws.String("id"),
	}}, out.UnprocessedKeys)
	require.Len(t, out.ConsumedCapacity, 1)
	require.Equal(t, pinsTable, out.ConsumedCapacity[0].TableName)
	require.InDelta(t, 0.5, aws.ToFloat64(out.ConsumedCapacity[0].CapacityUnits), 0)
}

// An unprocessed request keeps its place: the answer holds the requests the emulation left out, in
// the order of the request, under the name of the table whichever way the request wrote it.
func TestBatchWriteItemAnswersTheUnprocessedRequestsByName(t *testing.T) {
	c := pinsClient(t)

	arn := "arn:aws:dynamodb:us-east-1:000000000000:table/" + pinsTable
	put := func(id string) WriteRequest { return WriteRequest{PutRequest: &PutRequest{Item: lockTestKey(id)}} }

	var seen []int

	c.setUnprocessedMatcher(pinsTable, func(n int, raw map[string]*AttributeValue) bool {
		seen = append(seen, n)

		return aws.ToString(raw["id"].S) != "b"
	})

	out, err := c.BatchWriteItem(context.Background(), &BatchWriteItemInput{
		RequestItems: map[string][]WriteRequest{
			pinsTable: {put("a"), put("b")},
			arn:       {put("c")},
		},
	})
	require.NoError(t, err)
	// the entries of a table named twice are one list, by the order of the references: the ARN first
	require.Equal(t, map[string][]WriteRequest{pinsTable: {put("c"), put("a")}}, out.UnprocessedItems)
	require.Equal(t, []int{0, 1, 2}, seen)

	for id, stored := range map[string]bool{"a": false, "b": true, "c": false} {
		got, err := c.GetItem(context.Background(), &GetItemInput{TableName: aws.String(pinsTable), Key: lockTestKey(id)})
		require.NoError(t, err)
		require.Equal(t, stored, len(got.Item) > 0, id)
	}
}

// The matcher of a delete sees its Key, as the matcher of a put sees its Item.
func TestBatchWriteItemMatcherSeesTheKeyOfADelete(t *testing.T) {
	c := pinsClient(t)

	var seen []string

	c.setUnprocessedMatcher(pinsTable, func(_ int, raw map[string]*AttributeValue) bool {
		seen = append(seen, aws.ToString(raw["id"].S))

		return true
	})

	remove := WriteRequest{DeleteRequest: &DeleteRequest{Key: lockTestKey("a")}}

	out, err := c.BatchWriteItem(context.Background(), &BatchWriteItemInput{
		RequestItems: map[string][]WriteRequest{pinsTable: {remove}},
	})
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, seen)
	require.Equal(t, map[string][]WriteRequest{pinsTable: {remove}}, out.UnprocessedItems)
}
