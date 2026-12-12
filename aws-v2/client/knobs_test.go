package client

import (
	"context"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The knobs of the client. The engine tests hold what each knob does to the tables; these cases hold
// that the client hands each knob its arguments, with absolute answers.

func avString(v string) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberS{Value: v}
}

func putByID(t *testing.T, c FakeClient, table, id string) error {
	t.Helper()

	_, err := c.PutItem(context.Background(), &dynamodb.PutItemInput{
		TableName: aws.String(table), Item: map[string]dynamodbtypes.AttributeValue{"id": avString(id)},
	})

	return err
}

func scanCount(t *testing.T, c FakeClient, table string) int {
	t.Helper()

	out, err := c.Scan(context.Background(), &dynamodb.ScanInput{TableName: aws.String(table)})
	require.NoError(t, err)

	return int(out.Count)
}

// captureStdout runs fn and returns what it printed to the standard output. The tests that call it
// do not run in parallel.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()

	r, w, err := os.Pipe()
	require.NoError(t, err)

	stdout := os.Stdout
	os.Stdout = w

	printed := make(chan string, 1)

	go func() {
		raw, _ := io.ReadAll(r)
		_ = r.Close()
		printed <- string(raw)
	}()

	returned := false

	// If fn stops the test or panics, the pipe is still closed and the reader still ends.
	defer func() {
		os.Stdout = stdout

		if !returned {
			_ = w.Close()
			<-printed
		}
	}()

	fn()

	returned = true

	require.NoError(t, w.Close())

	return <-printed
}

// A table of the language interpreter prints "evaluating:" for each expression it evaluates once the
// debug mode is on. The mode reaches the tables that exist when ActivateDebug is called and the ones
// created after it.
func TestActivateDebugPrintsTheEvaluationOfTablesCreatedBeforeAndAfter(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	require.NoError(t, AddTable(ctx, c, "before", "id", ""))

	conditionalPut := func(table string) string {
		return captureStdout(t, func() {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String(table), Item: map[string]dynamodbtypes.AttributeValue{"id": avString(table)},
				ConditionExpression: aws.String("attribute_not_exists(id)"),
			})
			require.NoError(t, err)
		})
	}

	require.NotContains(t, conditionalPut("before"), "evaluating:", "no debug mode, no output")

	c.ActivateDebug()

	require.NoError(t, AddTable(ctx, c, "after", "id", ""))

	_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String("before"), Key: map[string]dynamodbtypes.AttributeValue{"id": avString("before")}})
	require.NoError(t, err)

	require.Contains(t, conditionalPut("before"), "evaluating:", "the table created before ActivateDebug")
	require.Contains(t, conditionalPut("after"), "evaluating:", "the table created after ActivateDebug")
}

// AddIndex creates a global secondary index, which DescribeTable lists.
func TestAddIndexIsListedByDescribeTable(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	require.NoError(t, AddTable(ctx, c, "pokemons", "hk", "rk"))
	require.NoError(t, AddIndex(ctx, c, "pokemons", "by-type", "type", "name"))

	out, err := c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("pokemons")})
	require.NoError(t, err)
	require.Len(t, out.Table.GlobalSecondaryIndexes, 1)
	require.Equal(t, "by-type", aws.ToString(out.Table.GlobalSecondaryIndexes[0].IndexName))
}

type foreignClient struct{ FakeClient }

func TestEveryKnobPanicsOnAClientThatIsNotOurs(t *testing.T) {
	foreign := foreignClient{}

	for name, knob := range map[string]func(){
		"EmulateFailure":             func() { EmulateFailure(foreign, FailureConditionNone) },
		"EmulateFailureForTable":     func() { EmulateFailureForTable(foreign, "t", FailureConditionNone) },
		"EmulateUnprocessedItems":    func() { EmulateUnprocessedItems(foreign, "t", nil) },
		"ClearUnprocessedItems":      func() { ClearUnprocessedItems(foreign) },
		"ActiveForceFailure":         func() { ActiveForceFailure(foreign) },
		"DeactiveForceFailure":       func() { DeactiveForceFailure(foreign) },
		"SetIndexActivationDelay":    func() { SetIndexActivationDelay(foreign, time.Second) },
		"SetClientRequestTokenClock": func() { SetClientRequestTokenClock(foreign, nil) },
		"SetItemCollectionMetrics":   func() { SetItemCollectionMetrics(foreign, nil) },
		"ClearTable":                 func() { _ = ClearTable(foreign, "t") },
	} {
		require.PanicsWithValue(t, name+": invalid client type", knob, name)
	}
}

func TestTheClientFailsTheTableTheIndexOrEverythingItIsToldTo(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	require.NoError(t, AddTable(ctx, c, "alpha", "id", ""))
	require.NoError(t, AddTable(ctx, c, "beta", "id", ""))
	require.NoError(t, AddIndex(ctx, c, "beta", "by-kind", "kind", ""))

	var internal *dynamodbtypes.InternalServerError

	EmulateFailureForTable(c, "alpha", FailureConditionInternalServerError)
	require.ErrorAs(t, putByID(t, c, "alpha", "1"), &internal)
	require.Equal(t, "emulated error", aws.ToString(internal.Message))
	require.NoError(t, putByID(t, c, "beta", "1"), "the failure is scoped to its table")

	EmulateFailureForTable(c, "alpha", FailureConditionNone)
	require.NoError(t, putByID(t, c, "alpha", "1"))

	// A failure scoped to an index fails a Query on that index, and not the table.
	EmulateFailureForTable(c, "beta", FailureConditionInternalServerError, "by-kind")
	require.NoError(t, putByID(t, c, "beta", "2"))

	_, err := c.Query(ctx, &dynamodb.QueryInput{
		TableName: aws.String("beta"), IndexName: aws.String("by-kind"),
		KeyConditionExpression:    aws.String("kind = :k"),
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":k": avString("x")},
	})
	require.ErrorAs(t, err, &internal)

	EmulateFailureForTable(c, "beta", FailureConditionNone, "by-kind")

	_, err = c.Query(ctx, &dynamodb.QueryInput{
		TableName: aws.String("beta"), IndexName: aws.String("by-kind"),
		KeyConditionExpression:    aws.String("kind = :k"),
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":k": avString("x")},
	})
	require.NoError(t, err, "the failure of the index clears")

	// The global failure fails the item operations and ListTables, and clears.
	EmulateFailure(c, FailureConditionInternalServerError)
	require.ErrorAs(t, putByID(t, c, "alpha", "2"), &internal)

	_, err = c.ListTables(ctx, &dynamodb.ListTablesInput{})
	require.ErrorAs(t, err, &internal)

	EmulateFailure(c, FailureConditionNone)

	listed, err := c.ListTables(ctx, &dynamodb.ListTablesInput{})
	require.NoError(t, err)
	require.Equal(t, []string{"alpha", "beta"}, listed.TableNames)

	// The deprecated pair answers with its own error.
	ActiveForceFailure(c)
	require.ErrorIs(t, putByID(t, c, "alpha", "3"), ErrForcedFailure)
	DeactiveForceFailure(c)
	require.NoError(t, putByID(t, c, "alpha", "3"))
}

func TestTheClientLeavesTheRequestsItIsToldToUnprocessed(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	require.NoError(t, AddTable(ctx, c, "alpha", "id", ""))

	batch := func() *dynamodb.BatchWriteItemOutput {
		var requests []dynamodbtypes.WriteRequest

		for _, id := range []string{"1", "2", "3"} {
			requests = append(requests, dynamodbtypes.WriteRequest{PutRequest: &dynamodbtypes.PutRequest{Item: map[string]dynamodbtypes.AttributeValue{"id": avString(id)}}})
		}

		out, err := c.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{"alpha": requests}})
		require.NoError(t, err)

		return out
	}

	EmulateUnprocessedItems(c, "alpha", func(n int, _ map[string]dynamodbtypes.AttributeValue) bool { return n == 1 })

	out := batch()
	require.Len(t, out.UnprocessedItems["alpha"], 1)
	require.Equal(t, avString("2"), out.UnprocessedItems["alpha"][0].PutRequest.Item["id"], "the request at index 1 is left unprocessed")
	require.Equal(t, 2, scanCount(t, c, "alpha"), "the other two are applied")

	ClearUnprocessedItems(c)

	require.Empty(t, batch().UnprocessedItems)
	require.Equal(t, 3, scanCount(t, c, "alpha"))

	EmulateUnprocessedItems(c, "alpha", func(int, map[string]dynamodbtypes.AttributeValue) bool { return true })
	require.Len(t, batch().UnprocessedItems["alpha"], 3)

	EmulateUnprocessedItems(c, "alpha", nil)
	require.Empty(t, batch().UnprocessedItems, "a nil predicate clears the table")
}

func TestTheClientReportsAnIndexAsCreatingForTheDelayItIsGiven(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	require.NoError(t, AddTable(ctx, c, "alpha", "id", ""))

	status := func(index string) dynamodbtypes.IndexStatus {
		require.NoError(t, AddIndex(ctx, c, "alpha", "by-"+index, index, ""))

		desc, err := c.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("alpha")})
		require.NoError(t, err)

		for _, gsi := range desc.Table.GlobalSecondaryIndexes {
			if aws.ToString(gsi.IndexName) == "by-"+index {
				return gsi.IndexStatus
			}
		}

		t.Fatalf("no index by-%s", index)

		return ""
	}

	require.Equal(t, dynamodbtypes.IndexStatusActive, status("one"), "no delay: active at once")

	SetIndexActivationDelay(c, time.Hour)
	require.Equal(t, dynamodbtypes.IndexStatusCreating, status("two"))
}

// The metrics of SetItemCollectionMetrics are the one state the client keeps outside the engine and
// its lock (#481): setting them while a BatchWriteItem reads them is no data race (go test -race).
func TestSetItemCollectionMetricsIsSafeWhileABatchWriteItemReadsThem(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	require.NoError(t, AddTable(ctx, c, "alpha", "id", ""))

	metrics := map[string][]dynamodbtypes.ItemCollectionMetrics{"alpha": {{SizeEstimateRangeGB: []float64{1}}}}

	var wg sync.WaitGroup

	for i := range 4 {
		wg.Add(2)

		go func() {
			defer wg.Done()

			SetItemCollectionMetrics(c, metrics)
			SetItemCollectionMetrics(c, nil)
		}()

		go func() {
			defer wg.Done()

			_, err := c.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				"alpha": {{PutRequest: &dynamodbtypes.PutRequest{Item: map[string]dynamodbtypes.AttributeValue{"id": avString(string(rune('a' + i)))}}}},
			}})
			assert.NoError(t, err)
		}()
	}

	wg.Wait()
}
