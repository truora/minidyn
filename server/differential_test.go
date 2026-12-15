package server

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/truora/minidyn/aws-v2/client"
)

// The two front ends of minidyn, aws-v2/client and server, duplicate their orchestration (#456).
// Only server has a parity net (the e2e tests run it); aws-v2 is covered by its own unit tests.
// This test is the net under both: it sends the same SDK request through the aws-v2 client and
// through Client, in process, and requires the same output and the same error for every step.
// The cases are tables of steps; a step runs on a fresh pair of clients that has run the steps
// before it, and the knobs (failure emulation, unprocessed items, the clocks) are steps too, set
// the same way on both. It lives in this package, and not in aws-v2/client, because it reads
// the server's own types: aws-v2/client does not import server, so there is no cycle.
//
// A difference between the two front ends is never skipped: it is a pinned step, which asserts
// that the front ends differ and says how. Fixing the difference fails the pin, which then has
// to be deleted on purpose, so the list below is the list of the differences today.

var bg = context.Background()

// result is what one front end answered to a step.
type result struct {
	out any
	err error
}

func call[T any](out T, err error) result { return result{out: out, err: err} }

// pin marks a known difference: why says what it is, check asserts it on the raw answers.
type pin struct {
	why   string
	check func(t *testing.T, fromAWS, fromServer result)
}

type step struct {
	name string
	run  func(f dfFront) result
}

type diffCase struct {
	name  string
	steps []step
}

// same reports whether both answers agree, as they are.
func same(a, s result) bool {
	return reflect.DeepEqual(a.out, s.out) && reflect.DeepEqual(a.err, s.err)
}

// settle sorts, in place, the members of every set the answer holds, in the output and in the
// items of an error: a set has no order, and each front end returns its members in the order of a
// map iteration. Nothing else of the answer is changed, not even a time.
func settle(r result) result {
	sortOutputSets(r.out)

	var failed *types.ConditionalCheckFailedException
	if errors.As(r.err, &failed) {
		sortSetsOf(failed.Item)
	}

	var canceled *types.TransactionCanceledException
	if errors.As(r.err, &canceled) {
		for _, reason := range canceled.CancellationReasons {
			sortSetsOf(reason.Item)
		}
	}

	return r
}

// foldEmptyLSI handles the one difference every description of a table without local secondary
// indexes carries: an empty, non-nil list of them on aws-v2 and none on server. It asserts it, then
// sets the aws-v2 list to nil so the rest of the description is compared as it is.
func foldEmptyLSI(t *testing.T, name string, a, s result) {
	t.Helper()

	da, ds := tableDescriptionOf(a.out), tableDescriptionOf(s.out)
	if da == nil || ds == nil || len(ds.LocalSecondaryIndexes) > 0 {
		return
	}

	assert.NotNil(t, da.LocalSecondaryIndexes, "%s: aws-v2 lists no local secondary indexes with an empty list", name)
	assert.Empty(t, da.LocalSecondaryIndexes, name)
	assert.Nil(t, ds.LocalSecondaryIndexes, "%s: server lists no local secondary indexes with nil", name)

	da.LocalSecondaryIndexes = nil
}

// TestKnownDifferencesMatchSteps keeps the list of pins from naming a step that no longer exists.
func TestKnownDifferencesMatchSteps(t *testing.T) {
	ids := map[string]bool{}

	for _, tc := range diffCases() {
		for _, st := range tc.steps {
			id := tc.name + "/" + st.name
			assert.False(t, ids[id], "the step id %q is used twice", id)

			ids[id] = true
		}
	}

	for id := range knownDifferences {
		assert.True(t, ids[id], "the pinned difference %q matches no step", id)
	}
}

func TestDifferential(t *testing.T) {
	for _, tc := range diffCases() {
		t.Run(tc.name, func(t *testing.T) {
			var fromAWS, fromServer dfFront = dfAWS{client.NewClient()}, dfServer{NewClient()}

			for _, st := range tc.steps {
				a, s := settle(st.run(fromAWS)), settle(st.run(fromServer))
				foldEmptyLSI(t, st.name, a, s)

				var pinned *pin

				if p, ok := knownDifferences[tc.name+"/"+st.name]; ok {
					pinned = &p
				}

				if pinned == nil {
					assert.Equal(t, a.out, s.out, "%s: output", st.name)
					assert.Equal(t, a.err, s.err, "%s: error", st.name)

					continue
				}

				assert.False(t, same(a, s), "%s: the front ends agree now, so the pinned difference is gone: %s", st.name, pinned.why)
				pinned.check(t, a, s)
			}
		})
	}
}

// sortSet sorts the members of a set, in place, and of the sets inside a list or a map.
func sortSet(v types.AttributeValue) {
	switch t := v.(type) {
	case *types.AttributeValueMemberSS:
		sort.Strings(t.Value)
	case *types.AttributeValueMemberNS:
		sort.Strings(t.Value)
	case *types.AttributeValueMemberBS:
		sort.Slice(t.Value, func(i, j int) bool { return bytes.Compare(t.Value[i], t.Value[j]) < 0 })
	case *types.AttributeValueMemberL:
		for _, e := range t.Value {
			sortSet(e)
		}
	case *types.AttributeValueMemberM:
		sortSetsOf(t.Value)
	}
}

func sortSetsOf(m map[string]types.AttributeValue) {
	for _, v := range m {
		sortSet(v)
	}
}

// sortOutputSets sorts the sets of the items an output holds, in place.
func sortOutputSets(out any) {
	for _, it := range itemsOf(out) {
		sortSetsOf(it)
	}
}

// itemsOf returns the items an output holds, none for a nil output.
func itemsOf(out any) []map[string]types.AttributeValue {
	if v := reflect.ValueOf(out); !v.IsValid() || (v.Kind() == reflect.Pointer && v.IsNil()) {
		return nil
	}

	switch o := out.(type) {
	case *dynamodb.PutItemOutput:
		return []map[string]types.AttributeValue{o.Attributes}
	case *dynamodb.GetItemOutput:
		return []map[string]types.AttributeValue{o.Item}
	case *dynamodb.UpdateItemOutput:
		return []map[string]types.AttributeValue{o.Attributes}
	case *dynamodb.DeleteItemOutput:
		return []map[string]types.AttributeValue{o.Attributes}
	case *dynamodb.QueryOutput:
		return o.Items
	case *dynamodb.ScanOutput:
		return o.Items
	case *dynamodb.BatchGetItemOutput:
		var items []map[string]types.AttributeValue
		for _, table := range o.Responses {
			items = append(items, table...)
		}

		return items
	case *dynamodb.TransactGetItemsOutput:
		var items []map[string]types.AttributeValue
		for _, r := range o.Responses {
			items = append(items, r.Item)
		}

		return items
	}

	return nil
}

// knownDifferences are the steps on which the two front ends differ today, by "case/step". Each
// asserts the difference, so that removing it from the code fails the test until the pin is
// removed on purpose. The differences come from #456's design study; nothing here is a bug the
// refactoring may fix without a decision, because users observe them.
var knownDifferences = map[string]pin{
	// PutItem: aws-v2 returns a non-nil, empty PutItemOutput along with an error that core
	// reports from Put (a key or expression the table rejects). server returns a nil output.
	"put and get/put without the sort key":                 errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"put and get/put with an invalid ReturnValues":         errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"put and get/put with a numeric key of the wrong type": errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"put and get/put with unused expression names":         errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"put and get/put with a bad condition":                 errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),

	// BatchWriteItem: the same, with an empty BatchWriteItemOutput, for every error of the call.
	"batch write/a duplicate key":                       errorWithEmptyOutput[dynamodb.BatchWriteItemOutput]("BatchWriteItem"),
	"batch write/a missing table":                       errorWithEmptyOutput[dynamodb.BatchWriteItemOutput]("BatchWriteItem"),
	"batch write/an item without its sort key":          errorWithEmptyOutput[dynamodb.BatchWriteItemOutput]("BatchWriteItem"),
	"batch write/an empty request":                      errorWithEmptyOutput[dynamodb.BatchWriteItemOutput]("BatchWriteItem"),
	"batch write/a request with neither put nor delete": errorWithEmptyOutput[dynamodb.BatchWriteItemOutput]("BatchWriteItem"),
	"batch write/no request items":                      errorWithEmptyOutput[dynamodb.BatchWriteItemOutput]("BatchWriteItem"),

	// An item that is not there: aws-v2 answers with an empty item map, server with a nil one. A
	// missing item is a nil map from core. server passes it through mapTypesMapToAttributeValue, which
	// keeps nil; aws-v2 wraps it in itemOrEmpty (aws-v2/client/minidyn.go, called by GetItem and
	// TransactGetItems), which turns a nil item into an empty map. sdkmap's EmptyAsNil mapping is only for the
	// Item of an error. The two are told apart in process by a nil check; this test does not say what
	// a caller over HTTP sees.
	"put and get/get a missing item": emptyItemWhereServerHasNone(func(o any) *map[string]types.AttributeValue { return &o.(*dynamodb.GetItemOutput).Item }),
	"transact get/items": emptyItemWhereServerHasNone(func(o any) *map[string]types.AttributeValue {
		return &o.(*dynamodb.TransactGetItemsOutput).Responses[1].Item
	}),
	// A write with an empty or a nil item that fails: both front ends return the same error, and
	// aws-v2 an empty output along with it, as above.
	"empty maps/put with an empty item":         errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"empty maps/put with a nil item":            errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"empty maps/batch write with an empty item": errorWithEmptyOutput[dynamodb.BatchWriteItemOutput]("BatchWriteItem"),
	"empty maps/batch write with an empty key":  errorWithEmptyOutput[dynamodb.BatchWriteItemOutput]("BatchWriteItem"),

	"transact write/and nothing was written": emptyItemWhereServerHasNone(func(o any) *map[string]types.AttributeValue { return &o.(*dynamodb.GetItemOutput).Item }),

	// A request without a TableName: both reject it with a ValidationException, with another text.
	"nil table name/update table": nilTableName(),
	"nil table name/describe":     nilTableName(),
	"nil table name/delete table": nilTableName(),
	"nil table name/put":          nilTableName(),
	"nil table name/get":          nilTableName(),
	"nil table name/update":       nilTableName(),
	"nil table name/delete":       nilTableName(),
	"nil table name/query":        nilTableName(),
	"nil table name/scan":         nilTableName(),

	// PutItem returns an empty output along with the error of a failed condition, and of the
	// invalid values of the Return* parameters, on aws-v2; server returns nil.
	"return parameters/put with a failing condition":                            errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"return parameters/put with a failing condition returning the item":         errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"return parameters/put with an invalid ReturnConsumedCapacity":              errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"return parameters/put with an invalid ReturnValuesOnConditionCheckFailure": errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"attribute kinds/put an empty set":                                          errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"attribute kinds/put a set with a duplicate":                                errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"attribute kinds/put an item with a nil attribute":                          errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"attribute kinds/put nil set, list and map members":                         errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"attribute kinds/put an empty binary key":                                   errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"attribute kinds/put an empty string key":                                   errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"legacy parameters/put with Expected":                                       errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"legacy parameters/put with Expected and a value":                           errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"legacy parameters/put with Expected, a comparison and OR":                  errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"legacy parameters/put with Expected and a condition expression":            errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"item parameters/put with a ConditionalOperator alone":                      errorWithEmptyOutput[dynamodb.PutItemOutput]("PutItem"),
	"local secondary indexes/create with a local secondary index":               awsNeverReportsLSIItemCount(0),
	"local secondary indexes/describe it":                                       awsNeverReportsLSIItemCount(0),
	"local secondary indexes/describe after the puts":                           awsNeverReportsLSIItemCount(4),
}

const (
	nilTableNameFromAWS    = "Invalid table/index name.  Table/index names must be between 3 and 255 characters long, and may contain only the characters a-z, A-Z, 0-9, '_', '-', and '.'"
	nilTableNameFromServer = "Value null at 'tableName' failed to satisfy constraint: Member must not be null"
)

// nilTableName pins a request without a TableName: both answer with no output and the same
// ValidationException, with the text of DynamoDB Local's table-name check on aws-v2 and the text
// of the wire constraint on server. The errors are the same once that one message is copied.
func nilTableName() pin {
	return pin{
		why: "a nil TableName is told apart by the message of the ValidationException",
		check: func(t *testing.T, fromAWS, fromServer result) {
			t.Helper()

			assert.Nil(t, fromAWS.out, "aws-v2 returns no output")
			assert.Nil(t, fromServer.out, "server returns no output")

			var a, s *smithy.GenericAPIError

			if !assert.ErrorAs(t, fromAWS.err, &a) || !assert.ErrorAs(t, fromServer.err, &s) {
				return
			}

			assert.Equal(t, nilTableNameFromAWS, a.Message)
			assert.Equal(t, nilTableNameFromServer, s.Message)

			copied := *s
			copied.Message = a.Message
			assert.Equal(t, *a, copied, "the errors are otherwise the same")
		},
	}
}

// awsNeverReportsLSIItemCount pins the description of a table with a local secondary index: aws-v2
// never reports the ItemCount of the index (nil), while server reports the number of items the
// index holds, serverCount. Nothing else of the descriptions differs.
func awsNeverReportsLSIItemCount(serverCount int64) pin {
	return pin{
		why: "aws-v2 never reports the ItemCount of a local secondary index; server does",
		check: func(t *testing.T, fromAWS, fromServer result) {
			t.Helper()

			assert.NoError(t, fromAWS.err)
			assert.NoError(t, fromServer.err)

			a, s := tableDescriptionOf(fromAWS.out), tableDescriptionOf(fromServer.out)
			if !assert.NotNil(t, a) || !assert.NotNil(t, s) {
				return
			}

			if assert.Len(t, a.LocalSecondaryIndexes, 1) && assert.Len(t, s.LocalSecondaryIndexes, 1) {
				assert.Nil(t, a.LocalSecondaryIndexes[0].ItemCount)
				assert.Equal(t, serverCount, aws.ToInt64(s.LocalSecondaryIndexes[0].ItemCount))
				assert.NotNil(t, s.LocalSecondaryIndexes[0].ItemCount)

				s.LocalSecondaryIndexes[0].ItemCount = nil
				assert.Equal(t, a, s, "nothing else differs")
			}
		},
	}
}

func tableDescriptionOf(out any) *types.TableDescription {
	switch o := out.(type) {
	case *dynamodb.CreateTableOutput:
		if o != nil {
			return o.TableDescription
		}
	case *dynamodb.UpdateTableOutput:
		if o != nil {
			return o.TableDescription
		}
	case *dynamodb.DescribeTableOutput:
		if o != nil {
			return o.Table
		}
	case *dynamodb.DeleteTableOutput:
		if o != nil {
			return o.TableDescription
		}
	}

	return nil
}

// errorWithEmptyOutput pins a call that fails with the same error on both front ends but, on
// aws-v2, returns a non-nil zero output where server returns nil.
func errorWithEmptyOutput[T any](op string) pin {
	return pin{
		why: op + " returns a non-nil empty output with an error on aws-v2 and nil on server",
		check: func(t *testing.T, fromAWS, fromServer result) {
			t.Helper()

			assert.Error(t, fromAWS.err)
			assert.Equal(t, fromAWS.err, fromServer.err, "the same error")
			assert.Equal(t, new(T), fromAWS.out, "aws-v2 returns an empty output")
			assert.Nil(t, fromServer.out, "server returns no output")
		},
	}
}

// emptyItemWhereServerHasNone pins an item that was not found: an empty, non-nil map on aws-v2
// and a nil map on server. Everything else of the answers is the same.
func emptyItemWhereServerHasNone(item func(out any) *map[string]types.AttributeValue) pin {
	return pin{
		why: "a missing item is an empty map on aws-v2 and a nil map on server",
		check: func(t *testing.T, fromAWS, fromServer result) {
			t.Helper()

			assert.NoError(t, fromAWS.err)
			assert.NoError(t, fromServer.err)

			a, s := item(fromAWS.out), item(fromServer.out)
			assert.NotNil(t, *a)
			assert.Empty(t, *a)
			assert.Nil(t, *s)

			// with that one difference removed, the whole outputs are the same
			*a = nil
			assert.Equal(t, fromAWS.out, fromServer.out)
		},
	}
}

const (
	tbl          = "users"
	tbl2         = "orders"
	gsiG         = "by-g"
	unknownTable = "missing"
)

func avS(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }
func avN(v string) types.AttributeValue { return &types.AttributeValueMemberN{Value: v} }

func avs(kv ...any) map[string]types.AttributeValue {
	m := map[string]types.AttributeValue{}

	for i := 0; i < len(kv); i += 2 {
		m[kv[i].(string)] = kv[i+1].(types.AttributeValue)
	}

	return m
}

func key(pk, sk string) map[string]types.AttributeValue { return avs("pk", avS(pk), "sk", avS(sk)) }

// user is an item with a string set, a map and a number besides its keys. A set has no order, so
// settle sorts the members of every set of an output before the comparison.
func user(pk, sk, g string, n string) map[string]types.AttributeValue {
	return avs("pk", avS(pk), "sk", avS(sk), "g", avS(g), "n", avN(n),
		"tags", &types.AttributeValueMemberSS{Value: []string{"t1", "t2", "t3"}},
		"info", &types.AttributeValueMemberM{Value: avs("city", avS("Cali"), "ok", &types.AttributeValueMemberBOOL{Value: true})})
}

func tableIn(name string) *dynamodb.CreateTableInput {
	return &dynamodb.CreateTableInput{
		TableName: aws.String(name),
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange},
		},
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("g"), AttributeType: types.ScalarAttributeTypeS},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{{
			IndexName: aws.String(gsiG),
			KeySchema: []types.KeySchemaElement{
				{AttributeName: aws.String("g"), KeyType: types.KeyTypeHash},
				{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange},
			},
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
		}},
		BillingMode: types.BillingModePayPerRequest,
	}
}

const lsiN = "by-n"

// tableWithLSI is tableIn with a local secondary index on n, a number.
func tableWithLSI(name string) *dynamodb.CreateTableInput {
	in := tableIn(name)
	in.AttributeDefinitions = append(in.AttributeDefinitions, types.AttributeDefinition{AttributeName: aws.String("n"), AttributeType: types.ScalarAttributeTypeN})
	in.LocalSecondaryIndexes = []types.LocalSecondaryIndex{{
		IndexName: aws.String(lsiN),
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("n"), KeyType: types.KeyTypeRange},
		},
		Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
	}}

	return in
}

// The step constructors: each takes the request as a function so that every front end gets a
// request of its own, which matters because the aws-v2 client writes to the request it is given
// (see Query's ScanIndexForward, #460).

func createT(name string, in func() *dynamodb.CreateTableInput) step {
	return step{name: name, run: func(a dfFront) result { return call(a.CreateTable(bg, in())) }}
}

func updateT(name string, in func() *dynamodb.UpdateTableInput) step {
	return step{name: name, run: func(a dfFront) result { return call(a.UpdateTable(bg, in())) }}
}

func describeT(name, table string) step {
	return step{name: name, run: func(a dfFront) result {
		return call(a.DescribeTable(bg, &dynamodb.DescribeTableInput{TableName: aws.String(table)}))
	}}
}

func deleteT(name, table string) step {
	return step{name: name, run: func(a dfFront) result {
		return call(a.DeleteTable(bg, &dynamodb.DeleteTableInput{TableName: aws.String(table)}))
	}}
}

func listT(name string, in func() *dynamodb.ListTablesInput) step {
	return step{name: name, run: func(a dfFront) result { return call(a.ListTables(bg, in())) }}
}

func put(name string, in func() *dynamodb.PutItemInput) step {
	return step{name: name, run: func(a dfFront) result { return call(a.PutItem(bg, in())) }}
}

func get(name string, in func() *dynamodb.GetItemInput) step {
	return step{name: name, run: func(a dfFront) result { return call(a.GetItem(bg, in())) }}
}

func upd(name string, in func() *dynamodb.UpdateItemInput) step {
	return step{name: name, run: func(a dfFront) result { return call(a.UpdateItem(bg, in())) }}
}

func del(name string, in func() *dynamodb.DeleteItemInput) step {
	return step{name: name, run: func(a dfFront) result { return call(a.DeleteItem(bg, in())) }}
}

func query(name string, in func() *dynamodb.QueryInput) step {
	return step{name: name, run: func(a dfFront) result { return call(a.Query(bg, in())) }}
}

func scan(name string, in func() *dynamodb.ScanInput) step {
	return step{name: name, run: func(a dfFront) result { return call(a.Scan(bg, in())) }}
}

func bget(name string, in func() *dynamodb.BatchGetItemInput) step {
	return step{name: name, run: func(a dfFront) result { return call(a.BatchGetItem(bg, in())) }}
}

func bwrite(name string, in func() *dynamodb.BatchWriteItemInput) step {
	return step{name: name, run: func(a dfFront) result { return call(a.BatchWriteItem(bg, in())) }}
}

func tget(name string, in func() *dynamodb.TransactGetItemsInput) step {
	return step{name: name, run: func(a dfFront) result { return call(a.TransactGetItems(bg, in())) }}
}

func twrite(name string, in func() *dynamodb.TransactWriteItemsInput) step {
	return step{name: name, run: func(a dfFront) result { return call(a.TransactWriteItems(bg, in())) }}
}

// seed creates the users table and five items: pk a has three, pk b has two.
func seed() []step {
	steps := []step{createT("create users", func() *dynamodb.CreateTableInput { return tableIn(tbl) })}

	for i, it := range []struct{ pk, sk, g, n string }{
		{"a", "1", "x", "10"}, {"a", "2", "y", "20"}, {"a", "3", "x", "30"}, {"b", "1", "y", "40"}, {"b", "2", "x", "50"},
	} {
		steps = append(steps, put("seed "+string(rune('0'+i)), func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user(it.pk, it.sk, it.g, it.n)}
		}))
	}

	return steps
}

// with is seed followed by the steps of one case.
func with(steps ...step) []step { return append(seed(), steps...) }

func diffCases() []diffCase {
	return []diffCase{
		{name: "tables", steps: tableSteps()},
		{name: "empty maps", steps: emptySteps()},
		{name: "failure emulation", steps: knobSteps()},
		{name: "unprocessed items", steps: unprocessedSteps()},
		{name: "request token clock", steps: clockSteps()},
		{name: "index activation delay", steps: indexDelaySteps()},
		{name: "clear table", steps: clearTableSteps()},
		{name: "table ARNs", steps: arnSteps()},
		{name: "nil table name", steps: nilTableNameSteps()},
		{name: "return parameters", steps: returnParameterSteps()},
		{name: "attribute kinds", steps: attributeKindSteps()},
		{name: "local secondary indexes", steps: lsiSteps()},
		{name: "select", steps: selectSteps()},
		{name: "index lifecycle", steps: gsiLifecycleSteps()},
		{name: "legacy parameters", steps: legacySteps()},
		{name: "put and get", steps: putGetSteps()},
		{name: "update", steps: updateSteps()},
		{name: "delete", steps: deleteSteps()},
		{name: "query", steps: querySteps()},
		{name: "scan", steps: scanSteps()},
		{name: "batch get", steps: batchGetSteps()},
		{name: "batch write", steps: batchWriteSteps()},
		{name: "transact get", steps: transactGetSteps()},
		{name: "transact write", steps: transactWriteSteps()},
		{name: "table settings", steps: dfSettingSteps()},
		{name: "item parameters", steps: dfItemParameterSteps()},
		{name: "list tables", steps: dfListTablesSteps()},
		{name: "search parameters", steps: dfSearchSteps()},
		{name: "batch get parameters", steps: dfBatchGetSteps()},
		{name: "transaction parameters", steps: dfTransactSteps()},
	}
}

// emptySteps send an empty map, {} and not nil, as the ExpressionAttributeValues, Item and Key of
// every operation that takes one. The aws-v2 client maps an empty ExpressionAttributeValues to a
// non-nil empty map when it validates a transaction (mapValuesKeepEmpty) and to nil when it runs
// it (mapDynamoToTypesMapItem), so what a caller sees depends on the check that comes first.
// TestEmptyMapsAreAnsweredAsToday pins the answers.
func emptySteps() []step {
	none := func() map[string]types.AttributeValue { return map[string]types.AttributeValue{} }
	notExists := aws.String("attribute_not_exists(pk)")
	tg := func(key map[string]types.AttributeValue) types.TransactGetItem {
		return types.TransactGetItem{Get: &types.Get{TableName: aws.String(tbl), Key: key}}
	}

	return with(
		put("put with empty values", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("e", "1", "z", "1"), ConditionExpression: notExists, ExpressionAttributeValues: none(),
			}
		}),
		put("put with nil values", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user("e", "2", "z", "1"), ConditionExpression: notExists}
		}),
		put("put with an empty item", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: none()}
		}),
		put("put with a nil item", func() *dynamodb.PutItemInput { return &dynamodb.PutItemInput{TableName: aws.String(tbl)} }),
		get("get with an empty key", func() *dynamodb.GetItemInput { return &dynamodb.GetItemInput{TableName: aws.String(tbl), Key: none()} }),
		get("get with a nil key", func() *dynamodb.GetItemInput { return &dynamodb.GetItemInput{TableName: aws.String(tbl)} }),
		upd("update with empty values", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("REMOVE tags"), ExpressionAttributeValues: none(),
			}
		}),
		upd("update with an empty key", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{TableName: aws.String(tbl), Key: none(), UpdateExpression: aws.String("REMOVE tags")}
		}),
		del("delete with empty values", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), ConditionExpression: aws.String("attribute_exists(pk)"), ExpressionAttributeValues: none(),
			}
		}),
		del("delete with an empty key", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{TableName: aws.String(tbl), Key: none()}
		}),
		query("query with empty values", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: none()}
		}),
		scan("scan with empty values", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), FilterExpression: aws.String("attribute_exists(pk)"), ExpressionAttributeValues: none()}
		}),
		bget("batch get with an empty key", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				tbl: {Keys: []map[string]types.AttributeValue{none()}},
			}}
		}),
		bwrite("batch write with an empty item", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
				tbl: {{PutRequest: &types.PutRequest{Item: none()}}},
			}}
		}),
		bwrite("batch write with an empty key", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
				tbl: {{DeleteRequest: &types.DeleteRequest{Key: none()}}},
			}}
		}),
		tget("transact get with an empty key", func() *dynamodb.TransactGetItemsInput {
			return &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{tg(none())}}
		}),
		twrite("transact put with an empty item", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: aws.String(tbl), Item: none()}},
			}}
		}),
		twrite("transact put with empty values", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{
					TableName: aws.String(tbl), Item: user("e", "3", "z", "1"), ConditionExpression: notExists, ExpressionAttributeValues: none(),
				}},
			}}
		}),
		twrite("transact update with an empty key", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Update: &types.Update{TableName: aws.String(tbl), Key: none(), UpdateExpression: aws.String("REMOVE tags")}},
			}}
		}),
		twrite("transact update with empty values", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Update: &types.Update{
					TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("REMOVE tags"), ExpressionAttributeValues: none(),
				}},
			}}
		}),
		twrite("transact delete with an empty key", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Delete: &types.Delete{TableName: aws.String(tbl), Key: none()}},
			}}
		}),
		twrite("transact delete with empty values", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Delete: &types.Delete{
					TableName: aws.String(tbl), Key: key("a", "1"), ConditionExpression: aws.String("attribute_exists(pk)"), ExpressionAttributeValues: none(),
				}},
			}}
		}),
		twrite("transact check with an empty key", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{ConditionCheck: &types.ConditionCheck{
					TableName: aws.String(tbl), Key: none(), ConditionExpression: aws.String("attribute_exists(pk)"),
				}},
			}}
		}),
		twrite("transact check with empty values", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{ConditionCheck: &types.ConditionCheck{
					TableName: aws.String(tbl), Key: key("a", "1"), ConditionExpression: aws.String("attribute_exists(pk)"), ExpressionAttributeValues: none(),
				}},
			}}
		}),
	)
}

// emptyMapAnswers is what a caller of either front end sees when it sends an empty map, by step
// of emptySteps: the text the error contains, or "" when the call succeeds. It pins the behavior
// users have today, which the code reaches through two mappings of an empty ExpressionAttributeValues
// (kept empty to validate a transaction, turned into nil to run it, aws-v2 only) and through
// validation that runs first, so only the first of them is ever seen.
var emptyMapAnswers = map[string]string{
	"put with empty values":             "ExpressionAttributeValues must not be empty",
	"put with nil values":               "",
	"put with an empty item":            "One of the required keys was not given a value",
	"put with a nil item":               "One of the required keys was not given a value",
	"get with an empty key":             "The number of conditions on the keys is invalid",
	"get with a nil key":                "The number of conditions on the keys is invalid",
	"update with empty values":          "ExpressionAttributeValues must not be empty",
	"update with an empty key":          "The number of conditions on the keys is invalid",
	"delete with empty values":          "ExpressionAttributeValues must not be empty",
	"delete with an empty key":          "The number of conditions on the keys is invalid",
	"query with empty values":           "ExpressionAttributeValues must not be empty",
	"scan with empty values":            "ExpressionAttributeValues must not be empty",
	"batch get with an empty key":       "The number of conditions on the keys is invalid",
	"batch write with an empty item":    "Item to put in PutItem cannot be null",
	"batch write with an empty key":     "The number of conditions on the keys is invalid",
	"transact get with an empty key":    "The number of conditions on the keys is invalid",
	"transact put with an empty item":   "One of the required keys was not given a value",
	"transact put with empty values":    "ExpressionAttributeValues must not be empty",
	"transact update with an empty key": "The number of conditions on the keys is invalid",
	"transact update with empty values": "ExpressionAttributeValues must not be empty",
	"transact delete with an empty key": "The number of conditions on the keys is invalid",
	"transact delete with empty values": "ExpressionAttributeValues must not be empty",
	"transact check with an empty key":  "The number of conditions on the keys is invalid",
	"transact check with empty values":  "ExpressionAttributeValues must not be empty",
}

func TestEmptyMapsAreAnsweredAsToday(t *testing.T) {
	fronts := map[string]dfFront{"aws-v2": dfAWS{client.NewClient()}, "server": dfServer{NewClient()}}

	for name, front := range fronts {
		t.Run(name, func(t *testing.T) {
			used := map[string]bool{}

			for _, st := range emptySteps() {
				want, isEmptyCase := emptyMapAnswers[st.name]
				used[st.name] = true
				res := st.run(front)

				if !isEmptyCase {
					assert.NoError(t, res.err, "the setup step %q", st.name)

					continue
				}

				if want == "" {
					assert.NoError(t, res.err, st.name)

					continue
				}

				assert.ErrorContains(t, res.err, want, st.name)
			}

			for answer := range emptyMapAnswers {
				assert.True(t, used[answer], "the answer %q matches no step of emptySteps", answer)
			}
		})
	}
}

func tableSteps() []step {
	return []step{
		createT("create", func() *dynamodb.CreateTableInput { return tableIn(tbl) }),
		createT("create again", func() *dynamodb.CreateTableInput { return tableIn(tbl) }),
		createT("create with a short name", func() *dynamodb.CreateTableInput { return tableIn("ab") }),
		createT("create without a key", func() *dynamodb.CreateTableInput {
			in := tableIn(tbl2)
			in.KeySchema = nil

			return in
		}),
		createT("create provisioned", func() *dynamodb.CreateTableInput {
			in := tableIn(tbl2)
			in.BillingMode = types.BillingModeProvisioned
			in.ProvisionedThroughput = &types.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(5), WriteCapacityUnits: aws.Int64(5)}

			return in
		}),
		createT("create with an attribute that has no type", func() *dynamodb.CreateTableInput {
			in := tableIn(tbl2)
			in.AttributeDefinitions[0].AttributeType = ""

			return in
		}),
		updateT("update with no index updates", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(tbl)}
		}),
		updateT("update with an empty list of index updates", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(tbl), GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{}}
		}),
		updateT("update with an index update that has no action", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(tbl), GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{{}}}
		}),
		describeT("describe", tbl),
		describeT("describe a missing table", unknownTable),
		listT("list", func() *dynamodb.ListTablesInput { return &dynamodb.ListTablesInput{} }),
		listT("list one", func() *dynamodb.ListTablesInput { return &dynamodb.ListTablesInput{Limit: aws.Int32(1)} }),
		updateT("update deletion protection", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(tbl), DeletionProtectionEnabled: aws.Bool(true)}
		}),
		updateT("update a missing table", func() *dynamodb.UpdateTableInput {
			return &dynamodb.UpdateTableInput{TableName: aws.String(unknownTable), DeletionProtectionEnabled: aws.Bool(true)}
		}),
		deleteT("delete a protected table", tbl),
		deleteT("delete a missing table", unknownTable),
		deleteT("delete", tbl2),
		describeT("describe a deleted table", tbl2),
		listT("list after delete", func() *dynamodb.ListTablesInput { return &dynamodb.ListTablesInput{} }),
	}
}

func putGetSteps() []step {
	return with(
		get("get", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{TableName: aws.String(tbl), Key: key("a", "1")}
		}),
		get("get with a projection", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"),
				ProjectionExpression: aws.String("#c, n"), ExpressionAttributeNames: map[string]string{"#c": "info"},
			}
		}),
		get("get a missing item", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{TableName: aws.String(tbl), Key: key("zz", "1")}
		}),
		get("get from a missing table", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{TableName: aws.String(unknownTable), Key: key("a", "1")}
		}),
		get("get with a partial key", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{TableName: aws.String(tbl), Key: avs("pk", avS("a"))}
		}),
		get("get consumed capacity", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{TableName: aws.String(tbl), Key: key("a", "1"), ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes}
		}),
		put("put a new item", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user("c", "1", "z", "1")}
		}),
		put("overwrite returning the old item", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user("a", "1", "x", "11"), ReturnValues: types.ReturnValueAllOld}
		}),
		put("put returning old on a new item", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user("d", "1", "z", "1"), ReturnValues: types.ReturnValueAllOld}
		}),
		put("put with a condition that holds", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("e", "1", "z", "1"),
				ConditionExpression: aws.String("attribute_not_exists(pk)"),
			}
		}),
		put("put without the sort key", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: avs("pk", avS("f"))}
		}),
		put("put in a missing table", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(unknownTable), Item: user("a", "1", "x", "1")}
		}),
		put("put with an invalid ReturnValues", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user("a", "1", "x", "1"), ReturnValues: "BOGUS"}
		}),
		put("put with a numeric key of the wrong type", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: avs("pk", avN("1"), "sk", avS("1"))}
		}),
		put("put with consumed capacity", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("g", "1", "z", "1"), ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal,
			}
		}),
		put("put with unused expression names", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{
				TableName: aws.String(tbl), Item: user("h", "1", "z", "1"),
				ConditionExpression: aws.String("attribute_not_exists(pk)"), ExpressionAttributeNames: map[string]string{"#x": "y"},
			}
		}),
		put("put with a bad condition", func() *dynamodb.PutItemInput {
			return &dynamodb.PutItemInput{TableName: aws.String(tbl), Item: user("h", "2", "z", "1"), ConditionExpression: aws.String("pk =")}
		}),
		get("get what was put", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{TableName: aws.String(tbl), Key: key("c", "1")}
		}),
	)
}

func updateSteps() []step {
	return with(
		upd("set and add", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("SET #c = :c ADD n :one REMOVE tags"),
				ExpressionAttributeNames:  map[string]string{"#c": "city"},
				ExpressionAttributeValues: map[string]types.AttributeValue{":c": avS("Bogota"), ":one": avN("1")},
				ReturnValues:              types.ReturnValueAllNew,
			}
		}),
		upd("updated old", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("SET n = n + :one"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":one": avN("1")}, ReturnValues: types.ReturnValueUpdatedOld,
			}
		}),
		upd("creates a missing item", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("new", "1"), UpdateExpression: aws.String("SET n = :n"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":n": avN("1")}, ReturnValues: types.ReturnValueAllNew,
			}
		}),
		upd("condition fails", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("SET n = :n"),
				ConditionExpression:       aws.String("n > :big"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":n": avN("1"), ":big": avN("1000")},
			}
		}),
		upd("condition fails returning the item", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("SET n = :n"),
				ConditionExpression:                 aws.String("n > :big"),
				ExpressionAttributeValues:           map[string]types.AttributeValue{":n": avN("1"), ":big": avN("1000")},
				ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
			}
		}),
		upd("a missing table", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(unknownTable), Key: key("a", "1"), UpdateExpression: aws.String("SET n = :n"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":n": avN("1")},
			}
		}),
		upd("a bad expression", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("SET")}
		}),
		upd("changing a key", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("SET pk = :n"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":n": avS("q")},
			}
		}),
		upd("an undefined value", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("SET n = :n"),
			}
		}),
		upd("consumed capacity", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "2"), UpdateExpression: aws.String("SET n = :n"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":n": avN("2")},
				ReturnConsumedCapacity:    types.ReturnConsumedCapacityTotal,
			}
		}),
		upd("moves an item between index keys", func() *dynamodb.UpdateItemInput {
			return &dynamodb.UpdateItemInput{
				TableName: aws.String(tbl), Key: key("a", "3"), UpdateExpression: aws.String("SET g = :g"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":g": avS("y")},
			}
		}),
		query("the index sees the move", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), IndexName: aws.String(gsiG), KeyConditionExpression: aws.String("g = :g"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":g": avS("y")},
			}
		}),
	)
}

func deleteSteps() []step {
	return with(
		del("delete returning the old item", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{TableName: aws.String(tbl), Key: key("a", "1"), ReturnValues: types.ReturnValueAllOld}
		}),
		del("delete it again", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{TableName: aws.String(tbl), Key: key("a", "1"), ReturnValues: types.ReturnValueAllOld}
		}),
		del("delete with a failing condition", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{
				TableName: aws.String(tbl), Key: key("a", "2"), ConditionExpression: aws.String("n = :n"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":n": avN("999")},
			}
		}),
		del("delete with a condition that holds", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{
				TableName: aws.String(tbl), Key: key("a", "2"), ConditionExpression: aws.String("n = :n"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":n": avN("20")},
			}
		}),
		del("delete from a missing table", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{TableName: aws.String(unknownTable), Key: key("a", "1")}
		}),
		del("delete with a partial key", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{TableName: aws.String(tbl), Key: avs("pk", avS("a"))}
		}),
		del("delete with consumed capacity", func() *dynamodb.DeleteItemInput {
			return &dynamodb.DeleteItemInput{TableName: aws.String(tbl), Key: key("a", "3"), ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal}
		}),
	)
}

func querySteps() []step {
	names := func() map[string]string { return map[string]string{"#st": "n"} }

	return with(
		query("partition", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":p": avS("a")},
			}
		}),
		query("partition and a sort key range", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p AND sk BETWEEN :lo AND :hi"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":p": avS("a"), ":lo": avS("1"), ":hi": avS("2")},
			}
		}),
		query("descending with a limit and a page", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":p": avS("a")},
				ScanIndexForward:          aws.Bool(false), Limit: aws.Int32(2),
			}
		}),
		query("the next page", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":p": avS("a")},
				ExclusiveStartKey:         key("a", "2"),
			}
		}),
		query("filter and projection", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
				FilterExpression:          aws.String("#st > :min"),
				ProjectionExpression:      aws.String("sk, #st"),
				ExpressionAttributeNames:  names(),
				ExpressionAttributeValues: map[string]types.AttributeValue{":p": avS("a"), ":min": avN("15")},
			}
		}),
		query("select count", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"), Select: types.SelectCount,
				ExpressionAttributeValues: map[string]types.AttributeValue{":p": avS("a")},
			}
		}),
		query("a partition with no items", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":p": avS("nobody")},
			}
		}),
		query("the index", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), IndexName: aws.String(gsiG), KeyConditionExpression: aws.String("g = :g"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":g": avS("x")}, ReturnConsumedCapacity: types.ReturnConsumedCapacityIndexes,
			}
		}),
		query("a missing index", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), IndexName: aws.String("nope"), KeyConditionExpression: aws.String("g = :g"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":g": avS("x")},
			}
		}),
		query("a missing table", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(unknownTable), KeyConditionExpression: aws.String("pk = :p"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":p": avS("a")},
			}
		}),
		query("without a key condition", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{TableName: aws.String(tbl)}
		}),
		query("a condition on a non key", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("n = :n"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":n": avN("10")},
			}
		}),
		query("a key of the wrong type", func() *dynamodb.QueryInput {
			return &dynamodb.QueryInput{
				TableName: aws.String(tbl), KeyConditionExpression: aws.String("pk = :p"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":p": avN("1")},
			}
		}),
	)
}

func scanSteps() []step {
	return with(
		scan("everything", func() *dynamodb.ScanInput { return &dynamodb.ScanInput{TableName: aws.String(tbl)} }),
		scan("a filter", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{
				TableName: aws.String(tbl), FilterExpression: aws.String("g = :g"),
				ExpressionAttributeValues: map[string]types.AttributeValue{":g": avS("x")},
			}
		}),
		scan("a limit", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), Limit: aws.Int32(2)}
		}),
		scan("the next page", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), Limit: aws.Int32(2), ExclusiveStartKey: key("a", "2")}
		}),
		scan("select count", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), Select: types.SelectCount}
		}),
		scan("segments", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), Segment: aws.Int32(0), TotalSegments: aws.Int32(2)}
		}),
		scan("the index", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), IndexName: aws.String(gsiG)}
		}),
		scan("a projection", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), ProjectionExpression: aws.String("pk, sk")}
		}),
		scan("a missing table", func() *dynamodb.ScanInput { return &dynamodb.ScanInput{TableName: aws.String(unknownTable)} }),
		scan("a bad filter", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), FilterExpression: aws.String("g =")}
		}),
		scan("consumed capacity", func() *dynamodb.ScanInput {
			return &dynamodb.ScanInput{TableName: aws.String(tbl), ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal}
		}),
	)
}

func batchGetSteps() []step {
	return with(
		bget("keys", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				tbl: {Keys: []map[string]types.AttributeValue{key("a", "1"), key("b", "2"), key("zz", "9")}},
			}}
		}),
		bget("a projection", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				tbl: {Keys: []map[string]types.AttributeValue{key("a", "1")}, ProjectionExpression: aws.String("pk, n")},
			}, ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal}
		}),
		bget("a missing table", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				unknownTable: {Keys: []map[string]types.AttributeValue{key("a", "1")}},
			}}
		}),
		bget("no keys", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{tbl: {}}}
		}),
		bget("no request items", func() *dynamodb.BatchGetItemInput { return &dynamodb.BatchGetItemInput{} }),
		bget("a duplicate key", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				tbl: {Keys: []map[string]types.AttributeValue{key("a", "1"), key("a", "1")}},
			}}
		}),
		bget("a partial key", func() *dynamodb.BatchGetItemInput {
			return &dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{
				tbl: {Keys: []map[string]types.AttributeValue{avs("pk", avS("a"))}},
			}}
		}),
	)
}

func batchWriteSteps() []step {
	return with(
		bwrite("puts and deletes", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
				tbl: {
					{PutRequest: &types.PutRequest{Item: user("n", "1", "x", "1")}},
					{PutRequest: &types.PutRequest{Item: user("n", "2", "y", "2")}},
					{DeleteRequest: &types.DeleteRequest{Key: key("a", "1")}},
				},
			}, ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal}
		}),
		scan("what the batch wrote", func() *dynamodb.ScanInput { return &dynamodb.ScanInput{TableName: aws.String(tbl)} }),
		bwrite("a duplicate key", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
				tbl: {
					{PutRequest: &types.PutRequest{Item: user("n", "9", "x", "1")}},
					{DeleteRequest: &types.DeleteRequest{Key: key("n", "9")}},
				},
			}}
		}),
		bwrite("a missing table", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
				unknownTable: {{PutRequest: &types.PutRequest{Item: user("n", "1", "x", "1")}}},
			}}
		}),
		bwrite("an item without its sort key", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{
				tbl: {{PutRequest: &types.PutRequest{Item: avs("pk", avS("n"))}}},
			}}
		}),
		bwrite("an empty request", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{tbl: {}}}
		}),
		bwrite("a request with neither put nor delete", func() *dynamodb.BatchWriteItemInput {
			return &dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{tbl: {{}}}}
		}),
		bwrite("no request items", func() *dynamodb.BatchWriteItemInput { return &dynamodb.BatchWriteItemInput{} }),
	)
}

func transactGetSteps() []step {
	getOf := func(pk, sk string) types.TransactGetItem {
		return types.TransactGetItem{Get: &types.Get{TableName: aws.String(tbl), Key: key(pk, sk)}}
	}

	return with(
		// A guard: core answers "null" for an empty list and for a nil one, so this cannot fail
		// before the adapter keeps the empty list.
		tget("an empty list of items", func() *dynamodb.TransactGetItemsInput {
			return &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{}}
		}),
		tget("items", func() *dynamodb.TransactGetItemsInput {
			return &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{getOf("a", "1"), getOf("zz", "1"), getOf("b", "2")}}
		}),
		tget("a projection", func() *dynamodb.TransactGetItemsInput {
			return &dynamodb.TransactGetItemsInput{
				TransactItems: []types.TransactGetItem{{Get: &types.Get{
					TableName: aws.String(tbl), Key: key("a", "1"), ProjectionExpression: aws.String("pk, n"),
				}}},
				ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal,
			}
		}),
		tget("a missing table", func() *dynamodb.TransactGetItemsInput {
			return &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
				{Get: &types.Get{TableName: aws.String(unknownTable), Key: key("a", "1")}},
			}}
		}),
		tget("a duplicate key", func() *dynamodb.TransactGetItemsInput {
			return &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{getOf("a", "1"), getOf("a", "1")}}
		}),
		tget("a partial key", func() *dynamodb.TransactGetItemsInput {
			return &dynamodb.TransactGetItemsInput{TransactItems: []types.TransactGetItem{
				{Get: &types.Get{TableName: aws.String(tbl), Key: avs("pk", avS("a"))}},
			}}
		}),
		tget("no items", func() *dynamodb.TransactGetItemsInput { return &dynamodb.TransactGetItemsInput{} }),
	)
}

func transactWriteSteps() []step {
	return with(
		twrite("an empty list of items", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{}}
		}),
		twrite("put, update, delete and check", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: aws.String(tbl), Item: user("t", "1", "x", "1")}},
				{Update: &types.Update{
					TableName: aws.String(tbl), Key: key("a", "1"), UpdateExpression: aws.String("SET n = n + :one"),
					ExpressionAttributeValues: map[string]types.AttributeValue{":one": avN("1")},
				}},
				{Delete: &types.Delete{TableName: aws.String(tbl), Key: key("a", "2")}},
				{ConditionCheck: &types.ConditionCheck{
					TableName: aws.String(tbl), Key: key("b", "1"), ConditionExpression: aws.String("attribute_exists(pk)"),
				}},
			}, ReturnConsumedCapacity: types.ReturnConsumedCapacityTotal}
		}),
		scan("what the transaction wrote", func() *dynamodb.ScanInput { return &dynamodb.ScanInput{TableName: aws.String(tbl)} }),
		twrite("a failing condition cancels the transaction", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: aws.String(tbl), Item: user("t", "2", "x", "1")}},
				{ConditionCheck: &types.ConditionCheck{
					TableName: aws.String(tbl), Key: key("b", "1"), ConditionExpression: aws.String("n = :n"),
					ExpressionAttributeValues:           map[string]types.AttributeValue{":n": avN("0")},
					ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
				}},
			}}
		}),
		get("and nothing was written", func() *dynamodb.GetItemInput {
			return &dynamodb.GetItemInput{TableName: aws.String(tbl), Key: key("t", "2")}
		}),
		twrite("a duplicate key", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: aws.String(tbl), Item: user("t", "3", "x", "1")}},
				{Delete: &types.Delete{TableName: aws.String(tbl), Key: key("t", "3")}},
			}}
		}),
		twrite("a missing table", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: aws.String(unknownTable), Item: user("t", "4", "x", "1")}},
			}}
		}),
		twrite("an item that is neither", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{{}}}
		}),
		twrite("no items", func() *dynamodb.TransactWriteItemsInput { return &dynamodb.TransactWriteItemsInput{} }),
		twrite("a client request token", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{
				ClientRequestToken: aws.String("token-1"),
				TransactItems: []types.TransactWriteItem{
					{Put: &types.Put{TableName: aws.String(tbl), Item: user("t", "5", "x", "1")}},
				},
			}
		}),
		twrite("the same token again", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{
				ClientRequestToken: aws.String("token-1"),
				TransactItems: []types.TransactWriteItem{
					{Put: &types.Put{TableName: aws.String(tbl), Item: user("t", "5", "x", "1")}},
				},
			}
		}),
		twrite("the same token with another request", func() *dynamodb.TransactWriteItemsInput {
			return &dynamodb.TransactWriteItemsInput{
				ClientRequestToken: aws.String("token-1"),
				TransactItems: []types.TransactWriteItem{
					{Put: &types.Put{TableName: aws.String(tbl), Item: user("t", "6", "x", "1")}},
				},
			}
		}),
	)
}
