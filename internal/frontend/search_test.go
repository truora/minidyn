package frontend

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/capacity"
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// These tests are the ones the Query and Scan of server and aws-v2/client had, moved to the engine
// they now run in: what each asserts of a message, of the order of the checks, of a page, of the
// counts, of the indexes and of what a request bills is asserted here, over core's types.

func num(v string) *types.Item { return &types.Item{N: &v} }

// searchCase is a Query or Scan as the wire says it. request and input turn it into what an adapter
// hands the engine: the cheap fields of the Search, and the core input that load maps.
type searchCase struct {
	table                            string
	nilTable                         bool
	index                            string
	keyCondition, filter, projection *string
	names                            map[string]string
	values                           map[string]*types.Item
	startKey                         map[string]*types.Item
	limit                            *int64
	selectType                       string
	consistent                       bool
	mode                             string
	backwards                        bool
	segment, total                   *int32
	legacy                           types.LegacyParameters
}

func (c searchCase) request(scan bool) *Search {
	sent := core.AnySent(c.filter, c.projection)
	if !scan {
		sent = core.AnySent(c.keyCondition, c.filter, c.projection)
	}

	req := &Search{
		Request: Request{
			Table:                  &c.table,
			ReturnConsumedCapacity: c.mode,
			NamesEmpty:             core.EmptyMap(c.names),
			ValuesEmpty:            core.EmptyMap(c.values),
			ExpressionSent:         sent,
		},
		Index:          c.index,
		ConsistentRead: c.consistent,
	}

	if c.nilTable {
		req.Table = nil
	}

	if !scan && c.limit != nil {
		req.Limit, req.LimitSet = *c.limit, true
	}

	return req
}

func (c searchCase) input(scan bool) core.QueryInput {
	in := core.QueryInput{
		Index:                     c.index,
		ExpressionAttributeValues: c.values,
		Aliases:                   c.names,
		ExclusiveStartKey:         c.startKey,
		KeyConditionExpression:    valueOf(c.keyCondition),
		FilterExpression:          valueOf(c.filter),
		ProjectionExpression:      valueOf(c.projection),
		EmptyExpressions:          core.EmptySearchExpressions(c.keyCondition, c.filter, c.projection),
		Select:                    c.selectType,
		ConsistentRead:            c.consistent,
		ScanIndexForward:          !c.backwards,
		Legacy:                    c.legacy,
	}

	if c.limit != nil {
		in.Limit, in.LimitSet = *c.limit, true
	}

	if scan {
		in.Scan, in.ScanIndexForward = true, true
		in.EmptyExpressions = core.EmptySearchExpressions(nil, c.filter, c.projection)
		in.Segment, in.TotalSegments = c.segment, c.total
	}

	return in
}

// searchOutcome is what a Query or Scan did: its page, and whether load and done ran.
type searchOutcome struct {
	SearchResult
	Loaded, Done bool
}

func runSearch(e *Engine, c searchCase, scan bool) (searchOutcome, error) {
	var out searchOutcome

	load := func() core.QueryInput {
		out.Loaded = true

		return c.input(scan)
	}

	done := func(res SearchResult) { out.SearchResult, out.Done = res, true }

	// The error is read before out is: Go does not order the read of a variable against a call in
	// the same return statement, and TinyGo reads it first.
	var err error

	if scan {
		err = e.Scan(c.request(true), load, done)
	} else {
		err = e.Query(c.request(false), load, done)
	}

	return out, err
}

func runQuery(e *Engine, c searchCase) (searchOutcome, error) { return runSearch(e, c, false) }
func runScan(e *Engine, c searchCase) (searchOutcome, error)  { return runSearch(e, c, true) }

// idsOf is the sk of every item of a page, in the order of the page.
func idsOf(page []map[string]*types.Item) []string {
	ids := make([]string, 0, len(page))

	for _, item := range page {
		switch {
		case item["sk"] != nil:
			ids = append(ids, *item["sk"].S)
		case item["customer"] != nil:
			ids = append(ids, *item["customer"].S)
		default:
			ids = append(ids, "?")
		}
	}

	return ids
}

// ordersEngine is an engine with the table orders: customer (hash) and sk (range), a global index
// by_status on status, and a local index by_total on total (a number). It holds the orders of alice
// (order#1 to order#4, shipped and pending by turns, 10 to 40 in total) and the order#1 of bob.
func ordersEngine(t *testing.T, empty sdkmap.Empty) *Engine {
	t.Helper()

	e := New(Options{Empty: empty})

	attr := func(name, kind string) *types.AttributeDefinition {
		return &types.AttributeDefinition{AttributeName: &name, AttributeType: &kind}
	}
	key := func(name, kind string) *types.KeySchemaElement {
		return &types.KeySchemaElement{AttributeName: name, KeyType: kind}
	}

	_, err := e.CreateTable(&CreateTable{
		Name:                 "orders",
		Primary:              &types.CreateTableInput{KeySchema: []*types.KeySchemaElement{key("customer", "HASH"), key("sk", "RANGE")}},
		AttributeDefinitions: []*types.AttributeDefinition{attr("customer", "S"), attr("sk", "S"), attr("status", "S"), attr("total", "N")},
		BillingMode:          new("PAY_PER_REQUEST"),
		GSIs: []*types.GlobalSecondaryIndex{{
			IndexName:  new("by_status"),
			KeySchema:  []*types.KeySchemaElement{key("status", "HASH"), key("sk", "RANGE")},
			Projection: &types.Projection{ProjectionType: new("ALL")},
		}},
		LSIs: []*types.LocalSecondaryIndex{{
			IndexName:  new("by_total"),
			KeySchema:  []*types.KeySchemaElement{key("customer", "HASH"), key("total", "RANGE")},
			Projection: &types.Projection{ProjectionType: new("ALL")},
		}},
	})
	require.NoError(t, err)

	for _, o := range []struct{ customer, sk, status, total string }{
		{"alice", "order#1", "shipped", "10"},
		{"alice", "order#2", "pending", "20"},
		{"alice", "order#3", "shipped", "30"},
		{"alice", "order#4", "pending", "40"},
		{"bob", "order#1", "shipped", "5"},
	} {
		_, err = put(e, types.PutItemInput{TableName: new("orders"), Item: map[string]*types.Item{
			"customer": str(o.customer), "sk": str(o.sk), "status": str(o.status), "total": num(o.total),
		}})
		require.NoError(t, err)
	}

	return e
}

// alice is a Query of the orders of alice.
func alice() searchCase {
	return searchCase{
		table:        "orders",
		keyCondition: new("customer = :c"),
		values:       map[string]*types.Item{":c": str("alice")},
	}
}

func TestQueryReadsThePageOfAKeyConditionAndScanReadsTheTable(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)

	out, err := runQuery(e, alice())
	require.NoError(t, err)
	require.True(t, out.Loaded)
	require.True(t, out.Done)
	require.Equal(t, []string{"order#1", "order#2", "order#3", "order#4"}, idsOf(out.Items))
	require.EqualValues(t, 4, out.ScannedCount)
	require.Nil(t, out.LastEvaluatedKey, "the last page has no LastEvaluatedKey")
	require.Nil(t, out.Consumed, "no capacity unless the request asks")

	out, err = runQuery(e, searchCase{
		table: "orders", keyCondition: new("customer = :c"), values: map[string]*types.Item{":c": str("nobody")},
	})
	require.NoError(t, err)
	require.NotNil(t, out.Items, "a page with no item is an empty list, not none")
	require.Empty(t, out.Items)
	require.EqualValues(t, 0, out.ScannedCount)

	out, err = runScan(e, searchCase{table: "orders"})
	require.NoError(t, err)
	require.Len(t, out.Items, 5)
	require.EqualValues(t, 5, out.ScannedCount)
	require.Nil(t, out.LastEvaluatedKey)
}

func TestQueryOrdersByTheSortKeyAndScanIndexForwardReversesIt(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)

	c := alice()
	c.backwards = true

	out, err := runQuery(e, c)
	require.NoError(t, err)
	require.Equal(t, []string{"order#4", "order#3", "order#2", "order#1"}, idsOf(out.Items))

	c = alice()
	c.keyCondition = new("customer = :c AND sk BETWEEN :a AND :b")
	c.values[":a"], c.values[":b"] = str("order#2"), str("order#3")

	out, err = runQuery(e, c)
	require.NoError(t, err)
	require.Equal(t, []string{"order#2", "order#3"}, idsOf(out.Items))
	require.EqualValues(t, 2, out.ScannedCount, "only the items of the key condition are read")
}

func TestQueryAndScanPaginateWithLimitAndTheLastEvaluatedKey(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)

	page := func(c searchCase, scan bool) ([]string, int) {
		var ids []string

		pages := 0

		for {
			pages++

			require.Less(t, pages, 20, "the pagination must end")

			out, err := runSearch(e, c, scan)
			require.NoError(t, err)
			require.LessOrEqual(t, len(out.Items), 2)

			ids = append(ids, idsOf(out.Items)...)

			if len(out.LastEvaluatedKey) == 0 {
				return ids, pages
			}

			c.startKey = out.LastEvaluatedKey
		}
	}

	c := alice()
	c.limit = new(int64(2))

	first, err := runQuery(e, c)
	require.NoError(t, err)
	require.Equal(t, []string{"order#1", "order#2"}, idsOf(first.Items))
	require.Equal(t, map[string]*types.Item{"customer": str("alice"), "sk": str("order#2")}, first.LastEvaluatedKey)

	ids, pages := page(c, false)
	require.Equal(t, []string{"order#1", "order#2", "order#3", "order#4"}, ids)
	require.GreaterOrEqual(t, pages, 2)

	c.backwards = true

	ids, _ = page(c, false)
	require.Equal(t, []string{"order#4", "order#3", "order#2", "order#1"}, ids)

	scan := searchCase{table: "orders", limit: new(int64(2))}
	ids, pages = page(scan, true)
	require.Len(t, ids, 5)
	require.GreaterOrEqual(t, pages, 3)

	slices.Sort(ids)
	require.Len(t, slices.Compact(ids), 4, "bob's order#1 and alice's share a sk: four different sk, five items")

	// the start key of a page is the key of the item that ended the one before
	c = alice()
	c.startKey = map[string]*types.Item{"customer": str("alice"), "sk": str("order#2")}

	out, err := runQuery(e, c)
	require.NoError(t, err)
	require.Equal(t, []string{"order#3", "order#4"}, idsOf(out.Items))
	require.EqualValues(t, 2, out.ScannedCount, "the items before the start key are not read")
}

func TestAFilterAndALimitCountTheItemsReadAndTheItemsKept(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)

	c := alice()
	c.filter = new("#s = :s")
	c.names = map[string]string{"#s": "status"}
	c.values[":s"] = str("shipped")

	out, err := runQuery(e, c)
	require.NoError(t, err)
	require.Equal(t, []string{"order#1", "order#3"}, idsOf(out.Items))
	require.EqualValues(t, 4, out.ScannedCount, "ScannedCount is what was read before the filter")

	c.limit = new(int64(2))

	out, err = runQuery(e, c)
	require.NoError(t, err)
	require.Equal(t, []string{"order#1"}, idsOf(out.Items))
	require.EqualValues(t, 2, out.ScannedCount, "the Limit is of items read, not of items kept")
	require.Equal(t, "order#2", *out.LastEvaluatedKey["sk"].S)

	c.values[":s"] = str("lost")

	out, err = runQuery(e, c)
	require.NoError(t, err)
	require.NotNil(t, out.Items)
	require.Empty(t, out.Items)
	require.EqualValues(t, 2, out.ScannedCount)
	require.NotNil(t, out.LastEvaluatedKey, "an empty page can have a next one")

	scan := searchCase{
		table: "orders", filter: new("#s = :s"), names: map[string]string{"#s": "status"},
		values: map[string]*types.Item{":s": str("pending")}, limit: new(int64(3)),
	}

	out, err = runScan(e, scan)
	require.NoError(t, err)
	require.Equal(t, []string{"order#2"}, idsOf(out.Items))
	require.EqualValues(t, 3, out.ScannedCount)
}

func TestSelectAndProjectionsShapeThePage(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)

	c := alice()
	c.projection = new("#s, sk")
	c.names = map[string]string{"#s": "status"}

	out, err := runQuery(e, c)
	require.NoError(t, err)
	require.Len(t, out.Items, 4)
	require.Equal(t, map[string]*types.Item{"status": str("shipped"), "sk": str("order#1")}, out.Items[0], "only the attributes of the projection")

	// the Select COUNT page still carries its items: the front end leaves them out of its answer
	c = alice()
	c.selectType = "COUNT"

	out, err = runQuery(e, c)
	require.NoError(t, err)
	require.Len(t, out.Items, 4)
	require.EqualValues(t, 4, out.ScannedCount)

	out, err = runScan(e, searchCase{table: "orders", selectType: "COUNT"})
	require.NoError(t, err)
	require.Len(t, out.Items, 5)

	// a projected page keeps the key of the item that ended it
	c = alice()
	c.projection = new("sk")
	c.limit = new(int64(1))

	out, err = runQuery(e, c)
	require.NoError(t, err)
	require.Equal(t, []map[string]*types.Item{{"sk": str("order#1")}}, out.Items)
	require.Equal(t, map[string]*types.Item{"customer": str("alice"), "sk": str("order#1")}, out.LastEvaluatedKey)

	for _, tc := range []struct {
		name  string
		scan  bool
		mod   func(*searchCase)
		wants string
	}{
		{"query specific without projection", false, func(c *searchCase) { c.selectType = "SPECIFIC_ATTRIBUTES" }, "Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES"},
		{"scan specific without projection", true, func(c *searchCase) { c.selectType = "SPECIFIC_ATTRIBUTES" }, "Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES"},
		{"query all projected on the table", false, func(c *searchCase) { c.selectType = "ALL_PROJECTED_ATTRIBUTES" }, "ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName"},
		{"scan all projected on the table", true, func(c *searchCase) { c.selectType = "ALL_PROJECTED_ATTRIBUTES" }, "ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName"},
		{"query count with a projection", false, func(c *searchCase) { c.selectType, c.projection = "COUNT", new("sk") }, "Cannot specify the ProjectionExpression when choosing to get only the Count"},
		{"query all attributes with a projection", false, func(c *searchCase) { c.selectType, c.projection = "ALL_ATTRIBUTES", new("sk") }, "Cannot specify the ProjectionExpression when choosing to get ALL_ATTRIBUTES"},
		{"query unknown", false, func(c *searchCase) { c.selectType = "BOGUS" }, "Select must be ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES, COUNT, or SPECIFIC_ATTRIBUTES"},
		{"scan unknown", true, func(c *searchCase) { c.selectType = "BOGUS" }, "Select must be ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES, COUNT, or SPECIFIC_ATTRIBUTES"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := alice()
			if tc.scan {
				sc = searchCase{table: "orders"}
			}

			tc.mod(&sc)

			got, runErr := runSearch(e, sc, tc.scan)
			requireError(t, runErr, "ValidationException", tc.wants)
			require.False(t, got.Done)
		})
	}

	// a key condition error comes before an invalid Select, as in DynamoDB
	c = alice()
	c.selectType = "ALL_PROJECTED_ATTRIBUTES"
	c.values[":c"] = str("")

	_, err = runQuery(e, c)
	requireError(t, err, "ValidationException", "empty string value")
}

func TestQueryAndScanUseTheIndexesOfTheTable(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)

	// a global index, in the order of its own key
	out, err := runQuery(e, searchCase{
		table: "orders", index: "by_status", keyCondition: new("#s = :s"),
		names: map[string]string{"#s": "status"}, values: map[string]*types.Item{":s": str("shipped")},
	})
	require.NoError(t, err)
	require.Equal(t, []string{"order#1", "order#1", "order#3"}, idsOf(out.Items), "by status, then by sk: order#1 of alice and of bob")
	require.EqualValues(t, 3, out.ScannedCount)

	// a local index, in the order of its sort key (a number)
	out, err = runQuery(e, searchCase{
		table: "orders", index: "by_total", keyCondition: new("customer = :c AND #t > :t"),
		names:  map[string]string{"#t": "total"},
		values: map[string]*types.Item{":c": str("alice"), ":t": num("15")},
	})
	require.NoError(t, err)
	require.Equal(t, []string{"order#2", "order#3", "order#4"}, idsOf(out.Items))

	out, err = runQuery(e, searchCase{
		table: "orders", index: "by_total", keyCondition: new("customer = :c"), backwards: true,
		values: map[string]*types.Item{":c": str("alice")}, limit: new(int64(1)),
	})
	require.NoError(t, err)
	require.Equal(t, []string{"order#4"}, idsOf(out.Items))
	require.Equal(t, map[string]*types.Item{"customer": str("alice"), "sk": str("order#4"), "total": num("40")}, out.LastEvaluatedKey,
		"the start key of an index carries the keys of the table and of the index")

	// a Scan of an index
	out, err = runScan(e, searchCase{table: "orders", index: "by_status", limit: new(int64(2))})
	require.NoError(t, err)
	require.Len(t, out.Items, 2)

	// an unknown index is reported before anything else of the request
	const unknown = "The table does not have the specified index: nope | table: orders"

	for name, mod := range map[string]func(*searchCase){
		"plain":          func(*searchCase) {},
		"unused name":    func(c *searchCase) { c.names = map[string]string{"#u": "customer"} },
		"undefined":      func(c *searchCase) { c.values = nil },
		"invalid select": func(c *searchCase) { c.selectType = "BOGUS" },
		"empty hash":     func(c *searchCase) { c.values = map[string]*types.Item{":c": str("")} },
		"names {}":       func(c *searchCase) { c.names = map[string]string{} },
	} {
		c := alice()
		c.index = "nope"
		mod(&c)

		got, runErr := runQuery(e, c)
		requireError(t, runErr, "ValidationException", unknown)
		require.False(t, got.Loaded, "Query %s: nothing is mapped for an unknown index", name)
	}

	for name, mod := range map[string]func(*searchCase){
		"plain":          func(*searchCase) {},
		"unused name":    func(c *searchCase) { c.names = map[string]string{"#u": "customer"} },
		"invalid select": func(c *searchCase) { c.selectType = "BOGUS" },
		"undefined": func(c *searchCase) {
			c.filter = new("customer = :c")
		},
	} {
		c := searchCase{table: "orders", index: "nope"}
		mod(&c)

		got, runErr := runScan(e, c)
		requireError(t, runErr, "ValidationException", unknown)
		require.False(t, got.Loaded, "Scan %s: nothing is mapped for an unknown index", name)
	}

	// ConsistentRead is rejected on a global index, by a Scan before its unused names, by a Query after
	const consistent = "Consistent reads are not supported on global secondary indexes | index: by_status"

	const unusedName = "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"

	for _, scan := range []bool{false, true} {
		c := searchCase{table: "orders", index: "by_status", consistent: true}
		if !scan {
			c.keyCondition, c.names = new("#s = :s"), map[string]string{"#s": "status"}
			c.values = map[string]*types.Item{":s": str("shipped")}
		}

		_, err = runSearch(e, c, scan)
		requireError(t, err, "ValidationException", consistent)

		c.consistent = false

		_, err = runSearch(e, c, scan)
		require.NoError(t, err)

		// a name the request does not use: a Scan, which has no expression, answers the consistent read
		// before its names-without-expression error, a Query answers the unused name first (as Local does)
		c.consistent, c.names = true, map[string]string{"#u": "unused"}
		want := consistent

		if !scan {
			c.names["#s"] = "status"
			want = unusedName
		}

		_, err = runSearch(e, c, scan)
		requireError(t, err, "ValidationException", want)
	}

	local := alice()
	local.index, local.consistent = "by_total", true

	_, err = runQuery(e, local)
	require.NoError(t, err, "a local index can be read consistently")
}

func TestAParallelScanReadsOneSegmentAndTheSegmentsAreDisjoint(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)

	for i := range 8 {
		_, err := put(e, types.PutItemInput{TableName: new("orders"), Item: map[string]*types.Item{
			"customer": str(fmt.Sprintf("c%02d", i)), "sk": str("s"),
		}})
		require.NoError(t, err)
	}

	const total = 3

	var all []string

	for segment := range int32(total) {
		c := searchCase{table: "orders", segment: new(segment), total: new(int32(total)), limit: new(int64(2))}

		for pages := 0; ; pages++ {
			require.Less(t, pages, 30)

			out, err := runScan(e, c)
			require.NoError(t, err)

			for _, item := range out.Items {
				all = append(all, *item["customer"].S+"/"+*item["sk"].S)
			}

			if len(out.LastEvaluatedKey) == 0 {
				break
			}

			c.startKey = out.LastEvaluatedKey
		}
	}

	require.Len(t, all, 13, "every item is read")
	slices.Sort(all)
	require.Len(t, slices.Compact(all), 13, "in exactly one segment")

	for _, tc := range []struct {
		name           string
		segment, total *int32
		want           string
	}{
		{"segment alone", new(int32(0)), nil, "If segment is specified, total segment must also be specified"},
		{"total alone", nil, new(int32(2)), "If total segments is specified, a particular segment must also be specified for this request"},
		{"out of range", new(int32(2)), new(int32(2)), "Value '2' at 'segment' failed to satisfy constraint: Member must have value less than or equal to 1"},
		{"too many", new(int32(0)), new(int32(1000001)), "Value '1000001' at 'totalSegments' failed to satisfy constraint: Member must have value less than or equal to 1000000"},
	} {
		_, err := runScan(e, searchCase{table: "orders", segment: tc.segment, total: tc.total})
		requireError(t, err, "ValidationException", tc.want)
	}
}

func TestQueryAndScanRequestErrorsComeBeforeAnyItemIsRead(t *testing.T) {
	const (
		limit     = "Limit must be greater than or equal to 1"
		filterSyn = "Invalid FilterExpression: Syntax error"
		noKeyCond = "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request."
	)

	queries := []struct {
		name string
		mod  func(*searchCase)
		want string
	}{
		{"Limit0", func(c *searchCase) { c.limit = new(int64(0)) }, limit},
		{"LimitNegative", func(c *searchCase) { c.limit = new(int64(-1)) }, limit},
		{"NoKeyCondition", func(c *searchCase) { c.keyCondition, c.values = nil, nil }, noKeyCond},
		{"KeyConditionSyntax", func(c *searchCase) { c.keyCondition = new("customer = = :c") }, "Invalid KeyConditionExpression: Syntax error"},
		{"KeyConditionSyntaxBeforeFilterKeyAttribute", func(c *searchCase) {
			c.keyCondition, c.filter = new("customer = = :c"), new("customer = :c")
		}, "Invalid KeyConditionExpression: Syntax error"},
		{"FilterSyntax", func(c *searchCase) { c.filter = new("x = = :c") }, filterSyn},
		{"FilterSyntaxBeforeUnusedValue", func(c *searchCase) {
			c.filter = new("x = = :c")
			c.values[":u"] = str("x")
		}, filterSyn},
		{"InvalidNameKeyBeforeUnusedName", func(c *searchCase) {
			c.names = map[string]string{"#a-b": "x"}
		}, `ExpressionAttributeNames contains invalid key: Syntax error; key: "#a-b"`},
		{"ValuesWithoutExpression", func(c *searchCase) {
			c.keyCondition = nil
		}, "ExpressionAttributeValues can only be specified when using expressions: FilterExpression and KeyConditionExpression are null"},
		{"ValuesEmpty", func(c *searchCase) { c.values = map[string]*types.Item{} }, "ExpressionAttributeValues must not be empty"},
		{"NamesEmpty", func(c *searchCase) { c.names = map[string]string{} }, "ExpressionAttributeNames must not be empty"},
		{"StartKeyEmpty", func(c *searchCase) { c.startKey = map[string]*types.Item{} }, "The provided starting key is invalid"},
		{"LegacyKeyConditions", func(c *searchCase) { c.legacy.KeyConditions = true }, legacyMessage + "KeyConditions"},
	}

	scans := []struct {
		name string
		mod  func(*searchCase)
		want string
	}{
		{"FilterSyntax", func(c *searchCase) { c.filter = new("x = = :v") }, filterSyn},
		{"ProjectionSyntax", func(c *searchCase) { c.projection = new("(") }, "Invalid ProjectionExpression: Syntax error"},
		{"Limit0", func(c *searchCase) { c.limit = new(int64(0)) }, limit},
		{"LimitNegative", func(c *searchCase) { c.limit = new(int64(-1)) }, limit},
		{"FilterSyntaxBeforeUnusedValue", func(c *searchCase) {
			c.filter = new("x = = :v")
			c.values = map[string]*types.Item{":v": str("x"), ":u": str("x")}
		}, filterSyn},
		{"NamesWithoutExpressionBeforeLimit0", func(c *searchCase) {
			c.limit = new(int64(0))
			c.names = map[string]string{"#u": "x"}
		}, "ExpressionAttributeNames can only be specified when using expressions"},
		{"ValuesEmptyWithAFilter", func(c *searchCase) {
			c.filter, c.values = new("x = :v"), map[string]*types.Item{}
		}, "ExpressionAttributeValues must not be empty"},
		{"LegacyScanFilter", func(c *searchCase) { c.legacy.ScanFilter = true }, legacyMessage + "ScanFilter"},
	}

	// the same request errors, from a table with no item and from one with an item (#242)
	for _, withItem := range []bool{false, true} {
		e := New(Options{})

		_, err := e.CreateTable(&CreateTable{
			Name: "full", Primary: &types.CreateTableInput{KeySchema: []*types.KeySchemaElement{{AttributeName: "customer", KeyType: "HASH"}}},
			AttributeDefinitions: []*types.AttributeDefinition{{AttributeName: new("customer"), AttributeType: new("S")}},
			BillingMode:          new("PAY_PER_REQUEST"),
		})
		require.NoError(t, err)

		if withItem {
			_, err = put(e, types.PutItemInput{TableName: new("full"), Item: map[string]*types.Item{"customer": str("alice")}})
			require.NoError(t, err)
		}

		for _, tc := range queries {
			t.Run(fmt.Sprintf("Query %s item=%v", tc.name, withItem), func(t *testing.T) {
				c := alice()
				c.table = "full"
				tc.mod(&c)

				out, err := runQuery(e, c)
				requireError(t, err, "ValidationException", tc.want)
				require.False(t, out.Done)
			})
		}

		for _, tc := range scans {
			t.Run(fmt.Sprintf("Scan %s item=%v", tc.name, withItem), func(t *testing.T) {
				c := searchCase{table: "full"}
				tc.mod(&c)

				out, err := runScan(e, c)
				requireError(t, err, "ValidationException", tc.want)
				require.False(t, out.Done)
			})
		}
	}
}

// The checks of a Query or a Scan come in this order, and a request that fails one maps nothing
// when it fails before the table is read: the emulated failure, the name of the table, the table, the
// Limit of a Query, the index, the maps that were sent as {}, and then core's checks, which map.
func TestSearchChecksInTheOrderOfDynamoDBLocal(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)

	for _, scan := range []bool{false, true} {
		name := map[bool]string{false: "Query", true: "Scan"}[scan]

		// every fault at once
		c := searchCase{
			table: "a", index: "nope", limit: new(int64(0)), mode: "BOGUS",
			filter: new("x = :v"), names: map[string]string{}, values: map[string]*types.Item{},
		}
		if !scan {
			c.keyCondition = new("customer = :c")
		}

		check := func(step string, wantCode, wantText string, loaded bool) {
			t.Helper()

			out, err := runSearch(e, c, scan)
			requireError(t, err, wantCode, wantText)
			require.Equal(t, loaded, out.Loaded, "%s %s: load runs only for the checks of core", name, step)
			require.False(t, out.Done, "%s %s: done runs only for an answer", name, step)
		}

		e.SetFailure(errEmulated)

		out, err := runSearch(e, c, scan)
		require.Equal(t, errEmulated, err, name+": an emulated failure comes first")
		require.False(t, out.Loaded)

		e.SetFailure(nil)

		check("the name of the table", "ValidationException", "Invalid table/index name", false)

		c.table = "missing"
		check("the table", "ResourceNotFoundException", "Cannot do operations on a non-existent table", false)

		c.table = "orders"

		// a Scan has no Limit check of its own: core's comes after load, once the index passed
		if !scan {
			check("the Limit", "ValidationException", "Limit must be greater than or equal to 1", false)

			c.limit = nil
		}

		check("the index", "ValidationException", "The table does not have the specified index: nope", false)

		c.index, c.limit = "", nil
		check("the empty maps", "ValidationException", "ExpressionAttributeNames must not be empty", false)

		c.names, c.values = nil, nil
		if !scan {
			c.values = map[string]*types.Item{":c": str("alice")}
		}

		c.filter = new("x = = :v")
		check("core's own checks", "ValidationException", "Invalid FilterExpression: Syntax error", true)

		c.filter = nil
		c.legacy.ConditionalOperator = true

		// DynamoDB Local never checks ReturnConsumedCapacity, so an invalid one comes last: after the
		// search answered (#243)
		check("core's legacy parameters before the mode", "ValidationException", legacyMessage, true)

		c.legacy = types.LegacyParameters{}
		check("the mode", "ValidationException", "Value 'BOGUS' at 'returnConsumedCapacity'", true)

		c.table = "missing"
		check("a missing table before the mode", "ResourceNotFoundException", "Cannot do operations on a non-existent table", false)
	}
}

func TestANullTableNameIsNotAnEmptyOne(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)

	out, err := runQuery(e, searchCase{nilTable: true})
	requireError(t, err, "ValidationException", "Value null at 'tableName' failed to satisfy constraint: Member must not be null")
	require.False(t, out.Loaded)

	_, err = runScan(e, searchCase{nilTable: true})
	requireError(t, err, "ValidationException", "Value null at 'tableName' failed to satisfy constraint: Member must not be null")

	_, err = runScan(e, searchCase{table: ""})
	requireError(t, err, "ValidationException", "Invalid table/index name")
}

func TestSearchFailsWithTheEmulatedFailureOfItsTableOrIndex(t *testing.T) {
	for _, scan := range []bool{false, true} {
		c := searchCase{table: "orders"}
		if !scan {
			c = alice()
		}

		t.Run(fmt.Sprintf("scan=%v", scan), func(t *testing.T) {
			e := ordersEngine(t, sdkmap.EmptyAsNil)

			run := func(index string) (searchOutcome, error) {
				c := c
				c.index = index

				if index == "by_status" && !scan {
					c.keyCondition, c.names = new("#s = :s"), map[string]string{"#s": "status"}
					c.values = map[string]*types.Item{":s": str("shipped")}
				}

				return runSearch(e, c, scan)
			}

			// a failure of the whole table covers its indexes
			e.SetTableFailure("orders", "", errEmulated)

			for _, index := range []string{"", "by_status", "by_total"} {
				out, err := run(index)
				require.Equal(t, errEmulated, err, "index %q", index)
				require.False(t, out.Loaded)
				require.False(t, out.Done)
			}

			// the failure of another table does not apply
			e.SetTableFailure("orders", "", nil)
			e.SetTableFailure("users", "", errEmulated)

			_, err := run("")
			require.NoError(t, err)

			// a failure of an index applies to the requests that name it, and to no other
			e.SetTableFailure("users", "", nil)
			e.SetTableFailure("orders", "by_status", errEmulated)

			_, err = run("by_status")
			require.Equal(t, errEmulated, err)

			_, err = run("")
			require.NoError(t, err, "a request that names no index is not an index request")

			_, err = run("by_total")
			require.NoError(t, err)

			// the failure of an index wins over that of its table, and the global one over both
			errTable := errors.New("table")
			e.SetTableFailure("orders", "", errTable)

			_, err = run("by_status")
			require.Equal(t, errEmulated, err, "an index failure wins over the table's")

			_, err = run("")
			require.Equal(t, errTable, err)

			e.SetFailure(errors.New("global"))

			_, err = run("")
			require.EqualError(t, err, "global")

			e.SetFailure(nil)
			e.SetTableFailure("orders", "", nil)
			e.SetTableFailure("orders", "by_status", nil)

			_, err = run("by_status")
			require.NoError(t, err, "a nil failure clears the scope")
		})
	}
}

// A Query or a Scan is billed for the items it reads, before the FilterExpression and the projection
// (#211, #307).

// readCapacityEngine has the table rcap (pk, sk) with a KEYS_ONLY index gko on g and a KEYS_ONLY local
// index lko on l, and, when items is true, the items p/s1..s3 of about 5 KB each (4 KB blocks: three of
// them are 2 units eventually consistent).
func readCapacityEngine(t *testing.T, items bool) *Engine {
	t.Helper()

	e := New(Options{})

	attr := func(name string) *types.AttributeDefinition {
		return &types.AttributeDefinition{AttributeName: new(name), AttributeType: new("S")}
	}
	key := func(name, kind string) *types.KeySchemaElement {
		return &types.KeySchemaElement{AttributeName: name, KeyType: kind}
	}
	keysOnly := &types.Projection{ProjectionType: new("KEYS_ONLY")}

	_, err := e.CreateTable(&CreateTable{
		Name:                 "rcap",
		Primary:              &types.CreateTableInput{KeySchema: []*types.KeySchemaElement{key("pk", "HASH"), key("sk", "RANGE")}},
		AttributeDefinitions: []*types.AttributeDefinition{attr("pk"), attr("sk"), attr("g"), attr("l")},
		BillingMode:          new("PAY_PER_REQUEST"),
		GSIs: []*types.GlobalSecondaryIndex{{
			IndexName: new("gko"), KeySchema: []*types.KeySchemaElement{key("g", "HASH")}, Projection: keysOnly,
		}},
		LSIs: []*types.LocalSecondaryIndex{{
			IndexName: new("lko"), KeySchema: []*types.KeySchemaElement{key("pk", "HASH"), key("l", "RANGE")}, Projection: keysOnly,
		}},
	})
	require.NoError(t, err)

	if !items {
		return e
	}

	for _, n := range []string{"1", "2", "3"} {
		_, err = put(e, types.PutItemInput{TableName: new("rcap"), Item: map[string]*types.Item{
			"pk": str("p"), "sk": str("s" + n), "g": str("g"), "l": str("l" + n), "a": str("a" + n),
			"big": str(strings.Repeat("x", 5000)),
		}})
		require.NoError(t, err)
	}

	return e
}

type units struct{ total, table, index float64 }

type readCase struct {
	name       string
	items      bool
	index      string
	key        string // the partition key of a Query, "" for a Scan
	filter     bool
	projection bool
	selectType string
	limit      int64
	consistent bool
	want       units
}

// search is the request of the case at the INDEXES level, and whether it is a Scan.
func (tt readCase) search() (searchCase, bool) {
	c := searchCase{table: "rcap", index: tt.index, selectType: tt.selectType, consistent: tt.consistent, mode: "INDEXES"}

	if tt.limit > 0 {
		c.limit = new(tt.limit)
	}

	names, values := map[string]string{}, map[string]*types.Item{}
	scan := tt.key == ""

	if tt.filter {
		c.filter, names["#a"], values[":a"] = new("#a = :a"), "a", str("a1")
	}

	if tt.projection {
		c.projection, names["#a"] = new("#a"), "a"
	}

	if !scan {
		c.keyCondition, names["#k"], values[":k"] = new("#k = :k"), "pk", str(tt.key)
	}

	// a map sent as {} is rejected when the request has an expression (#336): leave it out
	if len(names) > 0 {
		c.names = names
	}

	if len(values) > 0 {
		c.values = values
	}

	return c, scan
}

func TestQueryAndScanBillTheItemsRead(t *testing.T) {
	tests := []readCase{
		{name: "QueryFilter", items: true, key: "p", filter: true, want: units{2, 2, 0}},
		{name: "QueryProjection", items: true, key: "p", projection: true, want: units{2, 2, 0}},
		{name: "QueryCountFilter", items: true, key: "p", filter: true, selectType: "COUNT", want: units{2, 2, 0}},
		{name: "QueryLimitFilter", items: true, key: "p", filter: true, limit: 2, want: units{1.5, 1.5, 0}},
		{name: "QueryConsistentFilter", items: true, key: "p", filter: true, consistent: true, want: units{4, 4, 0}},
		{name: "ScanFilter", items: true, filter: true, want: units{2, 2, 0}},
		{name: "ScanProjection", items: true, projection: true, want: units{2, 2, 0}},
		// a Scan of a KEYS_ONLY index is billed by its entries
		{name: "ScanKeysOnlyGSI", items: true, index: "gko", want: units{0.5, 0, 0.5}},
		{name: "ScanKeysOnlyLSI", items: true, index: "lko", want: units{0.5, 0, 0.5}},
		// an LSI Query that fetches from the table bills each item fetched to the table
		{name: "QueryLSIProjectionFetches", items: true, index: "lko", key: "p", projection: true, want: units{3.5, 3, 0.5}},
		{name: "QueryLSIAllAttributesFetches", items: true, index: "lko", key: "p", selectType: "ALL_ATTRIBUTES", want: units{3.5, 3, 0.5}},
		{name: "QueryLSIDefaultDoesNotFetch", items: true, index: "lko", key: "p", want: units{0.5, 0, 0.5}},
		// reading nothing is free
		{name: "QueryEmptyTable", key: "p", want: units{}},
		{name: "ScanEmptyTable", want: units{}},
		{name: "QueryOtherKey", items: true, key: "zz", want: units{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := readCapacityEngine(t, tt.items)

			c, scan := tt.search()

			out, err := runSearch(e, c, scan)
			require.NoError(t, err)
			require.NotNil(t, out.Consumed)
			require.Equal(t, "rcap", out.Consumed.TableName)
			require.True(t, out.Consumed.Breakdown, "the INDEXES level reports its parts")

			got := units{total: out.Consumed.CapacityUnits, table: out.Consumed.TableUnits}
			for _, index := range out.Consumed.Indexes {
				got.index += index.Units
			}

			require.Equal(t, tt.want, got)

			// the entry of an index names it and its kind, and a read of the table has none
			if tt.index == "" {
				require.Empty(t, out.Consumed.Indexes)

				return
			}

			kind := map[string]string{"gko": "GSI", "lko": "LSI"}[tt.index]
			require.Equal(t, []capacity.IndexUnits{{Name: tt.index, Kind: kind, Units: tt.want.index}}, out.Consumed.Indexes)
		})
	}
}

func TestSearchBillsOnlyTheModeAsked(t *testing.T) {
	e := readCapacityEngine(t, true)

	c := searchCase{table: "rcap", keyCondition: new("pk = :k"), values: map[string]*types.Item{":k": str("p")}}

	for mode, want := range map[string]struct {
		billed    bool
		breakdown bool
	}{"": {}, "NONE": {}, "TOTAL": {billed: true}, "INDEXES": {billed: true, breakdown: true}} {
		c.mode = mode

		out, err := runQuery(e, c)
		require.NoError(t, err, mode)

		if !want.billed {
			require.Nil(t, out.Consumed, "mode %q", mode)

			continue
		}

		require.NotNil(t, out.Consumed, "mode %q", mode)
		require.Equal(t, want.breakdown, out.Consumed.Breakdown, "mode %q", mode)
		require.InDelta(t, 2.0, out.Consumed.CapacityUnits, 0, "three 5 KB items, read eventually consistent")
	}

	c.consistent = true
	c.mode = "TOTAL"

	out, err := runQuery(e, c)
	require.NoError(t, err)
	require.InDelta(t, 4.0, out.Consumed.CapacityUnits, 0, "a consistent read costs twice")

	// an invalid mode is reported once the search answered, and not when the search failed
	c.mode = "FOO"
	_, err = runQuery(e, c)
	requireError(t, err, "ValidationException", "1 validation error detected: Value 'FOO' at 'returnConsumedCapacity' failed to satisfy constraint")

	c.table = "missing"
	_, err = runQuery(e, c)
	requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")

	_, err = runScan(e, searchCase{table: "rcap", mode: "FOO"})
	requireError(t, err, "ValidationException", "Value 'FOO' at 'returnConsumedCapacity'")

	_, err = runScan(e, searchCase{table: "missing", mode: "FOO"})
	requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
}

func TestSearchRunsTheFilterAndKeyConditionOfTheNativeInterpreter(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)
	e.ActivateNativeInterpreter()

	native := e.Native()
	native.AddMatcher("orders", interpreter.ExpressionTypeKey, "alice", func(_, _ map[string]*types.Item) bool { return true })
	native.AddMatcher("orders", interpreter.ExpressionTypeFilter, "only_shipped", func(item, _ map[string]*types.Item) bool {
		return *item["status"].S == "shipped"
	})

	out, err := runQuery(e, searchCase{table: "orders", keyCondition: new("alice"), filter: new("only_shipped")})
	require.NoError(t, err)
	require.Equal(t, []string{"order#1", "order#3", "order#1"}, idsOf(out.Items), "the key condition matched every item, the filter registered for the expression kept the shipped ones")
	require.EqualValues(t, 5, out.ScannedCount)

	out, err = runScan(e, searchCase{table: "orders", filter: new("only_shipped")})
	require.NoError(t, err)
	require.Len(t, out.Items, 3)
	require.EqualValues(t, 5, out.ScannedCount)
}

// Query and Scan wait for the client lock (D7) and release it when they return.
func TestQueryAndScanTakeTheClientLock(t *testing.T) {
	operations := map[string]func(e *Engine){
		"Query": func(e *Engine) { _, _ = runQuery(e, alice()) },
		"Scan":  func(e *Engine) { _, _ = runScan(e, searchCase{table: "orders"}) },
		// the checks that fail before the table is read hold the lock too
		"Query failing": func(e *Engine) { _, _ = runQuery(e, searchCase{table: "missing"}) },
		"Scan failing":  func(e *Engine) { _, _ = runScan(e, searchCase{table: "missing"}) },
	}

	for name, operation := range operations {
		t.Run(name+" waits", func(t *testing.T) {
			e := ordersEngine(t, sdkmap.EmptyAsNil)

			e.mu.Lock()

			done := make(chan struct{})

			go func() {
				operation(e)
				close(done)
			}()

			select {
			case <-done:
				e.mu.Unlock()
				t.Fatal("the operation returned while the client lock was held")
			case <-time.After(50 * time.Millisecond):
			}

			e.mu.Unlock()

			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("the operation did not return after the client lock was released")
			}

			require.True(t, e.mu.TryLock(), "the operation released the lock")
			e.mu.Unlock()
		})
	}
}

// load and done are front-end code that the engine runs under the client lock (D7): done maps items
// that can be the stored ones.
func TestSearchLoadAndDoneRunUnderTheClientLock(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)

	seen := map[string]bool{}
	held := func(where string) {
		locked := !e.mu.TryLock()
		if !locked {
			e.mu.Unlock()
		}

		seen[where] = locked
	}

	c := alice()

	require.NoError(t, e.Query(c.request(false), func() core.QueryInput { held("Query load"); return c.input(false) }, func(SearchResult) { held("Query done") }))

	s := searchCase{table: "orders"}

	require.NoError(t, e.Scan(s.request(true), func() core.QueryInput { held("Scan load"); return s.input(true) }, func(SearchResult) { held("Scan done") }))

	require.Equal(t, map[string]bool{"Query load": true, "Query done": true, "Scan load": true, "Scan done": true}, seen,
		"every callback ran, and under the lock")
}

// A Scan does not check a Limit of its own before load: core's check comes after it, even for a
// Search that carries one (#242).
func TestScanLeavesALimitOfZeroToCore(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)

	c := searchCase{table: "orders", limit: new(int64(0))}
	req := c.request(true)
	req.Limit, req.LimitSet = 0, true

	loaded, done := false, false

	err := e.Scan(req, func() core.QueryInput { loaded = true; return c.input(true) }, func(SearchResult) { done = true })
	requireError(t, err, "ValidationException", "Limit must be greater than or equal to 1")
	require.True(t, loaded, "load ran: the check is core's")
	require.False(t, done)
}

// load runs once, and done at most once, whatever the page.
func TestSearchCallsLoadOnceAndDoneOnceOnSuccess(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)

	for _, scan := range []bool{false, true} {
		loads, dones := 0, 0
		c := alice()

		if scan {
			c = searchCase{table: "orders"}
		}

		load := func() core.QueryInput { loads++; return c.input(scan) }
		done := func(SearchResult) { dones++ }

		var err error
		if scan {
			err = e.Scan(c.request(true), load, done)
		} else {
			err = e.Query(c.request(false), load, done)
		}

		require.NoError(t, err)
		require.Equal(t, [2]int{1, 1}, [2]int{loads, dones}, "scan=%v", scan)
	}
}

// A Query or Scan that reads the items it answers in done, while an UpdateItem rewrites them, must not
// race with it. This is a smoke test: core's search returns shallow copies and updates are
// copy-on-write, so it passes without the lock too. TestSearchLoadAndDoneRunUnderTheClientLock is the
// pin; the lock in done guards against a future core that returns the stored items. Run with -race.
func TestAnswerMappedInDoneDoesNotRaceAWriterOfASearch(t *testing.T) {
	e := ordersEngine(t, sdkmap.EmptyAsNil)

	const rounds = 300

	var (
		wg    sync.WaitGroup
		reads atomic.Int32
	)

	wg.Add(2)

	go func() {
		defer wg.Done()

		for i := range rounds {
			up := types.UpdateItemInput{
				TableName:                 new("orders"),
				Key:                       map[string]*types.Item{"customer": str("alice"), "sk": str("order#1")},
				UpdateExpression:          "SET #s = :v, extra = :v",
				ExpressionAttributeNames:  map[string]string{"#s": "status"},
				ExpressionAttributeValues: map[string]*types.Item{":v": str(fmt.Sprint(i))},
			}

			assert.NoError(t, e.UpdateItem(&Request{Table: up.TableName}, func() types.UpdateItemInput { return up }, ignore))
		}
	}()

	go func() {
		defer wg.Done()

		read := func(res SearchResult) {
			reads.Add(1)

			for _, item := range res.Items {
				for _, value := range item {
					if value.S != nil {
						_ = *value.S
					}
				}
			}

			for _, value := range res.LastEvaluatedKey {
				_ = value
			}
		}

		for range rounds {
			c := alice()
			c.limit = new(int64(2))

			assert.NoError(t, e.Query(c.request(false), func() core.QueryInput { return c.input(false) }, read))

			s := searchCase{table: "orders", limit: new(int64(3))}

			assert.NoError(t, e.Scan(s.request(true), func() core.QueryInput { return s.input(true) }, read))
		}
	}()

	wg.Wait()

	require.EqualValues(t, 2*rounds, reads.Load(), "every Query and Scan reached done")
}
