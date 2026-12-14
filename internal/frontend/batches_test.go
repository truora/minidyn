package frontend

import (
	"errors"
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
	"github.com/truora/minidyn/types"
)

// These are the tests of the batches in the engine: the order of the checks, what each hook runs
// after, the order of the requests and of the unprocessed predicate, and the answer the adapters build.

const arnOfOrders = "arn:aws:dynamodb:us-east-1:000000000000:table/orders"

func putOf(id string) core.WriteRequest { return core.WriteRequest{Put: idKey(id)} }

func deleteOf(id string) core.WriteRequest { return core.WriteRequest{Delete: idKey(id)} }

func malformedWrite(r core.WriteRequest) bool { return (r.Put != nil) == (r.Delete != nil) }

func sameRequest(r core.WriteRequest) core.WriteRequest { return r }

// batchOf is the BatchWrite that NewBatchWrite makes of these lists, and the load that maps them.
func batchOf(lists map[string][]core.WriteRequest) (*BatchWrite, func([]BatchWriteTable)) {
	req, merged := NewBatchWrite(lists, malformedWrite, "")

	return &req, func(tables []BatchWriteTable) { MapBatchWrite(tables, merged, sameRequest) }
}

// arm arms an unprocessed predicate, as a front end does: the engine calls the func(table, i) of a
// batch only then. The tests give the func themselves, so what is stored does not matter.
func arm(e *Engine) { e.SetUnprocessedMatcher("pokemons", true) }

func hasItem(t *testing.T, e *Engine, id string) bool {
	t.Helper()

	e.mu.Lock()
	defer e.mu.Unlock()

	res, err := e.tables["pokemons"].GetItem(idKey(id), nil, nil)
	require.NoError(t, err)

	return len(res.Projected) > 0
}

// locked says whether the client lock is held by someone: the engine, when a hook calls it.
func locked(e *Engine) bool {
	if e.mu.TryLock() {
		e.mu.Unlock()

		return false
	}

	return true
}

func TestBatchWriteItemAppliesPutsAndDeletes(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	req, load := batchOf(map[string][]core.WriteRequest{"pokemons": {putOf("1"), putOf("2")}})
	consumed, err := e.BatchWriteItem(req, nil, load)
	require.NoError(t, err)
	require.Nil(t, consumed)
	require.True(t, hasItem(t, e, "1"))
	require.True(t, hasItem(t, e, "2"))

	req, load = batchOf(map[string][]core.WriteRequest{"pokemons": {deleteOf("1")}})
	_, err = e.BatchWriteItem(req, nil, load)
	require.NoError(t, err)
	require.False(t, hasItem(t, e, "1"))
	require.True(t, hasItem(t, e, "2"))
}

func TestNewBatchWriteReadsTheRequestAsTheRequestWroteIt(t *testing.T) {
	bad := func(n int) bool { return n < 0 }

	t.Run("by name", func(t *testing.T) {
		lists := map[string][]int{"users": {1, 2}, "orders": {3}}

		req, merged := NewBatchWrite(lists, bad, "TOTAL")
		require.Equal(t, 3, req.Requests)
		require.False(t, req.Malformed)
		require.NoError(t, req.ListsErr)
		require.Equal(t, "TOTAL", req.ReturnConsumedCapacity)
		require.Equal(t, lists, merged)

		names := []string{req.Tables[0].Table, req.Tables[1].Table}
		require.ElementsMatch(t, []string{"users", "orders"}, names)

		// with no ARN, an empty list is the business of core.ValidateBatchWrite, which sees it by name
		req, _ = NewBatchWrite(map[string][]int{"users": nil}, bad, "")
		require.NoError(t, req.ListsErr)
	})

	t.Run("the first malformed request is the one of the least reference, as written, and position", func(t *testing.T) {
		lists := map[string][]int{"users": {1, -1}, arnOfOrders: {3, 4, -1, -1}, "b": {-1}}

		req, _ := NewBatchWrite(lists, bad, "")
		require.Equal(t, 7, req.Requests, "every request is counted, the malformed ones too")
		require.True(t, req.Malformed)
		require.Equal(t, arnOfOrders, req.MalformedTable, "the least reference as written, not the least name")
		require.Equal(t, 2, req.MalformedIndex, "and the least position in it")

		req, _ = NewBatchWrite(map[string][]int{"b": {-1}, "a": {1, 1, -1}}, bad, "")
		require.True(t, req.Malformed)
		require.Equal(t, "a", req.MalformedTable)
		require.Equal(t, 2, req.MalformedIndex)

		req, _ = NewBatchWrite(map[string][]int(nil), bad, "")
		require.Zero(t, req.Requests)
		require.False(t, req.Malformed)
		require.Empty(t, req.Tables)
	})

	t.Run("a table named twice is one table with the requests of both, the ARN first", func(t *testing.T) {
		// the list of the ARN has spare room, which the merge must not write into
		arnList := append(make([]string, 0, 4), "2", "3")
		lists := map[string][]string{"orders": {"1"}, arnOfOrders: arnList, "users": {"4"}}

		req, merged := NewBatchWrite(lists, func(string) bool { return false }, "")
		require.Equal(t, 4, req.Requests)
		require.Equal(t, map[string][]string{"orders": {"2", "3", "1"}, "users": {"4"}}, merged)
		require.Len(t, req.Tables, 2)
		require.Len(t, lists, 3, "the request of the caller is not changed")
		require.Equal(t, []string{"1"}, lists["orders"])
		require.Equal(t, []string{"2", "3", ""}, arnList[:3], "the spare room of the list of the ARN is untouched")
	})

	t.Run("an entry without requests is an error when the batch names an ARN", func(t *testing.T) {
		req, _ := NewBatchWrite(map[string][]int{"users": {1}, arnOfOrders: nil}, bad, "")
		require.Error(t, req.ListsErr)
		require.Contains(t, req.ListsErr.Error(), "The batch write request list for a table cannot be null or empty: "+arnOfOrders,
			"by the reference as written")

		req, _ = NewBatchWrite(map[string][]int{"orders": nil, arnOfOrders: {1}}, bad, "")
		require.Error(t, req.ListsErr, "the empty list of the name would go away in the merge")
	})
}

func TestBatchWriteItemChecksTheListsThenTheShapeThenTheCountBeforeTheFailureOrLoad(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	e.SetFailure(errEmulated)

	loads := 0
	load := func([]BatchWriteTable) { loads++ }

	req, _ := NewBatchWrite(map[string][]core.WriteRequest{arnOfOrders: nil}, malformedWrite, "")
	req.Malformed, req.MalformedTable, req.Requests = true, "pokemons", 99

	_, err := e.BatchWriteItem(&req, nil, load)
	requireError(t, err, "ValidationException", "The batch write request list for a table cannot be null or empty: "+arnOfOrders)
	require.False(t, req.Rejected, "an error of the lists is an error of the requests")

	req = BatchWrite{Malformed: true, MalformedTable: "pokemons", MalformedIndex: 3, Requests: 99}
	_, err = e.BatchWriteItem(&req, nil, load)
	requireError(t, err, "ValidationException", "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes")
	require.Contains(t, err.Error(), core.BatchWriteShapeError("pokemons", 3).Error(), "the shape comes before the count")
	require.False(t, req.Rejected)

	req = BatchWrite{Requests: BatchWriteLimit + 1}
	_, err = e.BatchWriteItem(&req, nil, load)
	requireError(t, err, "ValidationException", "Too many items requested for the BatchWriteItem call")
	require.False(t, req.Rejected, "a count error is an error of the requests")

	require.Zero(t, loads, "none maps a request")
}

func TestBatchWriteItemFailsBeforeItMapsAnything(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	_, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	loads := 0
	load := func([]BatchWriteTable) { loads++ }

	e.SetFailure(errEmulated)

	req := &BatchWrite{Tables: []BatchWriteTable{{Table: "pokemons"}}, Requests: 1}
	_, err = e.BatchWriteItem(req, nil, load)
	require.Equal(t, errEmulated, err)
	require.True(t, req.Rejected, "an emulated failure is not an error of the requests")

	e.SetFailure(nil)

	errOrders := errors.New("orders is down")
	e.SetTableFailure("orders", "", errOrders)

	req, _ = batchOf(map[string][]core.WriteRequest{"pokemons": {putOf("1")}, arnOfOrders: {putOf("a")}})
	_, err = e.BatchWriteItem(req, nil, load)
	require.Equal(t, errOrders, err, "a table named by its ARN is armed by its name")
	require.True(t, req.Rejected)

	errPokemons := errors.New("pokemons is down")
	e.SetTableFailure("pokemons", "", errPokemons)

	_, err = e.BatchWriteItem(req, nil, load)
	require.Equal(t, errOrders, err, "of two armed tables, the least name fails the batch")
	require.Zero(t, loads)

	e.SetTableFailure("orders", "", nil)
	e.SetTableFailure("pokemons", "", nil)
	e.SetTableFailure("users", "", errEmulated)

	req = &BatchWrite{Tables: []BatchWriteTable{{Table: "pokemons"}}, Requests: 1}
	_, err = e.BatchWriteItem(req, nil, func(tables []BatchWriteTable) { tables[0].Requests = []core.WriteRequest{putOf("1")} })
	require.NoError(t, err, "the failure of another table does not touch this batch")
}

func TestBatchWriteItemValidatesTheWholeBatchBeforeItWritesAny(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	req, load := batchOf(map[string][]core.WriteRequest{
		"pokemons": {putOf("1"), {Put: map[string]*types.Item{"name": str("no key")}}},
	})

	_, err := e.BatchWriteItem(req, nil, load)
	requireError(t, err, "ValidationException", "One of the required keys was not given a value")
	require.False(t, req.Rejected)
	require.False(t, hasItem(t, e, "1"), "the valid request before the invalid one was not applied")

	req, load = batchOf(map[string][]core.WriteRequest{"missing": {putOf("1")}})
	_, err = e.BatchWriteItem(req, nil, load)
	requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
}

// The predicate decides what is left out only of a batch that is valid: a request it would leave out is
// validated first, and the batch fails as it does with no predicate armed.
func TestBatchWriteItemValidatesTheRequestsThePredicateWouldLeaveOut(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	arm(e)

	req, load := batchOf(map[string][]core.WriteRequest{
		"pokemons": {putOf("1"), {Put: map[string]*types.Item{"name": str("no key")}}},
	})

	asked := 0

	_, err := e.BatchWriteItem(req, func(_ string, i int) bool { asked++; return i == 1 }, load)
	requireError(t, err, "ValidationException", "One of the required keys was not given a value")
	require.Zero(t, asked, "the batch fails before the predicate is asked")
	require.False(t, hasItem(t, e, "1"), "nothing was written")
}

func TestBatchGetItemValidatesTheKeysThePredicateWouldLeaveOut(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	seed(t, e, "1")
	arm(e)

	load, _ := getRequest(map[string][]string{"pokemons": {"1", "2"}})
	keys := func(entries []core.BatchGetEntry) {
		entries[0].Keys = []map[string]*types.Item{idKey("1"), {"id": {N: new("2")}}}
	}

	asked := 0

	err := e.BatchGetItem(&BatchGet{}, func(_ string, i int) bool { asked++; return i == 1 }, load, keys,
		func([]core.BatchGetEntry, []*capacity.Consumed) { t.Fatal("done runs only for a batch that was read") })
	requireError(t, err, "ValidationException", "Type mismatch for key")
	require.Zero(t, asked, "the batch fails before the predicate is asked")
}

func TestBatchWriteItemRejectsAnInvalidModeOnlyAfterTheRequestsPass(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	req, load := batchOf(map[string][]core.WriteRequest{"pokemons": {putOf("1")}})
	req.ReturnConsumedCapacity = "SOME"

	_, err := e.BatchWriteItem(req, nil, load)
	requireError(t, err, "ValidationException", "Value 'SOME' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]")
	require.True(t, req.Rejected)
	require.False(t, hasItem(t, e, "1"), "nothing is written")

	req, load = batchOf(map[string][]core.WriteRequest{"missing": {putOf("1")}})
	req.ReturnConsumedCapacity = "SOME"

	_, err = e.BatchWriteItem(req, nil, load)
	requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
	require.False(t, req.Rejected, "the invalid request came first")
}

type tableCall struct {
	table string
	i     int
}

func TestBatchWriteItemAppliesTheTablesSortedByNameAndAsksTheUnprocessedByName(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	_, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	arm(e)

	req, load := batchOf(map[string][]core.WriteRequest{
		"pokemons":  {putOf("1"), putOf("2"), putOf("3")},
		arnOfOrders: {putOf("a"), putOf("b")},
	})

	var calls []tableCall

	_, err = e.BatchWriteItem(req, func(table string, i int) bool {
		calls = append(calls, tableCall{table, i})

		return i == 1
	}, load)
	require.NoError(t, err)

	require.Equal(t, []tableCall{{"orders", 0}, {"orders", 1}, {"pokemons", 0}, {"pokemons", 1}, {"pokemons", 2}}, calls,
		"by the name of the table, sorted, in the order of its requests")

	require.Equal(t, "orders", req.Tables[0].Table)
	require.Equal(t, []int{1}, req.Tables[0].Unprocessed)
	require.Equal(t, []int{1}, req.Tables[1].Unprocessed)
	require.True(t, hasItem(t, e, "1"))
	require.False(t, hasItem(t, e, "2"), "an unprocessed request is not applied")
	require.True(t, hasItem(t, e, "3"))
}

// A table named by its name and by its ARN is one list, the requests of the ARN first (they sort first),
// and the predicate counts over it.
func TestBatchWriteItemAsksTheUnprocessedOverTheMergedListOfATable(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	arm(e)

	req, load := batchOf(map[string][]core.WriteRequest{
		"pokemons": {putOf("1"), putOf("2")},
		"arn:aws:dynamodb:us-east-1:000000000000:table/pokemons": {putOf("3")},
	})

	var calls []tableCall

	_, err := e.BatchWriteItem(req, func(table string, i int) bool {
		calls = append(calls, tableCall{table, i})

		return i == 1
	}, load)
	require.NoError(t, err)

	require.Equal(t, []tableCall{{"pokemons", 0}, {"pokemons", 1}, {"pokemons", 2}}, calls)
	require.Len(t, req.Tables, 1)
	require.Equal(t, []int{1}, req.Tables[0].Unprocessed)
	require.True(t, hasItem(t, e, "3"), "index 0 of the merged list is the request of the ARN")
	require.False(t, hasItem(t, e, "1"), "index 1 is the first request of the name")
	require.True(t, hasItem(t, e, "2"))
}

func TestBatchWriteItemNeverAsksTheUnprocessedWhenNoPredicateIsArmed(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	req, load := batchOf(map[string][]core.WriteRequest{"pokemons": {putOf("1")}})

	_, err := e.BatchWriteItem(req, func(string, int) bool { t.Fatal("no predicate is armed"); return true }, load)
	require.NoError(t, err)
	require.True(t, hasItem(t, e, "1"))
	require.Empty(t, req.Tables[0].Unprocessed)

	arm(e)
	e.ClearUnprocessedMatchers()

	req, load = batchOf(map[string][]core.WriteRequest{"pokemons": {putOf("2")}})

	_, err = e.BatchWriteItem(req, func(string, int) bool { t.Fatal("the predicates were cleared"); return true }, load)
	require.NoError(t, err)
}

func TestBatchWriteItemBillsWhatItAppliedAndNotTheUnprocessed(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	arm(e)

	req, load := batchOf(map[string][]core.WriteRequest{"pokemons": {putOf("1"), putOf("2"), putOf("3")}})
	req.ReturnConsumedCapacity = "TOTAL"

	consumed, err := e.BatchWriteItem(req, func(_ string, i int) bool { return i == 2 }, load)
	require.NoError(t, err)
	require.Len(t, consumed, 1)
	require.Equal(t, "pokemons", consumed[0].TableName)
	require.InDelta(t, 2.0, consumed[0].CapacityUnits, 0)
	require.False(t, consumed[0].Breakdown)
}

func TestBatchWriteItemBillsTheIndexesOfTheTableInIndexesMode(t *testing.T) {
	e := New(Options{Empty: sdkmap.EmptyAsNil})
	_, err := e.CreateTable(createWithIndex("orders"))
	require.NoError(t, err)

	req, load := batchOf(map[string][]core.WriteRequest{
		arnOfOrders: {{Put: map[string]*types.Item{"id": str("1"), "user": str("ana")}}},
	})
	req.ReturnConsumedCapacity = "INDEXES"

	consumed, err := e.BatchWriteItem(req, nil, load)
	require.NoError(t, err)
	require.Len(t, consumed, 1)
	require.Equal(t, "orders", consumed[0].TableName, "by the name of the table, not its ARN")
	require.True(t, consumed[0].Breakdown)
	require.InDelta(t, 1.0, consumed[0].TableUnits, 0)
	require.Equal(t, []capacity.IndexUnits{{Name: "by_user", Kind: "GSI", Units: 1}}, consumed[0].Indexes)
	require.InDelta(t, 2.0, consumed[0].CapacityUnits, 0, "the table and its index")
}

func TestBatchWriteItemRunsItsHooksUnderTheClientLock(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	arm(e)

	req, mapAll := batchOf(map[string][]core.WriteRequest{"pokemons": {putOf("1")}})

	var seen []string

	_, err := e.BatchWriteItem(req, func(string, int) bool {
		if locked(e) {
			seen = append(seen, "unprocessed")
		}

		return false
	}, func(tables []BatchWriteTable) {
		if locked(e) {
			seen = append(seen, "load")
		}

		mapAll(tables)
	})
	require.NoError(t, err)
	require.Equal(t, []string{"load", "unprocessed"}, seen, "every hook ran, in the order of the engine, under the lock")
}

func TestBatchOperationsTakeTheClientLock(t *testing.T) {
	operations := map[string]func(e *Engine){
		"BatchWriteItem": func(e *Engine) {
			req, load := batchOf(map[string][]core.WriteRequest{"pokemons": {putOf("1")}})
			_, _ = e.BatchWriteItem(req, nil, load)
		},
		"BatchGetItem": func(e *Engine) {
			load, keys := getRequest(map[string][]string{"pokemons": {"1"}})
			_ = e.BatchGetItem(&BatchGet{}, nil, load, keys, func([]core.BatchGetEntry, []*capacity.Consumed) {})
		},
	}

	for name, operation := range operations {
		t.Run(name+" waits", func(t *testing.T) {
			e := pokemonsEngine(t, sdkmap.EmptyAsNil)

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

func TestUnprocessedWritesAnswersFromTheRequestOfTheFrontEnd(t *testing.T) {
	requestItems := map[string][]string{"pokemons": {"a", "b", "c"}, "orders": {"x", "y"}}
	tables := []BatchWriteTable{
		{Table: "pokemons", Unprocessed: []int{2, 0}},
		{Table: "orders", Unprocessed: []int{1}},
		{Table: "empty"},
	}

	require.Equal(t, map[string][]string{"pokemons": {"c", "a"}, "orders": {"y"}}, UnprocessedWrites(tables, requestItems),
		"by the name of the table, in the order the engine named them")
	require.Equal(t, map[string][]string{}, UnprocessedWrites(nil, requestItems), "never nil")
}

func TestMapBatchWriteSharesOneSliceAndKeepsTheOrder(t *testing.T) {
	requestItems := map[string][]string{"a": {"1", "2"}, "b": {"3"}}
	tables := []BatchWriteTable{{Table: "b"}, {Table: "a"}}

	MapBatchWrite(tables, requestItems, putOf)

	require.Len(t, tables[0].Requests, 1)
	require.Len(t, tables[1].Requests, 2)
	require.Equal(t, putOf("3"), tables[0].Requests[0])
	require.Equal(t, putOf("2"), tables[1].Requests[1])
	require.Equal(t, 1, cap(tables[0].Requests), "a table cannot append over the next one")
}

func TestMapBatchGetKeysSharesOneSliceAndMapsEachKeyOnce(t *testing.T) {
	requestItems := map[string][]string{"a": {"1", "2"}, "b": {"3"}}
	entries := []core.BatchGetEntry{{Table: "b"}, {Table: "a"}, {Table: "missing"}}

	mapped := 0

	MapBatchGetKeys(entries, requestItems, func(keys []string) []string { return keys }, func(id string) map[string]*types.Item {
		mapped++

		return idKey(id)
	})

	require.Equal(t, 3, mapped)
	require.Equal(t, []map[string]*types.Item{idKey("3")}, entries[0].Keys)
	require.Equal(t, []map[string]*types.Item{idKey("1"), idKey("2")}, entries[1].Keys)
	require.Empty(t, entries[2].Keys)
	require.Equal(t, 1, cap(entries[0].Keys), "an entry cannot append over the next one")
}

// getRequest are the load and the keys hook of a BatchGetItem for these tables and their keys.
func getRequest(tables map[string][]string) (func() []core.BatchGetEntry, func([]core.BatchGetEntry)) {
	load := func() []core.BatchGetEntry {
		entries := make([]core.BatchGetEntry, 0, len(tables))
		for ref := range tables {
			entries = append(entries, core.BatchGetEntry{Table: ref})
		}

		return entries
	}

	keys := func(entries []core.BatchGetEntry) {
		for i := range entries {
			for _, id := range tables[entries[i].Table] {
				entries[i].Keys = append(entries[i].Keys, idKey(id))
			}
		}
	}

	return load, keys
}

func seed(t *testing.T, e *Engine, ids ...string) {
	t.Helper()

	reqs := make([]core.WriteRequest, len(ids))
	for i, id := range ids {
		reqs[i] = putOf(id)
	}

	req, load := batchOf(map[string][]core.WriteRequest{"pokemons": reqs})
	_, err := e.BatchWriteItem(req, nil, load)
	require.NoError(t, err)
}

func TestBatchGetItemReadsTheKeysAndLeavesOutTheUnprocessedOnes(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	seed(t, e, "1", "2", "3")
	arm(e)

	load, keys := getRequest(map[string][]string{"pokemons": {"1", "2", "3", "4"}})

	var (
		got      []core.BatchGetEntry
		consumed []*capacity.Consumed
		asked    []int
	)

	err := e.BatchGetItem(&BatchGet{ReturnConsumedCapacity: "TOTAL"}, func(table string, i int) bool {
		require.Equal(t, "pokemons", table)

		asked = append(asked, i)

		return i == 1
	}, load, keys, func(entries []core.BatchGetEntry, c []*capacity.Consumed) {
		got, consumed = entries, c
	})
	require.NoError(t, err)

	require.Equal(t, []int{0, 1, 2, 3}, asked)
	require.Len(t, got, 1)
	require.Equal(t, []int{1}, got[0].Unprocessed)
	require.Len(t, got[0].Read, 4)
	require.Equal(t, idKey("1"), got[0].Read[0].Projected)
	require.Empty(t, got[0].Read[3].Projected, "a key that is not stored reads as nothing")

	require.Len(t, consumed, 1)
	require.InDelta(t, 1.5, consumed[0].CapacityUnits, 0, "three keys read eventually consistent: the unprocessed one is not billed")
}

func TestBatchGetItemNeverAsksTheUnprocessedWhenNoPredicateIsArmed(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	seed(t, e, "1")

	load, keys := getRequest(map[string][]string{"pokemons": {"1"}})

	err := e.BatchGetItem(&BatchGet{}, func(string, int) bool { t.Fatal("no predicate is armed"); return true }, load, keys,
		func(entries []core.BatchGetEntry, _ []*capacity.Consumed) { require.Empty(t, entries[0].Unprocessed) })
	require.NoError(t, err)
}

func TestBatchGetItemCountsTheKeysOfATableNamedTwiceAcrossItsEntries(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	seed(t, e, "1", "2", "3")
	arm(e)

	load, keys := getRequest(map[string][]string{"pokemons": {"1", "2"}, arnOfPokemons: {"3"}})

	var calls []tableCall

	err := e.BatchGetItem(&BatchGet{}, func(table string, i int) bool {
		calls = append(calls, tableCall{table, i})

		return false
	}, load, keys, func(entries []core.BatchGetEntry, _ []*capacity.Consumed) {
		require.Len(t, entries, 2)
		require.Equal(t, arnOfPokemons, entries[0].Table, "sorted by the reference as written")
	})
	require.NoError(t, err)
	require.Equal(t, []tableCall{{"pokemons", 0}, {"pokemons", 1}, {"pokemons", 2}}, calls,
		"the ARN entry comes first with one key, then the name entry goes on counting")
}

// An entry stores the index of its own keys that the emulation leaves out, not the one that counts across
// the entries of its table: the front end reads it against the keys of that entry.
func TestBatchGetItemStoresTheUnprocessedIndexOfTheKeysOfEachEntry(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	seed(t, e, "1", "2", "3")
	arm(e)

	load, keys := getRequest(map[string][]string{"pokemons": {"1", "2"}, arnOfPokemons: {"3"}})

	err := e.BatchGetItem(&BatchGet{}, func(_ string, i int) bool { return i == 1 }, load, keys,
		func(entries []core.BatchGetEntry, _ []*capacity.Consumed) {
			require.Len(t, entries, 2)
			require.Equal(t, arnOfPokemons, entries[0].Table)
			require.Empty(t, entries[0].Unprocessed, "the ARN entry counts the key 0 of the table, which is kept")
			require.Equal(t, []int{0}, entries[1].Unprocessed, "the key 1 of the table is the key 0 of the name entry")
		})
	require.NoError(t, err)
}

func TestBatchGetItemChecksTheDuplicatesOfATableNamedTwice(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	load, keys := getRequest(map[string][]string{"pokemons": {"1"}, arnOfPokemons: {"1"}})

	err := e.BatchGetItem(&BatchGet{}, nil, load, keys, func([]core.BatchGetEntry, []*capacity.Consumed) {
		t.Fatal("done runs only for a batch that was read")
	})
	requireError(t, err, "ValidationException", "Provided list of item keys contains duplicates")
}

// The order of the checks of a BatchGetItem (D13): the names sent with no projection, the legacy
// AttributesToGet, the emulated failure, and only then the keys.
func TestBatchGetItemChecksInOrderAndMapsTheKeysLast(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	e.SetFailure(errEmulated)

	run := func(entry core.BatchGetEntry) (int, error) {
		keyed := 0

		err := e.BatchGetItem(&BatchGet{}, nil,
			func() []core.BatchGetEntry { return []core.BatchGetEntry{entry} },
			func(entries []core.BatchGetEntry) {
				keyed++

				entries[0].Keys = []map[string]*types.Item{idKey("1")}
			},
			func([]core.BatchGetEntry, []*capacity.Consumed) { t.Fatal("done runs only for a batch that was read") })

		return keyed, err
	}

	keyed, err := run(core.BatchGetEntry{Table: "pokemons", Names: map[string]string{"#n": "name"}, AttributesToGet: true})
	requireError(t, err, "ValidationException", "ExpressionAttributeNames can only be specified when using expressions")
	require.Zero(t, keyed, "the names with no projection come before the legacy parameter and the failure")

	keyed, err = run(core.BatchGetEntry{Table: "pokemons", AttributesToGet: true})
	requireError(t, err, "ValidationException", "AttributesToGet")
	require.Zero(t, keyed, "the legacy parameter comes before the emulated failure")

	keyed, err = run(core.BatchGetEntry{Table: "pokemons"})
	require.Equal(t, errEmulated, err)
	require.Zero(t, keyed, "the keys are mapped after the emulated failure, where the old code did it")

	e.SetFailure(nil)

	var read bool

	err = e.BatchGetItem(&BatchGet{}, nil,
		func() []core.BatchGetEntry { return []core.BatchGetEntry{{Table: "pokemons"}} },
		func(entries []core.BatchGetEntry) { entries[0].Keys = []map[string]*types.Item{idKey("1")} },
		func([]core.BatchGetEntry, []*capacity.Consumed) { read = true })
	require.NoError(t, err)
	require.True(t, read)
}

func TestBatchGetItemFailsBeforeItMapsTheKeys(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	e.SetTableFailure("pokemons", "", errEmulated)

	load, _ := getRequest(map[string][]string{"pokemons": {"1"}})
	keyed := 0

	err := e.BatchGetItem(&BatchGet{}, nil, load, func([]core.BatchGetEntry) { keyed++ }, func([]core.BatchGetEntry, []*capacity.Consumed) {
		t.Fatal("done runs only for a batch that was read")
	})
	require.Equal(t, errEmulated, err)
	require.Zero(t, keyed)
}

// The failure of the batch is the one armed for the least name of table, whatever the reference that
// names it: an ARN (arn:...) sorts before names such as these, so the first entry is not always the one that wins.
func TestBatchGetItemFailureOfTheLeastTableNameWins(t *testing.T) {
	errOrders := errors.New("orders is down")
	errPokemons := errors.New("pokemons is down")
	errZeta := errors.New("zeta is down")

	arnOfZeta := strings.Replace(arnOfOrders, "table/orders", "table/zeta", 1)

	read := func(e *Engine, tables map[string][]string) error {
		load, keys := getRequest(tables)

		return e.BatchGetItem(&BatchGet{}, nil, load, keys, func([]core.BatchGetEntry, []*capacity.Consumed) {})
	}

	t.Run("a name and an ARN that name different tables", func(t *testing.T) {
		e := pokemonsEngine(t, sdkmap.EmptyAsNil)
		e.SetTableFailure("orders", "", errOrders)
		e.SetTableFailure("pokemons", "", errPokemons)

		require.Equal(t, errOrders, read(e, map[string][]string{"pokemons": {"1"}, arnOfOrders: {"1"}}))
	})

	t.Run("the ARN sorts first and its name is not the least", func(t *testing.T) {
		e := pokemonsEngine(t, sdkmap.EmptyAsNil)
		e.SetTableFailure("zeta", "", errZeta)
		e.SetTableFailure("pokemons", "", errPokemons)

		require.Equal(t, errPokemons, read(e, map[string][]string{"pokemons": {"1"}, arnOfZeta: {"1"}}),
			"the entry of the ARN is the first, but pokemons is the least name")
	})

	t.Run("only the table of the batch counts", func(t *testing.T) {
		e := pokemonsEngine(t, sdkmap.EmptyAsNil)
		e.SetTableFailure("orders", "", errOrders)
		e.SetTableFailure("zeta", "", errZeta)

		require.Equal(t, errZeta, read(e, map[string][]string{"pokemons": {"1"}, arnOfZeta: {"1"}}))
	})
}

func TestBatchGetItemRejectsAnInvalidModeOnlyAfterTheRead(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	arm(e)

	const invalidMode = "Value 'SOME' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"

	// the mode is rejected right after the read, so a predicate is never asked about a call that fails
	load, keys := getRequest(map[string][]string{"pokemons": {"1"}})
	asked := 0

	err := e.BatchGetItem(&BatchGet{ReturnConsumedCapacity: "SOME"}, func(string, int) bool { asked++; return false }, load, keys,
		func([]core.BatchGetEntry, []*capacity.Consumed) { t.Fatal("an invalid mode is an error") })
	requireError(t, err, "ValidationException", invalidMode)
	require.Zero(t, asked, "the call fails, so the predicate is not asked")

	// what fails in the read comes before the mode: a projection, then a table that is missing
	badProjection := func() []core.BatchGetEntry {
		return []core.BatchGetEntry{{Table: "pokemons", Projection: new("#undefined")}}
	}

	err = e.BatchGetItem(&BatchGet{ReturnConsumedCapacity: "SOME"}, func(string, int) bool { asked++; return false }, badProjection, keys,
		func([]core.BatchGetEntry, []*capacity.Consumed) { t.Fatal("a projection error is an error") })
	requireError(t, err, "ValidationException", "An expression attribute name used in the document path is not defined; attribute name: #undefined")
	require.NotContains(t, err.Error(), invalidMode, "the projection error beats the invalid mode")
	require.Zero(t, asked)

	load, keys = getRequest(map[string][]string{"missing": {"1"}})

	err = e.BatchGetItem(&BatchGet{ReturnConsumedCapacity: "SOME"}, nil, load, keys, func([]core.BatchGetEntry, []*capacity.Consumed) {})
	requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
}

// A read is billed by the stored item, by its consistency, whatever the projection (#282), and the
// reads of a table named twice add up under its name.
func TestBatchGetItemBillsTheStoredItemByItsConsistency(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	// about 5 KB: two 4 KB blocks, one for an eventually consistent read
	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: pokemon("1", strings.Repeat("x", 5000))})
	require.NoError(t, err)
	seed(t, e, "2")

	read := func(mode string, entries ...core.BatchGetEntry) []*capacity.Consumed {
		var consumed []*capacity.Consumed

		err := e.BatchGetItem(&BatchGet{ReturnConsumedCapacity: mode}, nil,
			func() []core.BatchGetEntry { return entries },
			func(es []core.BatchGetEntry) {
				for i := range es {
					es[i].Keys = []map[string]*types.Item{idKey(map[string]string{"pokemons": "1", arnOfPokemons: "2"}[es[i].Table])}
				}
			},
			func(_ []core.BatchGetEntry, c []*capacity.Consumed) { consumed = c })
		require.NoError(t, err)

		return consumed
	}

	consumed := read("TOTAL", core.BatchGetEntry{Table: "pokemons", ConsistentRead: true})
	require.Len(t, consumed, 1)
	require.InDelta(t, 2.0, consumed[0].CapacityUnits, 0, "a consistent read of two blocks")

	consumed = read("TOTAL", core.BatchGetEntry{Table: "pokemons"})
	require.InDelta(t, 1.0, consumed[0].CapacityUnits, 0, "an eventually consistent read of two blocks")

	consumed = read("TOTAL", core.BatchGetEntry{Table: "pokemons", ConsistentRead: true, Projection: new("id")})
	require.InDelta(t, 2.0, consumed[0].CapacityUnits, 0, "billed by the stored item, not by what the projection returns")

	consumed = read("INDEXES", core.BatchGetEntry{Table: "pokemons", ConsistentRead: true})
	require.True(t, consumed[0].Breakdown)
	require.InDelta(t, 2.0, consumed[0].TableUnits, 0)

	consumed = read("TOTAL", core.BatchGetEntry{Table: "pokemons"}, core.BatchGetEntry{Table: arnOfPokemons})
	require.Len(t, consumed, 1, "a table named twice is one table in the answer")
	require.Equal(t, "pokemons", consumed[0].TableName)
	require.InDelta(t, 1.5, consumed[0].CapacityUnits, 0, "1 for the big item and 0.5 for the small one, over both entries")

	require.Empty(t, read("NONE", core.BatchGetEntry{Table: "pokemons"}))
}

func TestBatchGetItemRunsItsHooksUnderTheClientLock(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)
	arm(e)

	load, keys := getRequest(map[string][]string{"pokemons": {"1"}})

	var seen []string

	err := e.BatchGetItem(&BatchGet{}, func(string, int) bool {
		if locked(e) {
			seen = append(seen, "unprocessed")
		}

		return false
	}, func() []core.BatchGetEntry {
		if locked(e) {
			seen = append(seen, "load")
		}

		return load()
	}, func(entries []core.BatchGetEntry) {
		if locked(e) {
			seen = append(seen, "keys")
		}

		keys(entries)
	}, func([]core.BatchGetEntry, []*capacity.Consumed) {
		if locked(e) {
			seen = append(seen, "done")
		}
	})
	require.NoError(t, err)
	require.Equal(t, []string{"load", "keys", "unprocessed", "done"}, seen)
}

// The items done reads can be the ones the table stores, so it reads them under the lock: a writer that
// updates the item meanwhile must not race with it. Run with -race.
func TestBatchGetAnswerMappedInDoneDoesNotRaceAWriter(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	_, err := put(e, types.PutItemInput{TableName: new("pokemons"), Item: map[string]*types.Item{"id": str("1"), "hp": str("0")}})
	require.NoError(t, err)

	var (
		wg   sync.WaitGroup
		done atomic.Int32
	)

	wg.Add(2)

	go func() {
		defer wg.Done()

		for range 300 {
			up := types.UpdateItemInput{
				TableName: new("pokemons"), Key: idKey("1"), UpdateExpression: "SET hp = :v, extra = :v",
				ExpressionAttributeValues: map[string]*types.Item{":v": str("x")}, ReturnValues: new("ALL_NEW"),
			}

			assert.NoError(t, e.UpdateItem(&Request{Table: up.TableName}, func() types.UpdateItemInput { return up }, ignore))
		}
	}()

	go func() {
		defer wg.Done()

		load, keys := getRequest(map[string][]string{"pokemons": {"1"}})

		for range 300 {
			err := e.BatchGetItem(&BatchGet{}, nil, load, keys, func(entries []core.BatchGetEntry, _ []*capacity.Consumed) {
				done.Add(1)

				for _, read := range entries[0].Read {
					for _, value := range read.Projected {
						_ = *value.S
					}
				}
			})
			assert.NoError(t, err)
		}
	}()

	wg.Wait()
	require.Equal(t, int32(300), done.Load(), "done ran for every read")
}

// The text of a BatchGetItem that asks for no key of a table, asserted whole.
func TestBatchGetItemWithNoKeysForATableAnswersTheExactTextOfDynamoDBLocal(t *testing.T) {
	e := pokemonsEngine(t, sdkmap.EmptyAsNil)

	load, keys := getRequest(map[string][]string{"pokemons": {}})

	err := e.BatchGetItem(&BatchGet{}, nil, load, keys, func([]core.BatchGetEntry, []*capacity.Consumed) {
		t.Fatal("done runs only for a batch that was read")
	})
	requireExactError(t, err, "ValidationException", "The list of keys in RequestItems for BatchGetItem is required: pokemons has empty list")
}
