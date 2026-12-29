package frontend

import (
	"cmp"
	"slices"

	"github.com/truora/minidyn/capacity"
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

// The batches map once, as the transactions do (transactions.go): a front end turns its request into
// the types of minidyn at most once, and never earlier than the old code first mapped it, and the
// engine runs every loop over the result. What a batch holds is, in the order DynamoDB Local reads it:
//   - BatchWriteItem: one load, which runs after the emulated failure and maps every request, because
//     the whole batch is validated before any request is applied (D8);
//   - BatchGetItem: a load of the cheap fields of each entry, which runs first, and one bulk keys
//     hook that maps all the keys, after the names sent with no projection, the legacy parameters and
//     the emulated failure, which is where the old code mapped them.
//
// The tables of a batch are a map in the SDK's request, which has no order. A write goes through
// them sorted by name, after NewBatchWrite merged a table named twice, and a get goes through its
// entries sorted by the reference as the request wrote it. That is minidyn's existing order (DynamoDB
// Local goes through them in the order of the wire, which a Go map cannot carry). Only the apply walk of
// BatchWriteItem, and so the order in which the unprocessed predicate is called across tables, went
// through the map before; the emulated failure, BatchGetItem, the checks of core and the capacity
// were sorted already, so no answer changes. A table named twice, by its name and by its
// ARN, is merged by NewBatchWrite before the engine, and read entry by entry by BatchGetItem.
//
// load, keys, done and unprocessed are front-end code that the engine runs under the client lock (D7),
// and they must not call the engine, except that unprocessed may read UnprocessedMatcher.

// BatchWriteLimit is the most requests a BatchWriteItem takes, over all its tables.
const BatchWriteLimit = 25

// BatchWrite is what a BatchWriteItem request says before its requests are mapped. NewBatchWrite
// builds it.
type BatchWrite struct {
	// Tables are the tables of the batch, by name: NewBatchWrite has merged a table named twice, by its
	// name and its ARN, into one entry with the requests of both, so its keys are compared with each
	// other (#348). The engine sorts them by Table. The load function sets their Requests, and the
	// engine sets their Unprocessed.
	Tables []BatchWriteTable
	// Requests is the number of requests of the batch, over all its tables.
	Requests int
	// ListsErr is the error of an entry without requests in a batch that names a table by its ARN, as
	// Local checks it, by the reference the request wrote, which the merge of the tables would hide. It
	// is the first thing the engine reports.
	ListsErr error
	// Malformed says a request of the batch sets both Put and Delete, or neither, and MalformedTable and
	// MalformedIndex name the first one, by table and position.
	Malformed      bool
	MalformedTable string
	MalformedIndex int
	// ReturnConsumedCapacity is the text of the request's ReturnConsumedCapacity, "" when it sent none.
	ReturnConsumedCapacity string
}

// BatchWriteTable is a table of a BatchWriteItem.
type BatchWriteTable struct {
	// Table is the name of the table.
	Table string
	// Requests are the puts and deletes of the table, in the order of the request. The load function
	// sets them.
	Requests []core.WriteRequest
	// Unprocessed are the indexes, ascending, of the requests that the emulation left out. The engine
	// sets them.
	Unprocessed []int
}

// NewBatchWrite reads a BatchWriteItem request, as the request wrote its tables, and returns what the
// engine needs and the lists of requests by table name, merged: the empty lists of a batch that names
// an ARN, the number of requests, the first request that malformed says is not a put or a delete (the
// one with the least reference, and the least position in it), and the tables. The requests of the
// returned map are the ones load, the unprocessed predicate and UnprocessedWrites index.
func NewBatchWrite[V any](requestItems map[string][]V, malformed func(V) bool, returnConsumedCapacity string) (BatchWrite, map[string][]V) {
	req := BatchWrite{ReturnConsumedCapacity: returnConsumedCapacity}

	arn := sdkmap.NamesATableARN(requestItems)
	if arn {
		req.ListsErr = core.ValidateBatchWriteLists(sdkmap.ListLengths(requestItems))
	}

	for ref, reqs := range requestItems {
		for i, r := range reqs {
			if malformed(r) && (!req.Malformed || ref < req.MalformedTable || (ref == req.MalformedTable && i < req.MalformedIndex)) {
				req.Malformed, req.MalformedTable, req.MalformedIndex = true, ref, i
			}

			req.Requests++
		}
	}

	if arn {
		requestItems = mergeBatchWriteTables(requestItems)
	}

	req.Tables = make([]BatchWriteTable, 0, len(requestItems))
	for name := range requestItems {
		req.Tables = append(req.Tables, BatchWriteTable{Table: name})
	}

	return req, requestItems
}

// mergeBatchWriteTables names the tables of a batch by their names, where the request names them by
// ARN. A table named twice, by its name and by an ARN, is one table with the requests of both, so its
// keys are compared with each other. DynamoDB Local keeps them apart (#348).
func mergeBatchWriteTables[V any](requestItems map[string][]V) map[string][]V {
	merged := make(map[string][]V, len(requestItems))

	for _, ref := range sdkmap.TableNames(requestItems) {
		name := core.TableNameOf(ref)

		if reqs, again := merged[name]; again {
			merged[name] = append(reqs[:len(reqs):len(reqs)], requestItems[ref]...)
		} else {
			merged[name] = requestItems[ref]
		}
	}

	return merged
}

// MapBatchWrite sets the Requests of the tables from the lists of the request, one core.WriteRequest
// for each, mapped by one. The requests of all the tables share one slice.
func MapBatchWrite[V any](tables []BatchWriteTable, requestItems map[string][]V, one func(V) core.WriteRequest) {
	total := 0
	for i := range tables {
		total += len(requestItems[tables[i].Table])
	}

	all := make([]core.WriteRequest, 0, total)

	for i := range tables {
		start := len(all)

		for _, req := range requestItems[tables[i].Table] {
			all = append(all, one(req))
		}

		tables[i].Requests = all[start:len(all):len(all)]
	}
}

// UnprocessedWrites rebuilds the UnprocessedItems of a BatchWriteItem from the requests of the
// front end, with the indexes the engine answered: the requests it left out, by table, in the order
// of the request. It is never nil.
func UnprocessedWrites[V any](tables []BatchWriteTable, requestItems map[string][]V) map[string][]V {
	out := map[string][]V{}

	for i := range tables {
		t := &tables[i]
		if len(t.Unprocessed) == 0 {
			continue
		}

		reqs := requestItems[t.Table]
		left := make([]V, len(t.Unprocessed))

		for j, at := range t.Unprocessed {
			left[j] = reqs[at]
		}

		out[t.Table] = left
	}

	return out
}

// BatchWriteItem puts and deletes the requests of a batch, in the order of D13 and D8: it applies
// none of them if any is invalid.
//  1. an entry without requests in a batch that names a table by its ARN (ListsErr), a request that
//     sets both Put and Delete, or neither (the first by table and position), then more than
//     BatchWriteLimit requests;
//  2. the emulated failure, global or armed for any table of the batch, the first by the order of the
//     tables;
//  3. an invalid ReturnConsumedCapacity (#463), after a batch without tables, a table without
//     requests and a table name DynamoDB does not accept (core.ValidateBatchWriteEntries);
//  4. core.ValidateBatchWrite over the requests that load maps: the tables and their lists, the
//     values, the names of the tables, then each request of each table in order, and a table that is
//     missing last;
//  5. the requests in order, table by table, each unless unprocessed names it.
//
// load runs after the emulated failure, once, and sets the Requests of every table in req. unprocessed
// says whether request i of the list of a table, by its name, is left out instead of applied. The
// engine never calls it when no predicate is armed (SetUnprocessedMatcher), and calls it under the
// lock, in the order of the tables and of the requests, so it may read UnprocessedMatcher and must not
// call anything else of the engine. The consumed capacity is the call's, nil when it was not asked
// for. An error of the engine is a finished SDK error. Unprocessed is set in the tables of req.
func (e *Engine) BatchWriteItem(req *BatchWrite, unprocessed func(table string, i int) bool, load func(tables []BatchWriteTable)) ([]*capacity.Consumed, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if len(e.unprocessedMatchers) == 0 {
		unprocessed = nil
	}

	if req.ListsErr != nil {
		return nil, sdkmap.MapKnownError(req.ListsErr)
	}

	if req.Malformed {
		return nil, sdkmap.MapKnownError(core.BatchWriteShapeError(req.MalformedTable, req.MalformedIndex))
	}

	if req.Requests > BatchWriteLimit {
		return nil, sdkmap.MapKnownError(core.TooManyItemsError("BatchWriteItem", req.Requests, BatchWriteLimit))
	}

	slices.SortFunc(req.Tables, func(a, b BatchWriteTable) int { return cmp.Compare(a.Table, b.Table) })

	if err := e.tableFailure(len(req.Tables), func(i int) string { return req.Tables[i].Table }); err != nil {
		return nil, err
	}

	load(req.Tables)

	mode, modeErr := capacity.ParseMode(req.ReturnConsumedCapacity)
	if modeErr != nil {
		return nil, batchWriteModeError(req.Tables, modeErr)
	}

	if err := e.validateBatchWrite(req.Tables); err != nil {
		return nil, err
	}

	var acc *capacity.WriteAccumulator
	if mode != capacity.ModeNone {
		acc = capacity.NewWriteAccumulator()
	}

	for i := range req.Tables {
		if err := e.applyBatchWrite(&req.Tables[i], unprocessed, mode, acc); err != nil {
			return nil, err
		}
	}

	if acc == nil {
		return nil, nil
	}

	return acc.Consumed(mode), nil
}

// batchWriteModeError is the answer to a batch with an invalid ReturnConsumedCapacity: that error,
// or the one of the lists of its tables, which DynamoDB reports alone (#463).
func batchWriteModeError(tables []BatchWriteTable, modeErr error) error {
	lengths := make(map[string]int, len(tables))
	for i := range tables {
		lengths[tables[i].Table] = len(tables[i].Requests)
	}

	if err := core.ValidateBatchWriteEntries(lengths); err != nil {
		return sdkmap.MapKnownError(err)
	}

	return sdkmap.MapKnownError(modeErr)
}

// tableFailure is the emulated failure of a batch: the global one, or the one armed for the table of
// any of the n entries of the batch, the first by the least name of the table. name gives the name of
// entry i.
func (e *Engine) tableFailure(n int, name func(i int) string) error {
	if e.forceFailureErr != nil {
		return e.forceFailureErr
	}

	if len(e.tableFailureErrs) == 0 {
		return nil
	}

	var (
		first     error
		firstName string
	)

	for i := range n {
		table := name(i)

		if err := e.failureErrFor(table, ""); err != nil && (first == nil || table < firstName) {
			first, firstName = err, table
		}
	}

	return first
}

// validateBatchWrite runs core.ValidateBatchWrite over the tables, by their names.
func (e *Engine) validateBatchWrite(tables []BatchWriteTable) error {
	requests := make(map[string][]core.WriteRequest, len(tables))
	for i := range tables {
		requests[tables[i].Table] = tables[i].Requests
	}

	lookup := func(name string) (*core.Table, bool) {
		table, ok := e.tables[name]

		return table, ok
	}

	if err := core.ValidateBatchWrite(lookup, requests); err != nil {
		return sdkmap.MapKnownError(err)
	}

	return nil
}

// applyBatchWrite applies the requests of a table that the emulation does not leave out, and bills
// them into acc when the call asked for consumed capacity. Sizes are measured before the request is
// applied: a delete bills the item it removes and a put the larger of the item it replaces and the
// item it writes. Callers must hold the lock, and the batch must have been validated.
func (e *Engine) applyBatchWrite(t *BatchWriteTable, unprocessed func(table string, i int) bool, mode capacity.Mode, acc *capacity.WriteAccumulator) error {
	name := t.Table
	table := e.tables[name]

	for i := range t.Requests {
		if unprocessed != nil && unprocessed(name, i) {
			t.Unprocessed = append(t.Unprocessed, i)

			continue
		}

		// The batch is valid: a request sets a Put or, if not, a Delete.
		r := &t.Requests[i]
		target := capacity.WriteTarget{Table: name, Kind: capacity.WriteDelete, Key: r.Delete}

		if r.Put != nil {
			target.Kind, target.Key = capacity.WritePut, r.Put
		}

		if mode != capacity.ModeNone {
			target.Snapshot(e.tableOrNil)
		}

		// validateBatchWrite checked every request, so it is written without its checks again.
		var err error
		if r.Put != nil {
			err = table.PutValidated(r.Put)
		} else {
			err = table.DeleteValidated(r.Delete)
		}

		if err != nil {
			return sdkmap.MapKnownError(err)
		}

		if mode != capacity.ModeNone {
			size, indexes := target.Bill(e.tableOrNil)
			acc.Add(name, size, indexes, 1)
		}
	}

	return nil
}

// BatchGet is what a BatchGetItem request says before its keys are mapped.
type BatchGet struct {
	// ReturnConsumedCapacity is the text of the request's ReturnConsumedCapacity, "" when it sent none.
	ReturnConsumedCapacity string
}

// BatchGetItem reads the keys of a batch, in the order of D13: the names sent with no projection of
// any entry (#446), the legacy parameters of each entry, the emulated failure (global or armed for any
// table), the checks of the keys of the whole batch (core.ValidateBatchGetKeys), the tables and keys of
// every entry, then the names, projection and read of each entry (core.ReadBatchGet). An invalid
// ReturnConsumedCapacity answers instead of an error of the names or the legacy parameters, ahead of
// the failure, and right after the failure otherwise, but after the errors of the lengths of the
// batch (#463). A batch that fails is rejected before the unprocessed predicate is asked, so it asks
// it nothing.
//
// load runs first and returns the cheap fields of the entries: Table, as the request wrote it (a name
// or an ARN), Projection, Names, AttributesToGet and ConsistentRead. The entries are an entry for each
// reference of the request, which the engine sorts by Table. A table named twice is two entries, read
// one after the other and answered as one by the front end. keys runs once, where the old code mapped
// the keys, after the emulated failure, and sets the Keys of every entry; it does not run when an
// earlier check fails.
//
// unprocessed says whether key i of the table, by its name, is left out of the answer, where i counts
// the keys of the entries of one table one after the other. Every key is read and checked, the ones
// it leaves out included. The engine never calls it when no predicate is armed (SetUnprocessedMatcher),
// and calls it under the lock, in the order of the entries and of the keys, so it may read
// UnprocessedMatcher and must not call anything else of the engine.
//
// done maps the answer, under the lock, because the Projected items of the entries can be the items the
// tables store: an entry has its Read, one ReadItem for each key, and its Unprocessed indexes, and
// consumed is the capacity of the call, nil when it was not asked for. done runs when the read
// succeeded and the mode is valid, and it keeps no reference to the entries.
func (e *Engine) BatchGetItem(req *BatchGet, unprocessed func(table string, i int) bool, load func() []core.BatchGetEntry, keys func(entries []core.BatchGetEntry), done func(entries []core.BatchGetEntry, consumed []*capacity.Consumed)) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if len(e.unprocessedMatchers) == 0 {
		unprocessed = nil
	}

	entries := load()

	slices.SortFunc(entries, func(a, b core.BatchGetEntry) int { return cmp.Compare(a.Table, b.Table) })

	mode, modeErr := capacity.ParseMode(req.ReturnConsumedCapacity)

	if err := batchGetParameters(entries); err != nil {
		if modeErr != nil {
			return sdkmap.MapKnownError(modeErr)
		}

		return sdkmap.MapKnownError(err)
	}

	if err := e.tableFailure(len(entries), func(i int) string { return core.TableNameOf(entries[i].Table) }); err != nil {
		return err
	}

	keys(entries)

	if modeErr != nil {
		return batchGetModeError(entries, modeErr)
	}

	if err := e.validateBatchGetKeys(entries); err != nil {
		return err
	}

	// core.ReadBatchGet checks the batch in Local's order (the tables and keys of every entry, then the
	// projection of each entry) and reads the items of an entry as its projection passes.
	lookup := func(ref string) (*core.Table, error) { return e.getTable(core.TableNameOf(ref)) }
	if err := core.ReadBatchGet(entries, lookup); err != nil {
		return sdkmap.MapKnownError(err)
	}

	var units map[string]float64
	if mode != capacity.ModeNone {
		units = map[string]float64{}
	}

	for i := range entries {
		e.answerBatchGetEntry(entries, i, unprocessed, units)
	}

	done(entries, capacity.ConsumedByTable(mode, units))

	return nil
}

// batchGetParameters checks what the entries of a BatchGetItem say besides their keys, ahead of the
// emulated failure: names sent with no projection, then the legacy parameters.
func batchGetParameters(entries []core.BatchGetEntry) error {
	if err := core.ValidateBatchGetNamesNeedProjection(entries); err != nil {
		return err
	}

	for i := range entries {
		if err := core.ValidateLegacyParameters(types.LegacyParameters{AttributesToGet: entries[i].AttributesToGet}); err != nil {
			return err
		}
	}

	return nil
}

// batchGetModeError is the answer to a batch with an invalid ReturnConsumedCapacity: that error, or
// the one of the lengths of its lists, which DynamoDB reports alone (#463).
func batchGetModeError(entries []core.BatchGetEntry, modeErr error) error {
	lengths := make(map[string]int, len(entries))
	for i := range entries {
		lengths[entries[i].Table] = len(entries[i].Keys)
	}

	if err := core.ValidateBatchGetLists(lengths); err != nil {
		return sdkmap.MapKnownError(err)
	}

	return sdkmap.MapKnownError(modeErr)
}

// answerBatchGetEntry says which keys of entry i the emulation leaves out and, when units is not nil,
// adds the read capacity of the others to the units of its table. A read is billed by the stored item,
// whatever the projection (#282).
func (e *Engine) answerBatchGetEntry(entries []core.BatchGetEntry, i int, unprocessed func(table string, i int) bool, units map[string]float64) {
	entry := &entries[i]
	name := core.TableNameOf(entry.Table)

	// the keys of a table named twice go on counting where the entry before it stopped
	first := 0

	if unprocessed != nil {
		for _, before := range entries[:i] {
			if core.TableNameOf(before.Table) == name {
				first += len(before.Keys)
			}
		}
	}

	sum := 0.0

	for j := range entry.Keys {
		if unprocessed != nil && unprocessed(name, first+j) {
			entry.Unprocessed = append(entry.Unprocessed, j)

			continue
		}

		if units != nil {
			sum += capacity.ReadUnits(capacity.Size(entry.Read[j].Stored), entry.ConsistentRead)
		}
	}

	if units != nil {
		units[name] += sum
	}
}

// MapBatchGetKeys sets the Keys of the entries from the keys of the request, found by the reference of
// each entry: keys lists the keys of a table's request and one maps a key, once. The keys of all the
// entries share one slice.
func MapBatchGetKeys[V, K any](entries []core.BatchGetEntry, requestItems map[string]V, keys func(V) []K, one func(K) map[string]*types.Item) {
	total := 0
	for i := range entries {
		total += len(keys(requestItems[entries[i].Table]))
	}

	all := make([]map[string]*types.Item, 0, total)

	for i := range entries {
		start := len(all)

		for _, key := range keys(requestItems[entries[i].Table]) {
			all = append(all, one(key))
		}

		entries[i].Keys = all[start:len(all):len(all)]
	}
}

// validateBatchGetKeys runs the checks DynamoDB makes on the keys of a BatchGetItem before it looks at
// any of them (core.ValidateBatchGetKeys), by the reference of each entry, then once more with the
// entries of one table, named by its name and by its ARN, as one list of keys for the duplicates.
func (e *Engine) validateBatchGetKeys(entries []core.BatchGetEntry) error {
	requests := make(map[string][]map[string]*types.Item, len(entries))
	named := false

	for i := range entries {
		requests[entries[i].Table] = entries[i].Keys
		named = named || core.TableNameOf(entries[i].Table) != entries[i].Table
	}

	if err := core.ValidateBatchGetKeys(requests); err != nil {
		return sdkmap.MapKnownError(err)
	}

	if !named {
		return nil
	}

	merged := make(map[string][]map[string]*types.Item, len(entries))
	for i := range entries {
		name := core.TableNameOf(entries[i].Table)
		merged[name] = append(merged[name], entries[i].Keys...)
	}

	if len(merged) == len(entries) {
		return nil
	}

	if err := core.ValidateBatchGetKeys(merged); err != nil {
		return sdkmap.MapKnownError(err)
	}

	return nil
}
