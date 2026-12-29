package frontend

import (
	"github.com/truora/minidyn/capacity"
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

// Search is a Query or a Scan request, in the types of minidyn, but for what load maps: the checks
// that come before the table is read need only these fields, so a request that fails one of them maps
// nothing (the map-once rule of items.go and batches.go, #456). The Request holds the TableName, the
// ReturnConsumedCapacity and the three flags of the empty-map check: NamesEmpty and ValuesEmpty for the
// ExpressionAttributeNames and Values, and ExpressionSent for the expressions of the request, which
// are the KeyConditionExpression (a Query), FilterExpression and ProjectionExpression.
type Search struct {
	Request
	// Index is the IndexName, "" when the request names none.
	Index string
	// Limit and LimitSet are the Limit of a Query, and whether it sent one: the Query checks it right
	// after the table (#242). A Scan leaves them unset.
	Limit    int64
	LimitSet bool
	// ConsistentRead is the request's ConsistentRead, false when it sent none; it sets what a read bills.
	ConsistentRead bool
}

// SearchResult is the page a Query or a Scan answers, in the types of minidyn. Core returns shallow
// copies today, but its items can be the stored ones in the future, so a front end maps the page in
// its done function, which runs under the client lock (D7), and keeps no reference to it. The Count
// of the answer is the length of Items, whether or not the request asked for only the count.
type SearchResult struct {
	Items            []map[string]*types.Item
	LastEvaluatedKey map[string]*types.Item
	// ScannedCount is the number of items read before the filter expression ran.
	ScannedCount int64
	// Consumed is the capacity the request used, nil when it did not ask for it.
	Consumed *capacity.Consumed
}

// Query reads the items that match the key condition of the request, from the table or one of its
// indexes, a page at a time. load maps the request into core's input once the checks before the table
// is read have passed: the emulated failure, the name and the existence of the table, the Limit, the
// index and the empty maps. The engine sets TrackRead of that input; every other field is load's. done
// maps the page, under the lock, and only when the Query succeeded.
func (e *Engine) Query(req *Search, load func() core.QueryInput, done func(SearchResult)) error {
	return e.search(req, false, load, done)
}

// Scan reads the items of a table or an index, a page at a time, which a segment of the table can
// bound for a parallel Scan. load and done are Query's.
func (e *Engine) Scan(req *Search, load func() core.QueryInput, done func(SearchResult)) error {
	return e.search(req, true, load, done)
}

func (e *Engine) search(req *Search, scan bool, load func() core.QueryInput, done func(SearchResult)) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	mode, modeErr := capacity.ParseMode(req.ReturnConsumedCapacity)
	name := nameOf(req.Table)

	// the failure of an index applies to a request that names the index
	if ferr := e.failureErrFor(name, req.Index); ferr != nil {
		return ferr
	}

	if err := e.checkTableName(req.Table); err != nil {
		enums := core.RequestEnums{ReturnConsumedCapacity: req.ReturnConsumedCapacity}
		if both := core.TableNameAndEnumsError(core.OtherOperation, req.Table, enums); both != nil {
			return sdkmap.MapKnownError(both)
		}

		return err
	}

	// An invalid mode is reported ahead of the table and the rest of the request, but for a Limit or a
	// TotalSegments out of range (#463).
	if modeErr != nil {
		if err := load().ValidateBounds(); err != nil {
			return sdkmap.MapKnownError(err)
		}

		return sdkmap.MapKnownError(modeErr)
	}

	table, err := e.getTable(name)
	if err != nil {
		return err
	}

	// After the Limit of a Query and the index, which Local looks at first (#242).
	if presentErr := sdkmap.MapKnownError(table.ValidateSearchPresent(core.SearchPresent{
		Scan: scan, Limit: req.Limit, LimitSet: req.LimitSet, Index: req.Index,
		NamesEmpty: req.NamesEmpty, ValuesEmpty: req.ValuesEmpty, Sent: req.ExpressionSent,
	})); presentErr != nil {
		return presentErr
	}

	// Core checks the whole request, in DynamoDB's order, before it reads an item (#242).
	in := load()
	in.TrackRead = mode != capacity.ModeNone

	res, err := table.SearchData(in)
	if err != nil {
		return sdkmap.MapKnownError(err)
	}

	page := SearchResult{Items: res.Items, LastEvaluatedKey: res.LastEvaluatedKey, ScannedCount: res.ScannedCount}

	page.Consumed = capacity.ForSearch(mode, name, req.Index, table.IndexKind(req.Index), res, req.ConsistentRead)

	done(page)

	return nil
}
