package frontend

import (
	"github.com/truora/minidyn/capacity"
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

// Request is what a single-item operation reads of its request before the request's items are mapped:
// the checks that come first (D13) need only this, so a request that fails one of them maps nothing.
// An operation takes the rest as two functions, and not as fields of the request: load maps the
// request once the table is found, and done maps the answer. A function that only the engine calls
// stays on the caller's stack, where a field of the request would share the fate of its strings, which
// end up in an error. Both run under the client lock (D7), so they are front-end code that must not
// call the engine.
type Request struct {
	// Table is the TableName, which may be an ARN. It is nil for a null one, which only raw JSON sends.
	Table *string
	// ReturnConsumedCapacity is the text of the request's ReturnConsumedCapacity, "" when it sent none.
	// An invalid one is reported ahead of the rest of the request (#463).
	ReturnConsumedCapacity string
	// ReturnValues and ReturnValuesOnConditionCheckFailure are those of a write, "" when it sent none,
	// which are checked with ReturnConsumedCapacity.
	ReturnValues, ReturnValuesOnConditionCheckFailure string
	// NamesEmpty and ValuesEmpty say the request sent its ExpressionAttributeNames or Values as {},
	// which is not the same as not sending them (core.EmptyMap of the SDK's map). Operations that
	// take no values leave ValuesEmpty false.
	NamesEmpty, ValuesEmpty bool
	// ExpressionSent says the request sent an expression, whatever its text (core.AnySent): the
	// ConditionExpression of a write, the ProjectionExpression of a read. An UpdateItem leaves the
	// three fields above false: core checks its maps itself, in its place among the other checks.
	ExpressionSent bool
}

// Result is what a single-item operation answers, in the types of minidyn. Its item can be the item
// the table stores, not a copy of it, so a front end maps it in its done function, which runs under
// the client lock (D7), and keeps no reference to it.
type Result struct {
	// Item is the item the operation returns: the old or the new one of a write that asked for it, the
	// projected item of a GetItem, nil when there is none.
	Item map[string]*types.Item
	// Consumed is the capacity the request used, nil when it did not ask for it.
	Consumed *capacity.Consumed
}

// GetItem is a GetItem request in the types of minidyn, but for its key.
type GetItem struct {
	Request
	// Projection and Names are the ProjectionExpression and the ExpressionAttributeNames.
	Projection *string
	Names      map[string]string
	// AttributesToGet says the request sent the legacy AttributesToGet, which the table rejects (#156).
	AttributesToGet bool
	// ConsistentRead is the request's ConsistentRead, false when it sent none.
	ConsistentRead bool
}

// checkRequest runs the checks that every single-item operation makes first, in the order of D13: an
// emulated failure, the name of the table and the enums of the request (#463) and, when the operation
// takes the maps, an expression map sent as {}. Callers must hold the lock.
func (e *Engine) checkRequest(op core.Operation, req *Request, maps bool) error {
	if ferr := e.failureErrFor(nameOf(req.Table), ""); ferr != nil {
		return ferr
	}

	enums := core.RequestEnums{
		ReturnValues:                        req.ReturnValues,
		ReturnValuesOnConditionCheckFailure: req.ReturnValuesOnConditionCheckFailure,
		ReturnConsumedCapacity:              req.ReturnConsumedCapacity,
	}

	if err := e.checkTableName(req.Table); err != nil {
		if both := core.TableNameAndEnumsError(op, req.Table, enums); both != nil {
			return sdkmap.MapKnownError(both)
		}

		return err
	}

	if err := core.ValidateRequestEnums(op, enums); err != nil {
		return sdkmap.MapKnownError(err)
	}

	if !maps {
		return nil
	}

	return sdkmap.MapKnownError(core.ValidateEmptyAttributeMaps(req.NamesEmpty, req.ValuesEmpty, req.ExpressionSent))
}

// prepareWrite is the start of every write: the checks of the request, the table and the capacity
// mode. maps says whether the operation takes the expression maps (UpdateItem leaves them to core).
// Callers must hold the lock.
func (e *Engine) prepareWrite(op core.Operation, req *Request, maps bool) (*core.Table, capacity.Mode, error) {
	// checkRequest reports an invalid mode, which is ModeNone here.
	mode, _ := capacity.ParseMode(req.ReturnConsumedCapacity)

	if err := e.checkRequest(op, req, maps); err != nil {
		return nil, mode, err
	}

	// DynamoDB looks the table up before the rest of the request, which core checks in its order (#243).
	table, err := e.getTable(nameOf(req.Table))

	return table, mode, err
}

// PutItem inserts or replaces an item. load maps the request once the checks before the table have
// passed: the engine sets its TableName from req, so load need not. done maps
// the answer, under the lock, and only when the item was put.
func (e *Engine) PutItem(req *Request, load func() types.PutItemInput, done func(Result)) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	table, mode, err := e.prepareWrite(core.PutItemOperation, req, true)
	if err != nil {
		return err
	}

	in := load()
	in.TableName = req.Table

	var before map[string]*types.Item
	if mode != capacity.ModeNone {
		before = table.StoredItem(in.Item)
	}

	// an error of core.Table.Put always comes with a nil item
	item, err := table.Put(&in)
	if err != nil {
		return sdkmap.MapKnownError(core.PutItemError(err))
	}

	done(Result{Item: item, Consumed: capacity.ForItemWrite(mode, table, nameOf(req.Table), in.Item, before, in.Item)})

	return nil
}

// DeleteItem removes an item. load is PutItem's. done maps the answer, under the lock, when the item
// was deleted: the old item when ReturnValues asks for it, and the capacity.
func (e *Engine) DeleteItem(req *Request, load func() types.DeleteItemInput, done func(Result)) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	table, mode, err := e.prepareWrite(core.DeleteItemOperation, req, true)
	if err != nil {
		return err
	}

	in := load()
	in.TableName = req.Table

	// Delete only returns the old item for ALL_OLD, so measure it before deleting.
	var stored map[string]*types.Item
	if mode != capacity.ModeNone {
		stored = table.StoredItem(in.Key)
	}

	item, err := table.Delete(&in)
	if err != nil {
		return sdkmap.MapKnownError(err)
	}

	done(Result{Item: item, Consumed: capacity.ForItemWrite(mode, table, nameOf(req.Table), in.Key, stored, nil)})

	return nil
}

// UpdateItem modifies the attributes of an item with an update expression. load is PutItem's. done
// maps the answer, under the lock, when the item was updated: the old or the new item or attributes
// when ReturnValues asks for them, and the capacity.
func (e *Engine) UpdateItem(req *Request, load func() types.UpdateItemInput, done func(Result)) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	table, mode, err := e.prepareWrite(core.UpdateItemOperation, req, false)
	if err != nil {
		return err
	}

	in := load()
	in.TableName = req.Table

	var before map[string]*types.Item
	if mode != capacity.ModeNone {
		before = table.StoredItem(in.Key)
	}

	item, err := table.Update(&in)
	if err != nil {
		return sdkmap.MapKnownError(core.UpdateItemError(err))
	}

	var after map[string]*types.Item
	if mode != capacity.ModeNone {
		after = table.StoredItem(in.Key)
	}

	done(Result{Item: item, Consumed: capacity.ForItemWrite(mode, table, nameOf(req.Table), in.Key, before, after)})

	return nil
}

// GetItem reads the item with the key, projected, and answers no item when none is stored. key maps
// the key of the request once the checks before the table have passed. done maps the answer, under the
// lock, when the read succeeded.
func (e *Engine) GetItem(req *GetItem, key func() map[string]*types.Item, done func(Result)) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	// checkRequest reports an invalid mode, which is ModeNone here.
	mode, _ := capacity.ParseMode(req.ReturnConsumedCapacity)

	if err := e.checkRequest(core.GetItemOperation, &req.Request, true); err != nil {
		return err
	}

	// DynamoDB reports the legacy parameters after the format of the table name and before the
	// table is looked up (#156).
	if err := core.ValidateLegacyParameters(types.LegacyParameters{AttributesToGet: req.AttributesToGet}); err != nil {
		return sdkmap.MapKnownError(err)
	}

	// Names with no projection to use them are reported before the table is looked up (#243).
	if err := core.ValidateReadNamesNeedProjection(req.Projection, req.Names); err != nil {
		return sdkmap.MapKnownError(err)
	}

	name := nameOf(req.Table)

	table, err := e.getTable(name)
	if err != nil {
		return err
	}

	itemKey := key()

	read, err := table.GetItem(itemKey, req.Projection, req.Names)
	if err != nil {
		return sdkmap.MapKnownError(err)
	}

	res := Result{Item: read.Projected}

	if mode != capacity.ModeNone {
		// a read is billed by the stored item, whatever the projection, or by the key when nothing is stored
		billed := read.Stored
		if len(billed) == 0 {
			billed = itemKey
		}

		res.Consumed = capacity.ForRead(mode, name, "", "", capacity.Size(billed), req.ConsistentRead)
	}

	done(res)

	return nil
}
