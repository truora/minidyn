package frontend

import (
	"github.com/truora/minidyn/capacity"
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/types"
)

// A transaction is mapped once: the front end turns its request into the types of minidyn, and the
// engine runs every loop over the result. The checks that come before any of it read only what the
// request struct holds, and the mapping runs in functions the engine calls at most once, under the
// client lock (D7), when it first needs it. Map once means at most once, and never earlier than the
// old code first mapped it: the timing is per operation.
//   - TransactWriteItems: load runs after the item count, the token length and an emulated failure
//     (a failure armed for a table is checked after load, as it needs the tables of the operations).
//   - TransactGetItems: load runs right after the item count, because an entry without a Get answers
//     before the emulated failure. It returns only the cheap fields; the key of each entry is mapped
//     by the key hook, in the walk, where the old code mapped it.
//
// A load, key or done function is front-end code that must not call the engine.

// TransactWrite is what a TransactWriteItems request says before its members are mapped.
type TransactWrite struct {
	// Items is the number of members of TransactItems, and ItemsNull says the list is null, which
	// only raw JSON sends.
	Items     int
	ItemsNull bool
	// NullEntries marks the members of TransactItems that are null, which only raw JSON sends. It
	// is nil when none is.
	NullEntries []bool
	// Token is the ClientRequestToken, nil when the request sent none.
	Token *string
	// ReturnConsumedCapacity is the text of the request's ReturnConsumedCapacity, "" when it sent none.
	ReturnConsumedCapacity string
}

// TransactWriteItems applies the operations of a transaction atomically, in the order of D13 (#243):
//  1. the item count and the ClientRequestToken length (#319);
//  2. the emulated failure;
//  3. the walk of the members in request order (core.ValidateWriteValues, #291): for each its
//     operation count, empty maps, placeholder keys, numbers and values, then its own expressions,
//     then the names and values it does not use;
//  4. the ClientRequestToken lookup, which an error of the walk's numbers, operation count,
//     placeholder keys, ReturnValuesOnConditionCheckFailure or unused names and values precedes but
//     one of an item's expressions follows (#345, #463, #470);
//  5. each item in its turn (core.ApplyTransactWrite, #450): its table (the name, then the lookup),
//     its key, the missing ConditionExpression of a ConditionCheck, its condition and write, a second
//     operation on its target. The first error of the request ends the walk there, so a later item's
//     missing table does not come before an earlier item's error.
//
// The walk checks an item's ReturnValuesOnConditionCheckFailure ahead of its expressions and of the
// token lookup, but after its numbers and attribute names, and ahead of any item's size (#463),
// which DynamoDB Local does not check at all in a transaction (see e2e/README.md, "Intentional
// divergences", TestE2E_TransactReturnValuesOnConditionCheckFailureInvalidValue). An invalid
// ReturnConsumedCapacity is reported before the walk (#463), after the table names.
//
// load runs after the item count, the token length and an emulated failure that needs no operation
// (a failure armed for a table runs after it). It maps the request into one core.TransactWriteOp
// per operation, in request order. The contract the engine relies on: every Index is less than
// req.Items, and the operations are grouped by ascending Index (the operations of an item are next
// to each other; an item that sets none has none). The engine names the table of every operation
// by its name where the request wrote an ARN (#348), in place, before the token is bound to the
// request: the name and the ARN of a table are the same parameter (#470). It returns the capacity of
// the call, or of the call it replays.
func (e *Engine) TransactWriteItems(req *TransactWrite, load func() []core.TransactWriteOp) ([]*capacity.Consumed, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := core.ValidateTransactWriteCount(req.Items, req.ItemsNull); err != nil {
		return nil, sdkmap.MapKnownError(err)
	}

	if err := core.ValidateClientRequestToken(req.Token); err != nil {
		return nil, sdkmap.MapKnownError(err)
	}

	mode, modeErr := capacity.ParseMode(req.ReturnConsumedCapacity)

	ops, err := e.loadOperations(load)
	if err != nil {
		return nil, err
	}

	if modeErr != nil {
		return nil, e.transactModeError(ops, modeErr)
	}

	// DynamoDB Local reports an invalid number or a wrong operation count anywhere in the request,
	// item by item, before the ClientRequestToken is looked up and before any other problem (#345).
	// The names or values an item does not use are in that walk too, as real DynamoDB reports them
	// (#470). A problem of an item's expressions is reported after the lookup (core.IsInItemTurn).
	values := e.writeValues(req.Items, ops)
	for i, null := range req.NullEntries {
		values[i].Null = null
	}

	valuesErr := core.ValidateWriteValues(values)
	if valuesErr != nil && !core.IsInItemTurn(valuesErr) {
		return nil, sdkmap.MapKnownError(valuesErr)
	}

	// Everything from here on, the token included, goes by the name of the table.
	for i := range ops {
		ops[i].Table = core.TableNameOf(ops[i].Table)
	}

	var fingerprint core.Fingerprint

	if req.Token != nil {
		fingerprint = core.FingerprintTransactWriteItems(operationsByItem(req.Items, ops))
	}

	// The mode is part of the request (#470).
	replay, tokenErr := e.tokens.CheckCall(req.Token, fingerprint, string(mode))
	if tokenErr != nil {
		return nil, sdkmap.MapKnownError(tokenErr)
	}

	if replay {
		return e.replayConsumed(mode, ops), nil
	}

	if valuesErr != nil {
		return nil, sdkmap.MapKnownError(valuesErr)
	}

	// The tables are looked up, and watched for rollback (core.Undo), in each item's turn.
	undo := core.NewUndo()
	defer undo.Release()

	// Sizes are measured before the writes: a delete bills the item it removes and an update the
	// larger of the item before and after.
	targets := e.snapshotTargets(mode, ops)

	// A transaction that does not apply is rolled back, whatever stopped it.
	cancel, execErr := core.ApplyTransactWrite(len(ops), &transactRun{e: e, ops: ops}, undo)
	if execErr == nil && cancel.Failed() {
		execErr = sdkmap.TransactionCanceled(&cancel)
	}

	if execErr != nil {
		undo.Rewind()

		return nil, execErr
	}

	// A call that fails is not remembered, so the retry of an emulated failure applies.
	e.tokens.RememberCall(req.Token, fingerprint, string(mode))

	return e.billTargets(mode, targets), nil
}

// loadOperations maps the request, after the emulated failure that needs no operation: a global one
// needs none, one armed for a table needs the tables of the operations, any of them.
func (e *Engine) loadOperations(load func() []core.TransactWriteOp) ([]core.TransactWriteOp, error) {
	if e.forceFailureErr != nil {
		return nil, e.forceFailureErr
	}

	ops := load()

	if len(e.tableFailureErrs) > 0 {
		if err := e.operationsFailure(ops); err != nil {
			return nil, err
		}
	}

	return ops, nil
}

// operationsFailure is the failure armed for the table of any operation, whatever the item sets: an
// item with several operations is invalid, but a failure armed for the table of any of them still
// comes first (D13). An operation without a table name is skipped.
func (e *Engine) operationsFailure(ops []core.TransactWriteOp) error {
	for i := range ops {
		name := core.TableNameOf(ops[i].Table)
		if name == "" {
			continue
		}

		if err := e.failureErrFor(name, ""); err != nil {
			return err
		}
	}

	return nil
}

// shapeNames are the names DynamoDB gives a member of TransactItems in its messages, by kind.
var shapeNames = [...]string{
	core.TransactItemPut:            "put",
	core.TransactItemUpdate:         "update",
	core.TransactItemDelete:         "delete",
	core.TransactItemConditionCheck: "conditionCheck",
}

// writeKinds is how each kind of operation is billed.
var writeKinds = [...]capacity.WriteKind{
	core.TransactItemPut:            capacity.WritePut,
	core.TransactItemUpdate:         capacity.WriteUpdate,
	core.TransactItemDelete:         capacity.WriteDelete,
	core.TransactItemConditionCheck: capacity.WriteCheck,
}

// writeValues lists what the walk of core.ValidateWriteValues reads of each of the n items: how many
// operations it sets, and for one that sets exactly one its values. Its expressions are labeled with
// what the table it names registered in the native interpreter, so the walk does not read a native
// text as DynamoDB syntax. An item that sets several operations (or none) is invalid whatever they
// hold, so no values are read for it.
func (e *Engine) writeValues(n int, ops []core.TransactWriteOp) []core.WriteValues {
	items := make([]core.WriteValues, n)

	for i := range ops {
		op, item := &ops[i], &items[ops[i].Index]

		item.Operations++

		if item.Operations > 1 {
			*item = core.WriteValues{Operations: item.Operations}

			continue
		}

		table := e.tables[core.TableNameOf(op.Table)]

		item.Expression, item.Item, item.Names = op.Values, op.Item, op.Names
		item.Sized = core.LabeledWriteExpressionsFor(table, op.UpdateExpression, op.ConditionExpression)
		item.ReturnValuesOnConditionCheckFailure, item.Shape = op.ReturnValuesOnConditionCheckFailure, shapeNames[op.Kind]

		switch op.Kind {
		case core.TransactItemPut:
			item.Put = true
		case core.TransactItemUpdate:
			item.Expressions = []string{derefString(op.UpdateExpression), derefString(op.ConditionExpression)}
			item.Update, item.UpdateExpression = true, derefString(op.UpdateExpression)
		case core.TransactItemDelete, core.TransactItemConditionCheck:
		}
	}

	return items
}

// operationsByItem groups the operations by the item of the request that sets them, so that an
// item that sets none and one that sets several keep their boundaries in the token's fingerprint.
func operationsByItem(n int, ops []core.TransactWriteOp) [][]core.TransactWriteOp {
	items := make([][]core.TransactWriteOp, n)

	for start := 0; start < len(ops); {
		end := start + 1
		for end < len(ops) && ops[end].Index == ops[start].Index {
			end++
		}

		items[ops[start].Index] = ops[start:end:end]
		start = end
	}

	return items
}

// checkOperationTable rejects the table of an operation that DynamoDB would not accept. An ARN it
// refuses is reported at the path of the operation (#470).
func (e *Engine) checkOperationTable(op *core.TransactWriteOp) error {
	if err := core.ValidateTransactTableARN(op.Table, op.Index, shapeNames[op.Kind]); err != nil {
		return sdkmap.MapKnownError(err)
	}

	return e.checkTableName(&op.Table)
}

// transactModeError is the answer to a transaction with an invalid ReturnConsumedCapacity: that
// error, or the one of a table name DynamoDB does not accept (#463). DynamoDB answers one message
// with both for a short name (record R4RequestEnumOrder), which minidyn does not.
func (e *Engine) transactModeError(ops []core.TransactWriteOp, modeErr error) error {
	for i := range ops {
		if err := e.checkOperationTable(&ops[i]); err != nil {
			return err
		}
	}

	return sdkmap.MapKnownError(modeErr)
}

// writeTargets describes every write of the transaction for billing. A ConditionCheck is billed by
// the item it checks. The items are valid in shape: each sets one operation.
func writeTargets(ops []core.TransactWriteOp) []capacity.WriteTarget {
	targets := make([]capacity.WriteTarget, len(ops))

	for i := range ops {
		targets[i] = capacity.WriteTarget{Table: ops[i].Table, Kind: writeKinds[ops[i].Kind], Key: ops[i].Item}
	}

	return targets
}

// snapshotTargets measures the items a transaction is about to write, when the caller asked for
// consumed capacity.
func (e *Engine) snapshotTargets(mode capacity.Mode, ops []core.TransactWriteOp) []capacity.WriteTarget {
	if mode == capacity.ModeNone {
		return nil
	}

	targets := writeTargets(ops)

	for i := range targets {
		targets[i].Snapshot(e.tableOrNil)
	}

	return targets
}

// billTargets bills the writes of a transaction that has been applied.
func (e *Engine) billTargets(mode capacity.Mode, targets []capacity.WriteTarget) []*capacity.Consumed {
	if mode == capacity.ModeNone {
		return nil
	}

	acc := capacity.NewWriteAccumulator()

	for i := range targets {
		size, indexes := targets[i].Bill(e.tableOrNil)
		acc.AddTransact(targets[i].Table, size, indexes)
	}

	return acc.Consumed(mode)
}

// replayConsumed is the consumed capacity of a TransactWriteItems that repeats an earlier call with
// the same ClientRequestToken: the API reference says a repeat reports read capacity. Each target
// costs two reads of the item stored now (D12).
func (e *Engine) replayConsumed(mode capacity.Mode, ops []core.TransactWriteOp) []*capacity.Consumed {
	if mode == capacity.ModeNone {
		return nil
	}

	unitsByTable := map[string]float64{}
	targets := writeTargets(ops)

	for i := range targets {
		unitsByTable[targets[i].Table] += targets[i].TransactReadUnits(e.tableOrNil)
	}

	return capacity.TransactReadsByTable(mode, unitsByTable)
}

// tableOrNil is the table of that name, nil when there is none.
func (e *Engine) tableOrNil(name string) *core.Table { return e.tables[name] }

// transactRun is the TransactWrite of one TransactWriteItems call, whose items are valid in shape.
// Its tables are looked up in the item's turn (core.ApplyTransactWrite). The caller holds the lock.
type transactRun struct {
	e   *Engine
	ops []core.TransactWriteOp
}

// Table looks up the table of item i, where DynamoDB Local does: a name it does not accept fails
// first.
func (r *transactRun) Table(i int) (*core.Table, error) {
	if err := r.e.checkOperationTable(&r.ops[i]); err != nil {
		return nil, err
	}

	return r.e.getTable(r.ops[i].Table)
}

func (r *transactRun) Target(i int, table *core.Table) (string, bool) {
	return table.TransactTarget(r.ops[i].Item)
}

func (r *transactRun) Duplicate(i int, table *core.Table) error {
	return sdkmap.MapKnownError(table.DuplicateTransactItemError(r.ops[i].Item))
}

// Apply runs item i. The keys of its names and values were checked in the item's turn of the walk
// (core.ValidateWriteValues), so they are not checked again here.
func (r *transactRun) Apply(i int, table *core.Table) (core.CancellationReason, bool, error) {
	op := &r.ops[i]

	var rv *string
	if op.ReturnValuesOnConditionCheckFailure != "" {
		rv = &op.ReturnValuesOnConditionCheckFailure
	}

	var err error

	switch op.Kind {
	case core.TransactItemPut:
		_, err = table.PutInTransaction(&types.PutItemInput{
			TableName:                           &op.Table,
			ConditionExpression:                 op.ConditionExpression,
			ExpressionAttributeNames:            op.Names,
			ExpressionAttributeValues:           op.Values,
			Item:                                op.Item,
			ReturnValuesOnConditionCheckFailure: rv,
		})
	case core.TransactItemUpdate:
		_, err = table.Update(&types.UpdateItemInput{
			TableName:                           &op.Table,
			ConditionExpression:                 op.ConditionExpression,
			ExpressionAttributeNames:            op.Names,
			ExpressionAttributeValues:           op.Values,
			Key:                                 op.Item,
			UpdateExpression:                    derefString(op.UpdateExpression),
			EmptyExpressions:                    types.EmptyOf(op.UpdateExpression, types.UpdateExpr),
			ReturnValuesOnConditionCheckFailure: rv,
		})
	case core.TransactItemDelete:
		_, err = table.Delete(&types.DeleteItemInput{
			TableName:                           &op.Table,
			ConditionExpression:                 op.ConditionExpression,
			ExpressionAttributeNames:            stringPointers(op.Names),
			ExpressionAttributeValues:           op.Values,
			Key:                                 op.Item,
			ReturnValuesOnConditionCheckFailure: rv,
		})
	case core.TransactItemConditionCheck:
		return r.conditionCheck(i, table)
	}

	if err != nil {
		return r.failure(op.Kind, err)
	}

	return core.CancellationReason{}, false, nil
}

// conditionCheck runs the ConditionCheck of item i.
func (r *transactRun) conditionCheck(i int, table *core.Table) (core.CancellationReason, bool, error) {
	op := &r.ops[i]

	read, err := table.GetItem(op.Item, nil, nil)
	if err != nil {
		return r.failure(op.Kind, err)
	}

	// A condition that is missing, which a raw request can send, comes after the table and the key.
	if requiredErr := core.RequireConditionCheckExpression(op.Index, op.ConditionExpression); requiredErr != nil {
		return core.CancellationReason{}, false, sdkmap.MapKnownError(requiredErr)
	}

	matched, err := table.MatchConditionCheck(derefString(op.ConditionExpression), op.Names, op.Values, read.Stored)
	if err != nil {
		return core.CancellationReason{}, false, sdkmap.MapConditionCheckError(err)
	}

	if !matched {
		mode := op.ReturnValuesOnConditionCheckFailure

		return r.failure(op.Kind, core.ConditionalCheckFailed(&mode, read.Stored))
	}

	return core.CancellationReason{}, false, nil
}

// failure is the answer to a write item that failed with err: its cancellation reason, or the error
// of the whole request.
func (r *transactRun) failure(kind core.TransactItemKind, err error) (core.CancellationReason, bool, error) {
	if reason, ok := core.TransactItemReason(kind, err); ok {
		return reason, true, nil
	}

	return core.CancellationReason{}, false, sdkmap.MapKnownError(err)
}

// stringPointers is the names of an expression as a DeleteItemInput holds them.
func stringPointers(in map[string]string) map[string]*string {
	if len(in) == 0 {
		return nil
	}

	out := make(map[string]*string, len(in))

	for k, v := range in {
		out[k] = &v
	}

	return out
}

func derefString(s *string) string {
	if s == nil {
		return ""
	}

	return *s
}

// TransactGet is what a TransactGetItems request says before its members are mapped.
type TransactGet struct {
	// Items is the number of members of TransactItems.
	Items int
	// ReturnConsumedCapacity is the text of the request's ReturnConsumedCapacity, "" when it sent none.
	ReturnConsumedCapacity string
}

// TransactGetEntry is one member of a TransactGetItems request in the types of minidyn.
type TransactGetEntry struct {
	// NoGet says the member sets no Get, which is what a null member looks like once decoded. The
	// other fields are then empty. Null says it is one, which only raw JSON tells apart.
	NoGet bool
	Null  bool
	// Table is the table as the request wrote it, a name or an ARN; the engine names it by its name,
	// in place.
	Table      string
	Projection *string
	Names      map[string]string
	// Key is the key of the Get, which the engine sets from the key hook of TransactGetItems, in the
	// walk, once the entry's table and projection have passed. load leaves it nil.
	Key map[string]*types.Item
	// Item is the item read, projected, which the engine sets for done. It can be the item the table
	// stores, not a copy of it.
	Item map[string]*types.Item

	// checked is the projection of the entry, parsed by the walk, which the read uses.
	checked *core.CheckedProjection
}

// TransactGetItems atomically reads the items of a transaction, in the order of D13: the item count
// (#319), the walk of the entries in request order, an entry without a Get answering before
// anything else (#319), the emulated failure, an invalid ReturnConsumedCapacity (#463), the first
// other problem of the items (a missing table, an invalid key, a key of the wrong type, which cancels
// the transaction (#367), a duplicate), then the reads. The walk stops at the first error of either
// kind, so an entry after it is never examined.
//
// load runs right after the count, because an entry without a Get answers before the emulated
// failure. It returns the cheap fields of every entry (NoGet, Table, Projection, Names), not the
// keys: key(i) maps the key of entry i, only for an entry that has a Get, in the walk, once that
// entry's table and projection have passed, which is where the old code first mapped it, so an
// entry after the first failing one is never mapped. done runs when the read succeeded, under the
// lock, with the entries, whose Item can be a stored one: it maps the answer and keeps no reference
// to it. load, key and done are front-end code that must not call the engine.
func (e *Engine) TransactGetItems(req *TransactGet, load func() []TransactGetEntry, key func(i int) map[string]*types.Item, done func(entries []TransactGetEntry, consumed []*capacity.Consumed)) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := core.ValidateTransactGetCount(req.Items); err != nil {
		return sdkmap.MapKnownError(err)
	}

	entries := load()

	// The tables are named by their names where the request wrote an ARN (#348).
	for i := range entries {
		entries[i].Table = core.TableNameOf(entries[i].Table)
	}

	entryErr, itemErr := e.checkTransactGet(entries, key)
	if entryErr != nil {
		return entryErr
	}

	mode, modeErr := capacity.ParseMode(req.ReturnConsumedCapacity)

	if err := e.entriesFailure(entries); err != nil {
		return err
	}

	if modeErr != nil {
		return sdkmap.MapKnownError(modeErr)
	}

	if itemErr != nil {
		return itemErr
	}

	// The units are counted only when the caller asked for capacity.
	var unitsByTable map[string]float64
	if mode != capacity.ModeNone {
		unitsByTable = map[string]float64{}
	}

	// The entries were checked, projections included, by checkTransactGet: they are read with what
	// it parsed.
	for i := range entries {
		entry := &entries[i]

		read, err := e.tables[entry.Table].ReadChecked(entry.Key, entry.checked)
		if err != nil {
			return sdkmap.MapKnownError(err)
		}

		entry.Item = read.Projected

		// A read is billed by the stored item, whatever the projection (#282).
		if mode != capacity.ModeNone {
			stored := read.Stored
			if len(stored) == 0 {
				stored = entry.Key
			}

			unitsByTable[entry.Table] += capacity.TransactReadUnits(capacity.Size(stored))
		}
	}

	done(entries, capacity.TransactReadsByTable(mode, unitsByTable))

	return nil
}

// entriesFailure is the failure armed for the table of any entry that has a Get.
func (e *Engine) entriesFailure(entries []TransactGetEntry) error {
	for i := range entries {
		if entries[i].NoGet {
			continue
		}

		if err := e.failureErrFor(entries[i].Table, ""); err != nil {
			return err
		}
	}

	return nil
}

// noGetError is the error of the entry at index i, which has no Get: it is null, or an empty object.
func noGetError(i int, null bool) error {
	if null {
		return sdkmap.MapKnownError(core.TransactNullEntryError(i))
	}

	return sdkmap.MapKnownError(core.TransactGetNoGetError(i))
}

// checkTransactGet walks the entries in request order, as DynamoDB Local does, and returns two
// errors: entryErr for an entry without a Get, which answers before the emulated failure and an
// invalid ReturnConsumedCapacity (#319), and itemErr for the first other problem, which answers
// after both (#463).
// It sets the Key of each entry from key(i), where the old code mapped it, and the checked
// projection of each entry, for the reads.
func (e *Engine) checkTransactGet(entries []TransactGetEntry, key func(i int) map[string]*types.Item) (entryErr, itemErr error) {
	seenKeys := make(map[string]struct{}, len(entries))

	for i := range entries {
		entry := &entries[i]
		if entry.NoGet {
			return noGetError(i, entry.Null), nil
		}

		// A TransactGetItems does not check the format of a name (Local), but the ARNs real DynamoDB
		// refuses are refused (#470).
		if arnErr := core.ValidateTransactTableARN(entry.Table, i, "get"); arnErr != nil {
			return nil, sdkmap.MapKnownError(arnErr)
		}

		table, err := e.getTable(entry.Table)
		if err != nil {
			return nil, err
		}

		// Like a GetItem, the expression comes ahead of the key: an empty names map (#336), the
		// placeholder keys, the entries of ExpressionAttributeNames (#344), their 2 MiB and the size of
		// the projection (#140), its syntax (a projection sent as "" included) and undeclared names,
		// then a name no expression uses, which comes before the key of the item, as in DynamoDB
		// Local (#181).
		if emptyErr := sdkmap.MapKnownError(core.ValidateEmptyAttributeMaps(core.EmptyMap(entry.Names), false, entry.Projection != nil)); emptyErr != nil {
			return nil, emptyErr
		}

		checked, err := core.ValidateReadProjection(entry.Projection, entry.Names)
		if err != nil {
			return nil, sdkmap.MapKnownError(err)
		}

		entry.checked = checked
		entry.Key = key(i)

		keyText, err := table.CheckedKeyOf(entry.Key)
		if err != nil {
			// A key of the wrong type cancels the transaction. The table is looked up to know it, so it
			// answers after the emulated failure and an invalid ReturnConsumedCapacity (#367, #463, D13).
			if message, ok := core.TransactGetKeyCancellation(err); ok {
				return nil, sdkmap.TransactionCanceledMessage(message)
			}

			return nil, sdkmap.MapKnownError(err)
		}

		id := entry.Table + "|" + keyText

		if _, exists := seenKeys[id]; exists {
			return nil, sdkmap.MapKnownError(table.DuplicateTransactItemError(entry.Key))
		}

		seenKeys[id] = struct{}{}
	}

	return nil, nil
}
