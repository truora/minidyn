package frontend

import (
	"sync"
	"time"

	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/internal/sdkmap"
	"github.com/truora/minidyn/interpreter"
)

// Options configure an Engine.
type Options struct {
	// Empty is what the empty, non-nil map of items an error carries becomes in the SDK's shape:
	// nil for server, an empty map for aws-v2/client (see sdkmap.Empty).
	Empty sdkmap.Empty
}

// Engine is the state of one in-memory DynamoDB and the operations that run over it, for a front end
// to map its requests into. Every exported method takes the client lock itself, except
// UnprocessedMatcher, which a front end calls from the function a batch runs under the lock, and
// the transitional accessors of accessors.go, which only tests call: TryLock takes it, Unlock
// releases it, and LockedTables and Tokens take no lock, as their doc comments say.
type Engine struct {
	empty sdkmap.Empty

	// mu is the client lock: one per Engine, held for a whole public operation (D7).
	mu     sync.Mutex
	tables map[string]*core.Table

	langInterpreter      *interpreter.Language
	nativeInterpreter    interpreter.Interpreter
	useNativeInterpreter bool

	forceFailureErr  error
	tableFailureErrs map[string]error
	// unprocessedMatchers holds, per table, the predicate a front end armed with its own wire type.
	// The engine never calls one: a batch calls the func(table, i) its front end passes, which reads
	// the predicate back with UnprocessedMatcher, under the lock. The engine only tells a batch whether
	// any is armed.
	unprocessedMatchers  map[string]any
	indexActivationDelay time.Duration

	// tokens remembers the ClientRequestToken of every successful TransactWriteItems (#345).
	tokens core.TransactTokens
}

// New creates an engine with no tables, the wall clock and no emulated failure.
func New(opts Options) *Engine {
	return &Engine{
		empty:               opts.Empty,
		tables:              map[string]*core.Table{},
		nativeInterpreter:   interpreter.NewNativeInterpreter(),
		langInterpreter:     &interpreter.Language{},
		tableFailureErrs:    map[string]error{},
		unprocessedMatchers: map[string]any{},
	}
}

// SetFailure sets the failure that every operation but the table operations (CreateTable,
// UpdateTable, DeleteTable, DescribeTable) fails with. A nil err clears it.
func (e *Engine) SetFailure(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.forceFailureErr = err
}

// failureKey builds the lookup key for a table-scoped failure. An empty index means the failure
// applies to the whole table.
func failureKey(table, index string) string {
	return table + "\x00" + index
}

// SetTableFailure scopes a failure to a table, or to a specific index of that table when index is not
// empty. A nil err clears that exact scope.
func (e *Engine) SetTableFailure(table, index string, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	key := failureKey(table, index)

	if err == nil {
		delete(e.tableFailureErrs, key)

		return
	}

	e.tableFailureErrs[key] = err
}

// tableOnlyFailureErr returns the table-scoped failure armed for the whole table, ignoring the
// global failure. CreateTable, UpdateTable, DeleteTable and DescribeTable use it so that a global
// failure armed before the tables are created does not break the setup (#300). Callers must hold
// the lock.
func (e *Engine) tableOnlyFailureErr(table string) error {
	// Nothing is armed in the usual case, and building the key allocates.
	if len(e.tableFailureErrs) == 0 {
		return nil
	}

	return e.tableFailureErrs[failureKey(table, "")]
}

// failureErrFor resolves the emulated error for an operation targeting the given table and index. A
// global failure overrides everything; otherwise an index-scoped failure (when index is set) wins
// over a table-wide one. Callers must hold the lock.
func (e *Engine) failureErrFor(table, index string) error {
	if e.forceFailureErr != nil {
		return e.forceFailureErr
	}

	// Nothing is armed in the usual case, and building the key allocates.
	if len(e.tableFailureErrs) == 0 {
		return nil
	}

	if index != "" {
		if err := e.tableFailureErrs[failureKey(table, index)]; err != nil {
			return err
		}
	}

	return e.tableFailureErrs[failureKey(table, "")]
}

// SetUnprocessedMatcher stores the predicate that marks matching sub-requests of a batch operation
// on table as unprocessed. The engine does not call it and does not know its type: the front end
// that armed it reads it back with UnprocessedMatcher. An untyped nil match clears the predicate of
// that table; a nil function of a concrete type is not nil as an any, and is stored. A front end
// that takes a typed predicate checks it for nil itself before it passes it on.
func (e *Engine) SetUnprocessedMatcher(table string, match any) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if match == nil {
		delete(e.unprocessedMatchers, table)

		return
	}

	e.unprocessedMatchers[table] = match
}

// ClearUnprocessedMatchers removes every batch partial-failure predicate.
func (e *Engine) ClearUnprocessedMatchers() {
	e.mu.Lock()
	defer e.mu.Unlock()

	clear(e.unprocessedMatchers)
}

// UnprocessedMatcher returns the predicate armed for the table, as SetUnprocessedMatcher got it. It
// is for the func(table, i) a front end passes to a batch, which the engine calls under the lock, so
// callers must hold the lock.
func (e *Engine) UnprocessedMatcher(table string) (match any, ok bool) {
	match, ok = e.unprocessedMatchers[table]

	return match, ok
}

// SetClientRequestTokenClock sets the clock the 10 minute window of a TransactWriteItems
// ClientRequestToken is measured with. A nil clock restores the wall clock.
func (e *Engine) SetClientRequestTokenClock(now func() time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.tokens.SetClock(now)
}

// SetIndexActivationDelay sets how long a global secondary index created from now on, and the ones
// the tables have now, report CREATING before ACTIVE.
func (e *Engine) SetIndexActivationDelay(delay time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.indexActivationDelay = delay

	for _, table := range e.tables {
		table.IndexActivationDelay = delay
	}
}

// ActivateDebug turns on the debug mode of the expression interpreter of the language.
func (e *Engine) ActivateDebug() {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.langInterpreter.Debug = true
}

// ActivateNativeInterpreter makes the tables, the existing ones and the ones created from now on,
// evaluate expressions with the native interpreter.
func (e *Engine) ActivateNativeInterpreter() {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.useNativeInterpreter = true

	for _, table := range e.tables {
		table.UseNativeInterpreter = true
	}
}

// SetNativeInterpreter assigns the interpreter that the tables use once ActivateNativeInterpreter
// is called. The caller rejects a nil one: it would fail later inside Match or Update.
func (e *Engine) SetNativeInterpreter(i interpreter.Interpreter) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.nativeInterpreter = i

	for _, table := range e.tables {
		table.NativeInterpreter = i
	}
}

// Native returns the native interpreter, which AddMatcher and AddUpdater register expressions on. It
// returns nil after SetNativeInterpreter was given an Interpreter that is not a *interpreter.Native.
func (e *Engine) Native() *interpreter.Native {
	e.mu.Lock()
	defer e.mu.Unlock()

	native, _ := e.nativeInterpreter.(*interpreter.Native)

	return native
}

// getTable returns the named table, or the SDK's ResourceNotFoundException. Callers must hold the
// lock.
func (e *Engine) getTable(name string) (*core.Table, error) {
	table, ok := e.tables[name]
	if !ok {
		return nil, e.mapKnownError(core.TableNotFoundError(name))
	}

	return table, nil
}

// mapKnownError is sdkmap.MapKnownError with the Empty of this engine.
func (e *Engine) mapKnownError(err error) error {
	return sdkmap.MapKnownError(err, e.empty)
}

// checkTableName rejects the name of a table that DynamoDB would not accept (#342). It is the first
// check of a table operation after an emulated failure (D13), ahead of the lookup of the table. A
// front end resolves a valid table ARN to the name of its table before it calls the engine, with
// sdkmap.WithTableARN (#348), so this check rejects only a malformed ARN, as DynamoDB Local does. A
// null name, which only raw JSON sends, is not the same as an empty one (#417).
func (e *Engine) checkTableName(name *string) error {
	return e.mapKnownError(core.ValidateTableReferenceOf(name))
}

// nameOf is the text a request's table name holds, "" for a null one.
func nameOf(name *string) string {
	if name == nil {
		return ""
	}

	return *name
}
