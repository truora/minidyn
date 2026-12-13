package frontend

import (
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/interpreter"
)

// The methods of this file are transitional. The operations that have not moved into the engine yet
// (Query, Scan and the batches) still run in the front ends, and need the lock, the tables and the
// failure state; so do the old white-box tests of both front ends, which read those fields of the
// Client before the engine held them. The package is internal, so no user can reach them. Each is
// removed with the operation that needed it.

// Lock takes the client lock.
//
// Transitional (#456): removed in PR 7. An operation that has not moved takes the lock itself.
func (e *Engine) Lock() { e.mu.Lock() }

// Unlock releases the client lock.
//
// Transitional (#456): removed in PR 7.
func (e *Engine) Unlock() { e.mu.Unlock() }

// TryLock takes the client lock if it is free, and reports whether it did.
//
// Transitional (#456): removed in PR 7. Only the lock tests of the front ends call it.
func (e *Engine) TryLock() bool { return e.mu.TryLock() }

// GetTable returns the named table, or the SDK's ResourceNotFoundException. It requires the lock:
// callers must hold it.
//
// Transitional (#456): removed in PR 7. The operations that have not moved look their table up with it.
func (e *Engine) GetTable(name string) (*core.Table, error) { return e.getTable(name) }

// LockedTables returns the map of tables, by name, and not a copy of it. Callers must hold the lock.
//
// Transitional (#456): removed in PR 7.
func (e *Engine) LockedTables() map[string]*core.Table { return e.tables }

// Tokens returns the ledger of ClientRequestTokens. Callers must hold the lock.
//
// Transitional (#456): used by tests only, since TransactWriteItems moved into the engine; step 3
// (the deletion of the old mirrored tests) removes it.
func (e *Engine) Tokens() *core.TransactTokens { return &e.tokens }

// GlobalFailure returns the failure armed for every operation, nil when there is none. Callers must
// hold the lock.
//
// Transitional (#456): removed in PR 7.
func (e *Engine) GlobalFailure() error { return e.forceFailureErr }

// FailureErrFor resolves the emulated error for an operation targeting the given table and index. A
// global failure overrides everything; otherwise an index-scoped failure (when index is set) wins
// over a table-wide one. Callers must hold the lock.
//
// Transitional (#456): removed in PR 7.
func (e *Engine) FailureErrFor(table, index string) error { return e.failureErrFor(table, index) }

// UnprocessedMatcher returns the predicate armed for the table, as SetUnprocessedMatcher got it.
// Callers must hold the lock.
//
// Transitional (#456): removed in PR 7, when the batch operations move.
func (e *Engine) UnprocessedMatcher(table string) (match any, ok bool) {
	match, ok = e.unprocessedMatchers[table]

	return match, ok
}

// LangInterpreter returns the interpreter of the expression language that every table shares. It
// does not take the client lock, and ActivateDebug writes the Debug flag of the interpreter under
// it: a caller that reads or sets a field of it holds the lock.
//
// Transitional (#456): removed in PR 7. Only the old tests read it.
func (e *Engine) LangInterpreter() *interpreter.Language { return e.langInterpreter }

// SetUseNativeInterpreter sets the flag that the tables created from now on take, without touching
// the tables that exist. Callers must hold the lock.
//
// Transitional (#456): removed in PR 7. Only the old tests call it.
func (e *Engine) SetUseNativeInterpreter(use bool) { e.useNativeInterpreter = use }
