package frontend

import (
	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/interpreter"
)

// The methods of this file are transitional. Every operation has moved into the engine, so only the old
// white-box tests of both front ends call them: those tests read the lock, the tables and the state of
// the interpreters from the Client, before the engine held them. The package is internal, so no user
// can reach them. They are removed with the tests that need them (PR 7 and step 3).

// Lock takes the client lock.
//
// Transitional (#456): removed in PR 7. Only the old tests take the lock from outside.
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
// Transitional (#456): removed in PR 7. Only the old tests look a table up with it.
func (e *Engine) GetTable(name string) (*core.Table, error) { return e.getTable(name) }

// LockedTables returns the map of tables, by name, and not a copy of it. Callers must hold the lock.
//
// Transitional (#456): removed in PR 7. Tests only use it since the batches moved into the engine (the
// old tests of the front ends and the engine's own).
func (e *Engine) LockedTables() map[string]*core.Table { return e.tables }

// Tokens returns the ledger of ClientRequestTokens. Callers must hold the lock.
//
// Transitional (#456): used by tests only, since TransactWriteItems moved into the engine; step 3
// (the deletion of the old mirrored tests) removes it.
func (e *Engine) Tokens() *core.TransactTokens { return &e.tokens }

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
