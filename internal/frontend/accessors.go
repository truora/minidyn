package frontend

import "github.com/truora/minidyn/core"

// The methods of this file are transitional. Every operation has moved into the engine, so only the old
// white-box tests of both front ends call them: those tests read and set the tables, read the ledger of tokens,
// and probe the lock, from the Client. The package is internal, so no user can reach them. The engine's own
// tests use the unexported fields, but for the one that pins these accessors. The importguard test
// TestNoProductionCodeUsesTheEngineAccessors keeps production code from using them, and step 3 of #456
// removes them with the tests that need them.

// Unlock releases the client lock.
//
// Transitional (#456): tests only; removed in step 3 of #456. The lock probes of the front ends call it.
func (e *Engine) Unlock() { e.mu.Unlock() }

// TryLock takes the client lock if it is free, and reports whether it did.
//
// Transitional (#456): tests only; removed in step 3 of #456. Only probeLockReleased of the front ends
// calls it.
func (e *Engine) TryLock() bool { return e.mu.TryLock() }

// LockedTables returns the map of tables, by name, and not a copy of it. It takes no lock, and no caller
// can hold the client lock: call it only from the single goroutine that uses the engine.
//
// Transitional (#456): tests only; removed in step 3 of #456.
func (e *Engine) LockedTables() map[string]*core.Table { return e.tables }

// Tokens returns the ledger of ClientRequestTokens. It takes no lock, and no caller can hold the client
// lock: call it only from the single goroutine that uses the engine.
//
// Transitional (#456): tests only; removed in step 3 of #456.
func (e *Engine) Tokens() *core.TransactTokens { return &e.tokens }
