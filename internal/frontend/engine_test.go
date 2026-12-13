package frontend

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/core"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

var errEmulated = errors.New("emulated")

// fixedClock is a clock a test moves by hand.
type fixedClock struct{ now time.Time }

func (c *fixedClock) Now() time.Time { return c.now }

// plainInterpreter is an Interpreter that is not a *interpreter.Native.
type plainInterpreter struct{ interpreter.Interpreter }

func TestNewEngineIsEmpty(t *testing.T) {
	e := New(Options{})

	names, last, err := e.ListTables(nil, nil)
	require.NoError(t, err)
	require.Empty(t, names)
	require.Nil(t, last)

	require.Empty(t, e.LockedTables())
	require.Zero(t, e.Tokens().Len())
	require.NoError(t, e.failureErrFor("orders", ""))
	require.NotNil(t, e.LangInterpreter())
	require.NotNil(t, e.Native(), "the engine starts with a native interpreter")
}

func TestTryLockReportsAHeldLock(t *testing.T) {
	e := New(Options{})

	require.True(t, e.TryLock(), "a free lock is taken")
	require.False(t, e.TryLock(), "a held lock is not")

	e.Unlock()

	require.True(t, e.TryLock(), "Unlock frees it")
	e.Unlock()
}

// TestEveryOperationTakesTheClientLock holds the lock, starts each public operation in a goroutine
// and checks that it waits for the lock (D7). The wait is bounded: the select gives the operation a
// short time to return, which it must not, and the goroutine only reports through its channel.
func TestEveryOperationTakesTheClientLock(t *testing.T) {
	operations := map[string]func(e *Engine){
		"CreateTable":   func(e *Engine) { _, _ = e.CreateTable(createRequest("fresh")) },
		"UpdateTable":   func(e *Engine) { _, _ = e.UpdateTable(new("orders"), &types.UpdateTableInput{}) },
		"DeleteTable":   func(e *Engine) { _, _ = e.DeleteTable(new("orders")) },
		"DescribeTable": func(e *Engine) { _, _ = e.DescribeTable(new("orders")) },
		"ListTables":    func(e *Engine) { _, _, _ = e.ListTables(nil, nil) },
		"ClearTable":    func(e *Engine) { _ = e.ClearTable("orders") },
		"ClearAllTables": func(e *Engine) {
			e.ClearAllTables()
		},
		"Reset":                      func(e *Engine) { e.Reset() },
		"SetFailure":                 func(e *Engine) { e.SetFailure(errEmulated) },
		"SetTableFailure":            func(e *Engine) { e.SetTableFailure("orders", "", errEmulated) },
		"SetUnprocessedMatcher":      func(e *Engine) { e.SetUnprocessedMatcher("orders", nil) },
		"ClearUnprocessedMatchers":   func(e *Engine) { e.ClearUnprocessedMatchers() },
		"SetClientRequestTokenClock": func(e *Engine) { e.SetClientRequestTokenClock(nil) },
		"SetIndexActivationDelay":    func(e *Engine) { e.SetIndexActivationDelay(time.Second) },
		"ActivateDebug":              func(e *Engine) { e.ActivateDebug() },
		"ActivateNativeInterpreter":  func(e *Engine) { e.ActivateNativeInterpreter() },
		"SetNativeInterpreter":       func(e *Engine) { e.SetNativeInterpreter(interpreter.NewNativeInterpreter()) },
		"Native":                     func(e *Engine) { _ = e.Native() },
	}

	// A failure the operation ignores must not let it skip the lock either: the table operations
	// ignore a global failure and an index-scoped one, and ListTables ignores every failure.
	failures := map[string]func(e *Engine){
		"no failure":     func(e *Engine) {},
		"global failure": func(e *Engine) { e.SetFailure(errEmulated) },
		"index failure":  func(e *Engine) { e.SetTableFailure("orders", "by_user", errEmulated) },
		"table failure":  func(e *Engine) { e.SetTableFailure("orders", "", errEmulated) },
	}

	for failure, arm := range failures {
		for name, operation := range operations {
			t.Run(failure+"/"+name, func(t *testing.T) {
				t.Parallel()

				e := New(Options{})

				_, err := e.CreateTable(createRequest("orders"))
				require.NoError(t, err)

				arm(e)

				e.Lock()

				started := make(chan struct{})
				done := make(chan struct{})

				go func() {
					close(started)
					operation(e)
					close(done)
				}()

				// The goroutine is running, so the wait below no longer includes the time the scheduler
				// takes to start it. It does not prove the operation reached the lock: the 50 ms
				// window still does that.
				<-started

				select {
				case <-done:
					e.Unlock()
					t.Fatal("the operation returned while the client lock was held")
				case <-time.After(50 * time.Millisecond):
				}

				e.Unlock()

				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("the operation did not return after the client lock was released")
				}

				require.True(t, e.TryLock(), "the operation released the lock")
				e.Unlock()
			})
		}
	}
}

func TestGlobalFailureFailsListTablesButNotTheTableOperations(t *testing.T) {
	e := New(Options{})
	e.SetFailure(errEmulated)

	require.Equal(t, errEmulated, e.failureErrFor("orders", ""))

	_, _, err := e.ListTables(nil, nil)
	require.Equal(t, errEmulated, err, "ListTables names no table, so only the global failure applies to it")

	// a global failure armed before the tables are created does not break the setup (#300)
	_, err = e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	_, err = e.DescribeTable(new("orders"))
	require.NoError(t, err)

	e.SetFailure(nil)

	_, _, err = e.ListTables(nil, nil)
	require.NoError(t, err)
}

func TestTableFailureFailsTheTableOperationsOfThatTableOnly(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	_, err = e.CreateTable(createRequest("users"))
	require.NoError(t, err)

	e.SetTableFailure("orders", "", errEmulated)

	_, err = e.DescribeTable(new("orders"))
	require.Equal(t, errEmulated, err)

	_, err = e.UpdateTable(new("orders"), &types.UpdateTableInput{})
	require.Equal(t, errEmulated, err)

	_, err = e.DeleteTable(new("orders"))
	require.Equal(t, errEmulated, err)

	_, err = e.CreateTable(createRequest("orders"))
	require.Equal(t, errEmulated, err, "the failure comes before the table exists check")

	_, err = e.DescribeTable(new("users"))
	require.NoError(t, err, "another table keeps working")

	e.SetTableFailure("orders", "", nil)

	_, err = e.DescribeTable(new("orders"))
	require.NoError(t, err, "a nil error clears that scope")
}

func TestFailureErrForResolvesGlobalThenIndexThenTable(t *testing.T) {
	e := New(Options{})
	errTable := errors.New("table")
	errIndex := errors.New("index")

	require.NoError(t, e.failureErrFor("orders", ""))

	e.SetTableFailure("orders", "", errTable)
	require.Equal(t, errTable, e.failureErrFor("orders", ""))
	require.Equal(t, errTable, e.failureErrFor("orders", "by_user"), "the table's failure covers its indexes")
	require.NoError(t, e.failureErrFor("users", ""))

	e.SetTableFailure("orders", "by_user", errIndex)
	require.Equal(t, errIndex, e.failureErrFor("orders", "by_user"), "an index failure wins over the table's")
	require.Equal(t, errTable, e.failureErrFor("orders", "other"))
	require.Equal(t, errTable, e.failureErrFor("orders", ""))

	e.SetFailure(errEmulated)
	require.Equal(t, errEmulated, e.failureErrFor("orders", "by_user"), "the global failure wins over everything")
	require.Equal(t, errEmulated, e.failureErrFor("users", ""))

	e.SetFailure(nil)
	e.SetTableFailure("orders", "by_user", nil)
	require.Equal(t, errTable, e.failureErrFor("orders", "by_user"))
}

func TestUnprocessedMatchersAreStoredAsTheyCame(t *testing.T) {
	e := New(Options{})

	_, ok := e.UnprocessedMatcher("orders")
	require.False(t, ok)

	match := func(n int, _ map[string]string) bool { return n == 0 }
	e.SetUnprocessedMatcher("orders", match)
	e.SetUnprocessedMatcher("users", match)

	got, ok := e.UnprocessedMatcher("orders")
	require.True(t, ok)

	stored, ok := got.(func(int, map[string]string) bool)
	require.True(t, ok, "the engine keeps the predicate of the front end as it is")
	require.True(t, stored(0, nil))
	require.False(t, stored(1, nil))

	e.SetUnprocessedMatcher("orders", nil)

	_, ok = e.UnprocessedMatcher("orders")
	require.False(t, ok, "a nil predicate clears the table's")

	_, ok = e.UnprocessedMatcher("users")
	require.True(t, ok)

	e.ClearUnprocessedMatchers()

	_, ok = e.UnprocessedMatcher("users")
	require.False(t, ok)

	e.SetUnprocessedMatcher("again", match)

	_, ok = e.UnprocessedMatcher("again")
	require.True(t, ok, "the engine takes predicates again after a clear")
}

func TestClientRequestTokenClockMovesTheLedger(t *testing.T) {
	e := New(Options{})
	clock := &fixedClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}

	e.SetClientRequestTokenClock(clock.Now)

	token := new("token")
	fingerprint := core.Fingerprint{}

	e.Lock()
	e.Tokens().Remember(token, fingerprint)

	replay, err := e.Tokens().Check(token, fingerprint)
	e.Unlock()

	require.NoError(t, err)
	require.True(t, replay, "the token is inside its window")

	clock.now = clock.now.Add(11 * time.Minute)

	e.Lock()
	replay, err = e.Tokens().Check(token, fingerprint)
	e.Unlock()

	require.NoError(t, err)
	require.False(t, replay, "the window is measured with the clock of the engine")

	e.SetClientRequestTokenClock(nil)
}

func TestIndexActivationDelayReachesTheTablesThatExistAndThoseCreatedLater(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("before"))
	require.NoError(t, err)

	e.SetIndexActivationDelay(3 * time.Second)

	_, err = e.CreateTable(createRequest("after"))
	require.NoError(t, err)

	e.Lock()
	defer e.Unlock()

	require.Equal(t, 3*time.Second, e.LockedTables()["before"].IndexActivationDelay)
	require.Equal(t, 3*time.Second, e.LockedTables()["after"].IndexActivationDelay)
}

func TestInterpreterKnobs(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("before"))
	require.NoError(t, err)

	require.False(t, e.LangInterpreter().Debug)
	e.ActivateDebug()
	require.True(t, e.LangInterpreter().Debug)

	e.Lock()
	require.False(t, e.LockedTables()["before"].UseNativeInterpreter)
	e.Unlock()

	e.ActivateNativeInterpreter()

	_, err = e.CreateTable(createRequest("after"))
	require.NoError(t, err)

	e.Lock()
	defer e.Unlock()

	require.True(t, e.LockedTables()["before"].UseNativeInterpreter, "a table that exists is switched")
	require.True(t, e.LockedTables()["after"].UseNativeInterpreter, "so is one created later")
	require.True(t, e.LockedTables()["after"].LangInterpreter.Debug, "the tables share the interpreter of the engine")
}

func TestSetNativeInterpreterReplacesTheOneOfEveryTable(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("before"))
	require.NoError(t, err)

	own := interpreter.NewNativeInterpreter()
	e.SetNativeInterpreter(own)

	_, err = e.CreateTable(createRequest("after"))
	require.NoError(t, err)

	require.Same(t, own, e.Native())

	e.Lock()
	require.Same(t, own, e.LockedTables()["before"].NativeInterpreter)
	require.Same(t, own, e.LockedTables()["after"].NativeInterpreter)
	e.Unlock()

	e.SetNativeInterpreter(plainInterpreter{})
	require.Nil(t, e.Native(), "an Interpreter that is not a *interpreter.Native has nothing to register on")
}

func TestSetUseNativeInterpreterIsForTheTablesCreatedFromNow(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("before"))
	require.NoError(t, err)

	e.Lock()
	e.SetUseNativeInterpreter(true)
	e.Unlock()

	_, err = e.CreateTable(createRequest("after"))
	require.NoError(t, err)

	e.Lock()
	defer e.Unlock()

	require.False(t, e.LockedTables()["before"].UseNativeInterpreter)
	require.True(t, e.LockedTables()["after"].UseNativeInterpreter)
}

func TestGetTable(t *testing.T) {
	e := New(Options{})

	_, err := e.CreateTable(createRequest("orders"))
	require.NoError(t, err)

	e.Lock()
	defer e.Unlock()

	table, err := e.GetTable("orders")
	require.NoError(t, err)
	require.Equal(t, "orders", table.Name)

	_, err = e.GetTable("ghost")
	requireError(t, err, "ResourceNotFoundException", "Cannot do operations on a non-existent table")
}
