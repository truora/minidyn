// Package fixture is read by TestAccessorGuardCatchesAViolation. It is never built: the go tool skips
// testdata. It uses the accessors of the engine in every shape a front end could: ten uses in all.
package fixture

import "github.com/truora/minidyn/internal/frontend"

type engine struct{}

func (*engine) Unlock()                {}
func (*engine) TryLock() bool          { return true }
func (*engine) LockedTables() []string { return nil }
func (*engine) Tokens() int            { return 0 }

type client struct{ engine *engine }

func (c *client) Engine() *engine { return c.engine }

func (c *client) violate() {
	// Four calls, one for each accessor.
	if c.engine.TryLock() {
		c.engine.Unlock()
	}

	_ = c.engine.LockedTables()
	_ = c.engine.Tokens()

	// A local variable.
	eng := c.engine
	_ = eng.Tokens()

	// A method value.
	f := c.engine.Unlock
	f()

	// A defer.
	defer c.engine.Unlock()

	// A parenthesized receiver.
	_ = (c.engine).TryLock()

	// A getter.
	_ = c.Engine().LockedTables()
}

// A parameter of the engine's type.
func param(e *frontend.Engine) {
	_ = e.LockedTables()
}
