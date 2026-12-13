// Package fixture is read by TestAccessorGuardCatchesAViolation. It is never built: the go tool skips
// testdata. It locks as production code does, and none of its uses is an accessor of the engine.
package fixture

import "sync"

type client struct {
	mu     sync.Mutex
	engine *struct{}
}

type holder struct{ c *client }

func (c *client) lock() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.mu.TryLock() {
		c.mu.Unlock()
	}
}

func (h *holder) lock() {
	h.c.mu.Lock()
	h.c.mu.Unlock()

	_ = h.c.mu.TryLock()
}

func bare() {
	var mu sync.Mutex

	mu.Lock()
	mu.Unlock()

	if mu.TryLock() {
		mu.Unlock()
	}

	if (mu).TryLock() {
		(mu).Unlock()
	}
}

func (c *client) parenthesized() {
	c.mu.Lock()
	(c.mu).Unlock()
}
