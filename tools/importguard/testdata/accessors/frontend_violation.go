// Package frontend is read by TestAccessorGuardCatchesAViolation. It is never built: the go tool skips
// testdata. It stands for a file of internal/frontend whose receiver is not named e: two uses.
package frontend

type Engine struct{}

func (*Engine) Unlock()     {}
func (*Engine) Tokens() int { return 0 }

func (eng *Engine) peek() {
	_ = eng.Tokens()

	eng.Unlock()
}
