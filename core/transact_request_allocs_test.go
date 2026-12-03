//go:build !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The check runs on every TransactWriteItems call, and the SDK fills in a 36 character token
// when the caller sets none, so it must not allocate.
func TestValidateClientRequestTokenDoesNotAllocate(t *testing.T) {
	token := new(strings.Repeat("x", 36))

	require.Zero(t, testing.AllocsPerRun(100, func() {
		_ = ValidateClientRequestToken(token)
	}))
}
