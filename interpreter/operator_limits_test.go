//go:build !tinygo

// Long expressions overflow TinyGo's fixed stack in the recursive walkers (#406).

package interpreter

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHasOperatorLimitExceeded(t *testing.T) {
	t.Parallel()

	over := strings.Repeat("a = :v AND ", 150) + "a = :v"
	atLimit := "NOT " + strings.Repeat("a = :v AND ", 149) + "a = :v"
	sums := func(n int) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = "p" + strconv.Itoa(i) + "=:v+:v"
		}

		return "SET " + strings.Join(parts, ",")
	}

	require.True(t, HasOperatorLimitExceeded(over))
	require.True(t, HasOperatorLimitExceeded("a = :v", over))
	require.True(t, HasOperatorLimitExceeded("a IN ("+strings.Repeat(":v, ", 100)+":v)"))
	require.True(t, HasOperatorLimitExceeded(sums(301)))
	require.True(t, HasOperatorLimitExceeded("  set a = :v", sums(301)))
	require.False(t, HasOperatorLimitExceeded(atLimit))
	require.False(t, HasOperatorLimitExceeded(sums(300)))
	require.False(t, HasOperatorLimitExceeded("", "a = :v", "a, b.c", "REMOVE a, b", over+" AND"))
}
