//go:build !tinygo

// TinyGo does not implement os.Pipe, which captures the debug output.

package interpreter

import (
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// captureStdout is what f prints to os.Stdout.
func captureStdout(t *testing.T, f func()) string {
	t.Helper()

	r, w, err := os.Pipe()
	require.NoError(t, err)

	stdout := os.Stdout
	os.Stdout = w

	defer func() { os.Stdout = stdout }()

	f()

	require.NoError(t, w.Close())

	out, err := io.ReadAll(r)
	require.NoError(t, err)

	return string(out)
}

// With Debug, an update prints the attributes it read and wrote, after evaluating them, as Match
// does: the environment converts an attribute only when the update reads it.
func TestUpdateDebugPrintsTheAttributesItRead(t *testing.T) {
	li := Language{Debug: true}
	item := map[string]*types.Item{"n": {N: new("1")}, "unread": {S: new("x")}}

	out := captureStdout(t, func() {
		require.NoError(t, li.Update(UpdateInput{
			Expression: "SET n = n + :one",
			Item:       item,
			Attributes: map[string]*types.Item{":one": {N: new("1")}},
		}))
	})

	require.Contains(t, out, `evaluating: "(SET (n = (n + :one)))"`)
	require.Contains(t, out, "n => 2")
	require.NotContains(t, out, "unread")
}
