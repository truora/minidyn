package frontend

import (
	"testing"

	"github.com/truora/minidyn/core"
)

// A null entry of TransactItems has real DynamoDB's text in both transactions (#472).
func TestTransactNullEntry(t *testing.T) {
	const want = "TransactItems can't be null | index: 1"

	e := pokemonsEngine(t)

	_, err := e.TransactWriteItems(&TransactWrite{Items: 2, NullEntries: []bool{false, true}}, func() []core.TransactWriteOp {
		return []core.TransactWriteOp{tput(0, "pokemons", "1")}
	})
	requireError(t, err, "ValidationException", want)

	out := readAll(e, []TransactGetEntry{tget("pokemons", "1"), {NoGet: true, Null: true}}, nil)
	requireError(t, out.err, "ValidationException", want)
}
