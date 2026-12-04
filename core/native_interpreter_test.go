package core

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// stubInterpreter is an Interpreter that is not *interpreter.Native (#297).
type stubInterpreter struct {
	matches, updates int
}

func (s *stubInterpreter) Match(interpreter.MatchInput) (bool, error) {
	s.matches++

	return true, nil
}

func (s *stubInterpreter) Update(input interpreter.UpdateInput) error {
	s.updates++
	input.Item["name"] = &types.Item{S: new("Stubbed")}

	return nil
}

func TestTableCallsAnyNativeInterpreter(t *testing.T) {
	t.Parallel()

	table, err := createPokemonTable()
	require.NoError(t, err)

	stub := &stubInterpreter{}
	table.NativeInterpreter = stub
	table.UseNativeInterpreter = true

	_, err = table.Put(&types.PutItemInput{
		Item:      createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}),
		TableName: &table.Name,
	})
	require.NoError(t, err)

	_, err = table.Update(&types.UpdateItemInput{
		TableName:                 &table.Name,
		Key:                       map[string]*types.Item{"id": {S: new("001")}, "name": {S: new("Bulbasaur")}},
		UpdateExpression:          "SET #n = :n",
		ExpressionAttributeNames:  map[string]string{"#n": "type"},
		ExpressionAttributeValues: map[string]*types.Item{":n": {S: new("x")}},
	})
	require.NoError(t, err)
	require.Equal(t, 1, stub.updates)

	table.ForgetNativeRegistrations() // a stub that keeps no per-table state is left alone
}

func TestForgetNativeRegistrations(t *testing.T) {
	t.Parallel()

	native := interpreter.NewNativeInterpreter()
	table := NewTable("main")
	table.NativeInterpreter = native
	other := NewTable("other")
	other.NativeInterpreter = native

	noop := func(_, _ map[string]*types.Item) bool { return true }
	native.AddMatcher("main", interpreter.ExpressionTypeFilter, "f", noop)
	native.AddMatcher("other", interpreter.ExpressionTypeFilter, "f", noop)

	table.ForgetNativeRegistrations()

	require.False(t, native.HasMatcher("main", "f", interpreter.ExpressionTypeFilter))
	require.True(t, native.HasMatcher("other", "f", interpreter.ExpressionTypeFilter))
}

// nativeOf is the table's interpreter as the *interpreter.Native that NewTable creates.
func nativeOf(t *Table) *interpreter.Native {
	native, ok := t.NativeInterpreter.(*interpreter.Native)
	if !ok {
		panic("not a native interpreter")
	}

	return native
}
