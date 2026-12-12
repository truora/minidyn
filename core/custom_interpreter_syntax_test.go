package core

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/types"
)

// A custom interpreter owns no expression text, so the table still checks the DynamoDB syntax of a
// condition before the interpreter runs: the syntax error comes back and the interpreter is not asked.
func TestCustomInterpreterKeepsTheSyntaxCheckOfAConditionWithoutMatchingIt(t *testing.T) {
	t.Parallel()

	table, err := createPokemonTable()
	require.NoError(t, err)

	stub := &stubInterpreter{}
	table.NativeInterpreter = stub
	table.UseNativeInterpreter = true

	_, err = table.Put(&types.PutItemInput{
		Item:                createPokemon(pokemon{ID: "001", Type: "grass", Name: "Bulbasaur"}),
		TableName:           &table.Name,
		ConditionExpression: new("not valid ("),
	})

	require.ErrorContains(t, err, "Invalid ConditionExpression: Syntax error")
	require.Zero(t, stub.matches, "the syntax check runs before the custom interpreter")
}
