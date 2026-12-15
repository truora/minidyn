package language

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// A later source hides the names of an earlier one and of the attributes added before it.
func TestEnvironmentLaterSourceHidesEarlierNames(t *testing.T) {
	env := NewEnvironment()
	require.NoError(t, env.AddAttributes(map[string]*types.Item{"a": {S: new("set")}}))
	env.AddSource(map[string]*types.Item{"a": {S: new("first")}, "b": {S: new("first")}})
	env.AddSource(map[string]*types.Item{"b": {S: new("second")}})

	require.Equal(t, &String{Value: "first"}, env.Get("a"))
	require.Equal(t, &String{Value: "second"}, env.Get("b"))
	require.Equal(t, UNDEFINED, env.Get("c"))
	require.NoError(t, env.LoadError())
}

// A path into a source attribute converts the attribute and reads into it.
func TestEnvironmentReadsPathsIntoSources(t *testing.T) {
	env := &Environment{}
	env.AddSource(map[string]*types.Item{"m": {M: map[string]*types.Item{"k": {N: new("7")}}}})

	n, ok := NewNumber("7")
	require.True(t, ok)
	require.Equal(t, n, env.Get("m.k"))
	require.Equal(t, UNDEFINED, env.Get("nope.k"))
}

// Reading an attribute the interpreter cannot convert gives UNDEFINED and keeps the first error.
func TestEnvironmentKeepsTheFirstLoadError(t *testing.T) {
	env := NewEnvironment()
	env.AddSource(map[string]*types.Item{"empty": {}, "bad": {N: new("x")}})

	require.Equal(t, UNDEFINED, env.Get("empty"))
	first := env.LoadError()
	require.Error(t, first)

	require.Equal(t, UNDEFINED, env.Get("bad"))
	require.Equal(t, first, env.LoadError())
}

// A removed source attribute is gone until it is set again; one that is not in any source is not
// marked removed.
func TestEnvironmentRemovesSourceAttributes(t *testing.T) {
	env := NewEnvironment()
	env.AddSource(map[string]*types.Item{"a": {S: new("x")}, "b": {S: new("y")}})

	env.Remove("a")
	env.Remove("nope")
	require.Equal(t, UNDEFINED, env.Get("a"))

	item := map[string]*types.Item{"a": {S: new("x")}, "b": {S: new("y")}, "nope": {S: new("z")}}
	env.Apply(item, nil, nil)
	require.Equal(t, map[string]*types.Item{"b": {S: new("y")}, "nope": {S: new("z")}}, item)

	env.Set("a", &String{Value: "again"})
	require.Equal(t, &String{Value: "again"}, env.Get("a"))

	env.Apply(item, nil, nil)
	require.Equal(t, "again", types.StringValue(item["a"].S))
}

// A source added after a name was removed defines it again, as AddAttributes does.
func TestEnvironmentLaterSourceRestoresARemovedName(t *testing.T) {
	env := NewEnvironment()
	env.AddSource(map[string]*types.Item{"a": {S: new("first")}})

	env.Remove("a")
	require.Equal(t, UNDEFINED, env.Get("a"))

	env.AddSource(map[string]*types.Item{"a": {S: new("again")}})
	require.Equal(t, &String{Value: "again"}, env.Get("a"))
}

// A nil or empty map adds no source for a lookup to scan.
func TestEnvironmentSkipsEmptySources(t *testing.T) {
	env := NewEnvironment()
	env.AddSource(nil)
	env.AddSource(map[string]*types.Item{})
	require.Empty(t, env.sources)

	env.AddSource(map[string]*types.Item{"a": {S: new("x")}})
	require.Len(t, env.sources, 1)
}
