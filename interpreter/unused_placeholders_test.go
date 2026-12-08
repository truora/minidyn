package interpreter

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// requests builds names, values and three expressions that use all of them, so a request is valid.
func unusedPlaceholdersRequest(n int) (map[string]string, map[string]*types.Item, []string) {
	names := make(map[string]string, n)
	values := make(map[string]*types.Item, n)
	parts := make([][]string, 3)

	for i := range n {
		name, value := fmt.Sprintf("#n%d", i), fmt.Sprintf(":v%d", i)
		names[name] = "a"
		values[value] = &types.Item{S: new("x")}
		parts[i%3] = append(parts[i%3], name+" = "+value)
	}

	exprs := make([]string, 3)
	for i := range exprs {
		exprs[i] = strings.Join(parts[i], " AND ")
	}

	return names, values, exprs
}

func TestUnusedPlaceholdersTokensAndEmptyExpressions(t *testing.T) {
	names := map[string]string{"#a": "a", "#aa": "b", "#z": "z"}
	values := map[string]*types.Item{":v": {S: new("x")}, ":vv": {S: new("x")}}

	// a placeholder is used as a token, not as part of another; "" is no expression
	unusedNames, unusedValues := UnusedPlaceholders(names, values, []string{"", "#aa = :vv"}, []string{"#aa = :vv", ""})
	require.Equal(t, []string{"#a", "#z"}, unusedNames)
	require.Equal(t, []string{":v"}, unusedValues)

	// more expressions than the stack holds
	many := []string{"#a = :v", "#aa", "#z", "x", "y", "z = :vv"}
	unusedNames, unusedValues = UnusedPlaceholders(names, values, many, many)
	require.Empty(t, unusedNames)
	require.Empty(t, unusedValues)

	unusedNames, unusedValues = UnusedPlaceholders(nil, nil, nil, nil)
	require.Empty(t, unusedNames)
	require.Empty(t, unusedValues)
}

func BenchmarkUnusedPlaceholders1(b *testing.B) {
	names, values, exprs := unusedPlaceholdersRequest(1)

	b.ReportAllocs()

	for b.Loop() {
		UnusedPlaceholders(names, values, exprs, exprs)
	}
}

func BenchmarkUnusedPlaceholders50(b *testing.B) {
	names, values, exprs := unusedPlaceholdersRequest(50)

	b.ReportAllocs()

	for b.Loop() {
		UnusedPlaceholders(names, values, exprs, exprs)
	}
}
