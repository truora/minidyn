package language

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Names, Values and Order may share an array, but appending to one never writes into another.
func TestScanExpressionResultsAreIndependent(t *testing.T) {
	scan := ScanExpression("#a = :b AND #c = :d")

	order, names, values := scan.Order, scan.Names, scan.Values
	order = append(order, "#z")
	names = append(names, "#x")
	values = append(values, ":y")

	require.Equal(t, []string{"#a", ":b", "#c", ":d", "#z"}, order)
	require.Equal(t, []string{"#a", "#c", "#x"}, names)
	require.Equal(t, []string{":b", ":d", ":y"}, values)
	require.Equal(t, []string{"#a", ":b", "#c", ":d"}, scan.Order)
	require.Equal(t, []string{"#a", "#c"}, scan.Names)
	require.Equal(t, []string{":b", ":d"}, scan.Values)
}

// A text with no placeholder has empty, non-nil Names and Values, and no Order.
func TestScanExpressionWithoutPlaceholders(t *testing.T) {
	scan := ScanExpression("a.b[2], c")

	require.NotNil(t, scan.Names)
	require.NotNil(t, scan.Values)
	require.Empty(t, scan.Names)
	require.Empty(t, scan.Values)
	require.Nil(t, scan.Order)
}

// Many placeholders, repeated, more than any buffer on the stack holds: each is kept once, in the
// order it first appears.
func TestScanExpressionKeepsManyPlaceholdersOnce(t *testing.T) {
	var parts, names, values, order []string

	for i := range 40 {
		parts = append(parts, fmt.Sprintf("#n%d = :v%d", i, i))
		names = append(names, fmt.Sprintf("#n%d", i))
		values = append(values, fmt.Sprintf(":v%d", i))
		order = append(order, fmt.Sprintf("#n%d", i), fmt.Sprintf(":v%d", i))
	}

	text := strings.Join(parts, " AND ")
	scan := ScanExpression(text + " AND " + text)

	require.Equal(t, names, scan.Names)
	require.Equal(t, values, scan.Values)
	require.Equal(t, order, scan.Order)
}
