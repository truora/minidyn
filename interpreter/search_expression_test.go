package interpreter

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter/language"
	"github.com/truora/minidyn/types"
)

func TestValidateSearchExpression(t *testing.T) {
	s := func(v string) *types.Item { return &types.Item{S: &v} }
	values := map[string]*types.Item{":v": s("x")}
	aliases := map[string]string{"#n": "name"}

	tests := []struct {
		name string
		expr string
		want string // "" when the expression is valid
	}{
		{"Valid", "#n = :v", ""},
		{"Empty", "", ""},
		{"Blank", "  ", "Invalid FilterExpression: Syntax error"},
		{"SingleName", "a", "Invalid FilterExpression: Syntax error; token:"},
		{"Syntax", "a = = :v", "Invalid FilterExpression: Syntax error; "},
		{"ListIndexSyntax", "l[:v] = :v", "Invalid FilterExpression: Syntax error; "},
		{"ListIndexRange", "l[99999999999] = :v", "Invalid FilterExpression: List index is not within the allowable range; index: [99999999999]"},
		{"RangeBeforeOperands", "attribute_exists(a, b) AND l[99999999999] = :v", "List index is not within the allowable range"},
		{"Operands", "attribute_exists(a, b) AND #zz = :v", "Invalid FilterExpression: Incorrect number of operands for operator or function; operator or function: attribute_exists, number of operands: 2"},
		{"UndeclaredName", "#zz = :v", "Invalid FilterExpression: An expression attribute name used in the document path is not defined; attribute name: #zz"},
		{"UndefinedValue", "a = :zz", "Invalid FilterExpression: An expression attribute value used in expression is not defined; attribute value: :zz"},
		{"NameFirstInText", "#zz = :zz", "attribute name: #zz"},
		{"ValueFirstInText", "a = :zz AND #zz = :v", "attribute value: :zz"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateSearchExpression("FilterExpression", tt.expr, aliases, values)
			if tt.want == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, ErrSyntaxError)
			require.Contains(t, err.Error(), tt.want)
			require.NotContains(t, err.Error(), "Syntax error; Syntax error")
		})
	}
}

func TestValidateSearchPlaceholdersChecksOnlyPlaceholders(t *testing.T) {
	// A native matcher's text is not an expression, whatever it looks like.
	require.NoError(t, ValidateSearchPlaceholders("FilterExpression", "ok", nil, nil))

	err := ValidateSearchPlaceholders("FilterExpression", "ok :v", nil, nil)
	require.ErrorContains(t, err, "attribute value: :v")
}

func TestUnusedPlaceholders(t *testing.T) {
	item := &types.Item{S: new("x")}
	aliases := map[string]string{"#a": "a", "#b": "b", "#c": "c"}
	values := map[string]*types.Item{":p": item, ":pp": item, ":q": item}

	names, vals := UnusedPlaceholders(aliases, values, []string{"#a = :pp", "#b"}, []string{"#a = :pp"})
	require.Equal(t, []string{"#c"}, names)
	require.Equal(t, []string{":p", ":q"}, vals, "a placeholder is a token, not a substring of another")

	// A name is used by the projection, a value is not.
	names, vals = UnusedPlaceholders(map[string]string{"#a": "a"}, map[string]*types.Item{":a": item}, []string{"#a", ":a"}, nil)
	require.Empty(t, names)
	require.Equal(t, []string{":a"}, vals)
}

func TestNativeHasMatcher(t *testing.T) {
	native := NewNativeInterpreter()
	native.AddMatcher("t", ExpressionTypeFilter, "ok", func(_, _ map[string]*types.Item) bool { return true })

	require.True(t, native.HasMatcher("t", "ok", ExpressionTypeFilter))
	require.False(t, native.HasMatcher("t", "ok", ExpressionTypeKey))
	require.False(t, native.HasMatcher("other", "ok", ExpressionTypeFilter))
	require.False(t, native.HasMatcher("t", "no", ExpressionTypeFilter))
}

func TestScanExpressionOrderKeepsTheTextOrderOfBothKinds(t *testing.T) {
	scan := language.ScanExpression("x = :b AND #a = :b AND #c = :a")

	require.Equal(t, []string{":b", "#a", "#c", ":a"}, scan.Order)
	require.Equal(t, []string{"#a", "#c"}, scan.Names)
	require.Equal(t, []string{":b", ":a"}, scan.Values)
}
