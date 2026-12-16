package interpreter

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// DynamoDB (and DynamoDB Local) reject an expression over 4096 bytes, first among the checks of
// that expression, with the expression's label (#140). Condition, filter and key condition
// expressions name their size; update and projection expressions do not.
func TestCheckExpressionSize(t *testing.T) {
	t.Parallel()

	pad := func(base string, total int) string { return base + strings.Repeat(" ", total-len(base)) }

	tests := []struct {
		label, base, want string
	}{
		{"ConditionExpression", "attribute_exists(a)", "Invalid ConditionExpression: Expression size has exceeded the maximum allowed size; expression size: 4097"},
		{"FilterExpression", "attribute_exists(a)", "Invalid FilterExpression: Expression size has exceeded the maximum allowed size; expression size: 4097"},
		{"KeyConditionExpression", "a = :v", "Invalid KeyConditionExpression: Expression size has exceeded the maximum allowed size; expression size: 4097"},
		{"UpdateExpression", "REMOVE a", "Invalid UpdateExpression: Expression size has exceeded the maximum allowed size;"},
		{"ProjectionExpression", "a", "Invalid ProjectionExpression: Expression size has exceeded the maximum allowed size;"},
	}

	for _, tt := range tests {
		t.Run(tt.label, func(t *testing.T) {
			t.Parallel()

			require.NoError(t, CheckExpressionSize(tt.label, pad(tt.base, 4096)))
			require.NoError(t, CheckExpressionSize(tt.label, ""))

			err := CheckExpressionSize(tt.label, pad(tt.base, 4097))
			require.Error(t, err)
			require.True(t, strings.HasPrefix(err.Error(), tt.want), err.Error())
			// minidyn's own context goes after ` | `.
			require.Contains(t, err.Error(), types.DetailSeparator)
			require.ErrorIs(t, err, ErrSyntaxError)
		})
	}
}

// The size counts bytes, not characters.
func TestCheckExpressionSizeCountsBytes(t *testing.T) {
	t.Parallel()

	require.Error(t, CheckExpressionSize("FilterExpression", strings.Repeat("é", 2049)))
	require.NoError(t, CheckExpressionSize("FilterExpression", strings.Repeat("é", 2048)))
}

// An oversized expression is reported before its syntax, its placeholders and its operands, by
// every entry point, and for an update before the condition is looked at.
func TestExpressionSizeComesFirst(t *testing.T) {
	t.Parallel()

	big := func(s string) string { return s + strings.Repeat(" ", 5000) }

	t.Run("in order", func(t *testing.T) {
		t.Parallel()

		for _, text := range []string{"(((", "attribute_exists(#un)", "a = :uv", "attribute_exists(a, b)"} {
			err := ValidateExpressionsInOrder(nil, nil, LabeledExpression{Label: "ConditionExpression", Expression: big(text)})
			require.ErrorContains(t, err, "Invalid ConditionExpression: Expression size has exceeded the maximum allowed size; expression size: ")
		}

		err := ValidateExpressionsInOrder(nil, nil,
			LabeledExpression{Label: "UpdateExpression", Expression: big("SET")},
			LabeledExpression{Label: "ConditionExpression", Expression: "((("},
		)
		require.ErrorContains(t, err, "Invalid UpdateExpression: Expression size has exceeded")

		// The update is checked in full before the condition's size.
		err = ValidateExpressionsInOrder(nil, nil,
			LabeledExpression{Label: "UpdateExpression", Expression: "SET"},
			LabeledExpression{Label: "ConditionExpression", Expression: big("a = b")},
		)
		require.ErrorContains(t, err, "Invalid UpdateExpression: Syntax error")
	})

	t.Run("search", func(t *testing.T) {
		t.Parallel()

		for _, text := range []string{"(((", "attribute_exists(#un)", "a = :uv"} {
			err := ValidateSearchExpression("FilterExpression", big(text), nil, nil)
			require.ErrorContains(t, err, "Invalid FilterExpression: Expression size has exceeded the maximum allowed size; expression size: ")
		}
	})

	t.Run("projection", func(t *testing.T) {
		t.Parallel()

		for _, text := range []string{"a,,", "#un"} {
			_, err := CheckProjection(big(text), nil)
			require.EqualError(t, err, "Invalid ProjectionExpression: Expression size has exceeded the maximum allowed size;"+
				types.Detail("size", "5003", "limit", "4096"))
		}
	})
}

// Only "" is no expression: DynamoDB reads a text of whitespace as one, which is a syntax error or
// over the size limit (#140).
func TestHasExpression(t *testing.T) {
	t.Parallel()

	require.False(t, HasExpression())
	require.False(t, HasExpression("", ""))
	require.True(t, HasExpression("", " "))
	require.True(t, HasExpression("a = b"))
}

// A placeholder key is checked as DynamoDB Local does: empty, then too long (over 255 bytes,
// the prefix included), then syntax. Only the names' text carries the size.
func TestPlaceholderKeyProblem(t *testing.T) {
	t.Parallel()

	long := func(prefix string, n int) string { return prefix + strings.Repeat("a", n-1) }

	tests := []struct {
		name  string
		isKey bool
		key   string
		want  string
	}{
		{"valid name", true, "#a_1", ""},
		{"valid value", false, ":a_1", ""},
		{"longest name", true, long("#", 255), ""},
		{"longest value", false, long(":", 255), ""},
		{"empty name", true, "", "The expression attribute map contains an empty key;"},
		{"empty value", false, "", "The expression attribute map contains an empty key;"},
		{"long name", true, long("#", 256), "The expression attribute map contains a key that is too long; size of key: 256"},
		{"long value", false, long(":", 300), "The expression attribute map contains a key that is too long;"},
		{"bad name", true, "a-b", `Syntax error; key: "a-b"`},
		{"bad value", false, "#a", `Syntax error; key: "#a"`},
		{"bare prefix", true, "#", `Syntax error; key: "#"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, PlaceholderKeyProblem(tt.isKey, tt.key))
		})
	}
}

// The syntax of a placeholder key: its prefix, then one or more ASCII letters, digits or
// underscores, and nothing else.
func TestPlaceholderKeySyntax(t *testing.T) {
	t.Parallel()

	tests := []struct {
		isName bool
		key    string
		ok     bool
	}{
		{true, "#", false},
		{false, ":", false},
		{true, "#a", true},
		{false, ":_1", true},
		{true, "#a-b", false},
		{true, "#é", false},
		{false, ":a b", false},
		{true, ":a", false},
		{false, "#a", false},
		{true, "a", false},
		{true, "#a\n", false},
		{true, "#Az09_", true},
	}

	for _, tt := range tests {
		got := PlaceholderKeyProblem(tt.isName, tt.key) == ""
		require.Equal(t, tt.ok, got, tt.key)
	}

	require.Equal(t, `Syntax error; key: "#é"`, PlaceholderKeyProblem(true, "#é"))
	require.NotEmpty(t, PlaceholderKeyProblem(true, ""))
}

// The detail of a bad placeholder key says what its text does not: the key when it is empty, the
// size and the limit when it is too long, nothing for a syntax error, whose text quotes the key.
func TestPlaceholderKeyDetail(t *testing.T) {
	t.Parallel()

	require.Equal(t, ` | key: ""`, PlaceholderKeyDetail(""))
	require.Equal(t, " | size: 256; limit: 255", PlaceholderKeyDetail("#"+strings.Repeat("a", 255)))
	require.Equal(t, " | size: 300; limit: 255", PlaceholderKeyDetail(":"+strings.Repeat("a", 299)))
	require.Empty(t, PlaceholderKeyDetail("#"+strings.Repeat("a", 254)))
	require.Empty(t, PlaceholderKeyDetail("a-b"))
}

// An expression weighs its text plus, each time it names a placeholder, the attribute name or the
// value it stands for. The keys of the placeholders and what other expressions use do not count. It
// is over the limit when it passes 1 MiB, as DynamoDB Local does (#468).
func TestCheckExpressionTotalSize(t *testing.T) {
	t.Parallel()

	const limit = ExpressionsTotalSizeLimit

	str := func(n int) *types.Item { return &types.Item{S: new(strings.Repeat("x", n))} }
	names := map[string]string{"#n": strings.Repeat("n", 1000)}
	text := "#n = :v AND #n = :w"
	over := func(err error) { t.Helper(); require.Error(t, err) }

	// the text is 19 bytes and #n is named twice: 2000 bytes, with :w of 1 byte
	atLimit := map[string]*types.Item{":v": str(limit - 19 - 2000 - 1), ":w": str(1)}
	require.NoError(t, CheckExpressionTotalSize("FilterExpression", text, names, atLimit))

	atLimit[":v"] = str(limit - 19 - 2000)
	err := CheckExpressionTotalSize("FilterExpression", text, names, atLimit)
	over(err)
	require.EqualError(t, err, "Invalid FilterExpression: Expression size has exceeded the maximum allowed size;"+types.Detail("size", "1048577", "limit", "1048576"))

	// a value named twice counts twice, an unreferenced one never
	twice := map[string]*types.Item{":v": str(limit / 2), ":unused": str(limit)}
	over(CheckExpressionTotalSize("ConditionExpression", "a = :v AND b = :v", nil, twice))
	require.NoError(t, CheckExpressionTotalSize("ConditionExpression", "a = :v", nil, map[string]*types.Item{":v": str(limit - 6), ":unused": str(limit)}))

	// a text over the limit is over without the placeholders
	over(CheckExpressionTotalSize("UpdateExpression", strings.Repeat(" ", limit+1), nil, nil))

	// no placeholders to read
	require.NoError(t, CheckExpressionTotalSize("ProjectionExpression", "a", nil, nil))
}
