//go:build !race && !tinygo

// Allocation counts measure the gc toolchain's runtime; TinyGo's allocator differs.

package language

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Starting a parser allocates the parser and its lexer, nothing for its grammar: the functions
// that say how each token is read build nothing.
func TestNewParserAllocatesOnlyTheParser(t *testing.T) {
	require.Equal(t, 2.0, testing.AllocsPerRun(100, func() { NewParser(NewLexer("")) }))
	require.Equal(t, 2.0, testing.AllocsPerRun(100, func() { NewUpdateParser(NewLexer("")) }))
}

// Lexing allocates nothing per token: an operator's text and an identifier are slices of the
// input, and finding a keyword upper-cases it without a new string.
func TestLexingAllocatesNothingPerToken(t *testing.T) {
	const input = "#st = :v AND attribute_exists(pk) OR size(a.b[0]) <= :n, x <> y, z >= :w - :q"

	l := NewLexer(input)
	tokens := 0

	allocs := testing.AllocsPerRun(100, func() {
		*l = Lexer{input: input}
		l.readChar()

		for tokens = 0; l.NextToken().Type != EOF; tokens++ {
			continue
		}
	})

	require.Zero(t, allocs)
	require.Equal(t, 30, tokens)
}

// A keyword is found whatever its case, with no allocation; a word that is not one is IDENT.
func TestLookupIdentIsCaseInsensitiveWithoutAllocating(t *testing.T) {
	require.Equal(t, TokenType(AND), LookupIdent("and"))
	require.Equal(t, TokenType(AND), LookupIdent("AnD"))
	require.Equal(t, TokenType(IDENT), LookupIdent("status"))
	require.Zero(t, testing.AllocsPerRun(100, func() { LookupIdent("between") }))
	require.Zero(t, testing.AllocsPerRun(100, func() { LookupIdent("status") }))
}

// A whole parse allocates what its tree needs. The counts are pinned so that they check that
// parseExpression's frame buffer stays on the stack: a static call from openOperand into the
// update parser once made it escape, one more allocation per operand.
func TestParseAllocations(t *testing.T) {
	condition := testing.AllocsPerRun(100, func() {
		NewParser(NewLexer("(#a = :b AND NOT attribute_exists(c)) OR size(d.e[1]) > :f")).ParseConditionalExpression()
	})
	update := testing.AllocsPerRun(100, func() {
		NewUpdateParser(NewLexer("SET #a = #a + :b, c = list_append(c, :d) REMOVE e[2]")).ParseUpdateExpression()
	})

	require.Equal(t, [2]float64{23, 26}, [2]float64{condition, update})
}
