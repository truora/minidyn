package language

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A byte above ASCII is a token of its own, whose text is what string(ch) makes of the byte, as
// before token texts became slices of the input: "é" is two of them. Go makes the byte a rune;
// TinyGo does not, so the test compares with the same conversion rather than with a literal.
func TestLexerKeepsNonASCIIBytesAsRunes(t *testing.T) {
	l := NewLexer("é")

	for _, b := range []byte("é") {
		tok := l.NextToken()
		require.Equal(t, TokenType(ILLEGAL), tok.Type)
		require.Equal(t, string(b), tok.Literal)
	}

	require.Equal(t, TokenType(EOF), l.NextToken().Type)
}

// A word that is not ASCII is upper-cased as strings.ToUpper does it, which folds the long s of
// "ſet" into the S of SET.
func TestLookupIdentFoldsNonASCIIWords(t *testing.T) {
	require.Equal(t, TokenType(SET), LookupIdent("ſet"))
	require.Equal(t, TokenType(IDENT), LookupIdent("séT"))
}
