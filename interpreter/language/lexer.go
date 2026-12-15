package language

import "unicode/utf8"

// Lexer types expression lexer
type Lexer struct {
	input    string
	position int
	// current position in input (points to current char)
	readPosition int
	// current reading position in input (after current char)
	ch byte // current char under examination
}

// singleChar is the token of a character that is a token on its own, if it is one.
func singleChar(ch byte) (TokenType, bool) {
	switch ch {
	case '=':
		return EQ, true
	case '(':
		return LPAREN, true
	case ')':
		return RPAREN, true
	case ',':
		return COMMA, true
	case '+':
		return PLUS, true
	case '-':
		return MINUS, true
	default:
		return "", false
	}
}

// NewLexer creates a new lexer
func NewLexer(input string) *Lexer {
	l := &Lexer{input: input}
	l.readChar()

	return l
}

// nextSpan is NextToken that also returns where the token is in the input: start is its first
// byte and end the byte after its last, so input[start:end] is the token as written.
func (l *Lexer) nextSpan() (tok Token, start, end int) {
	l.skipWhitespace()

	start = min(l.position, len(l.input))
	tok = l.NextToken()
	end = min(l.position, len(l.input))

	return tok, start, end
}

func (l *Lexer) readChar() {
	if l.readPosition >= len(l.input) {
		l.ch = 0
	} else {
		l.ch = l.input[l.readPosition]
	}

	l.position = l.readPosition
	l.readPosition++
}

func (l *Lexer) manageLessThanToken() Token {
	var tok Token

	switch l.peekChar() {
	case '>':
		tok = l.pairToken(NotEQ)
	case '=':
		tok = l.pairToken(LTE)
	default:
		tok = l.newToken(LT)
	}

	return tok
}

func (l *Lexer) manageGreaterThanToken() Token {
	var tok Token

	switch l.peekChar() {
	case '=':
		tok = l.pairToken(GTE)
	default:
		tok = l.newToken(GT)
	}

	return tok
}

// NextToken look up for the next token
func (l *Lexer) NextToken() Token {
	var tok Token

	l.skipWhitespace()

	single, ok := singleChar(l.ch)
	if ok {
		tok = l.newToken(single)
		l.readChar()

		return tok
	}

	switch l.ch {
	case '<':
		tok = l.manageLessThanToken()
	case '>':
		tok = l.manageGreaterThanToken()
	case '[':
		tok = l.newToken(LBRACKET)
	case ']':
		tok = l.newToken(RBRACKET)
	case '.':
		tok = l.newToken(DOT)
	case 0:
		tok.Literal = ""
		tok.Type = EOF
	default:
		if isIdentifierLetter(l.ch) {
			tok.Literal = l.readIdentifier()
			tok.Type = LookupIdent(tok.Literal)

			return tok
		}

		tok = l.newToken(ILLEGAL)
	}

	l.readChar()

	return tok
}

func (l *Lexer) readIdentifier() string {
	position := l.position

	for isIdentifierLetter(l.ch) {
		l.readChar()
	}

	return l.input[position:l.position]
}

func isIdentifierLetter(ch byte) bool {
	return isLetter(ch) || '0' <= ch && ch <= '9' || ch == '_' || ch == ':' || ch == '#'
}

func isLetter(ch byte) bool {
	return 'a' <= ch && ch <= 'z' || 'A' <= ch && ch <= 'Z'
}

func (l *Lexer) skipWhitespace() {
	for l.ch == ' ' || l.ch == '\t' || l.ch == '\n' || l.ch == '\r' {
		l.readChar()
	}
}

// newToken is the token of the current character. Its text is a slice of the input, with no
// allocation; a byte above ASCII is the rune string(ch) makes of it, as it has always been.
func (l *Lexer) newToken(tokenType TokenType) Token {
	if l.ch < utf8.RuneSelf {
		return Token{Type: tokenType, Literal: l.input[l.position : l.position+1]}
	}

	return Token{Type: tokenType, Literal: string(l.ch)}
}

// pairToken is the token of the current character and the next, which it reads: <>, <= or >=.
func (l *Lexer) pairToken(tokenType TokenType) Token {
	start := l.position
	l.readChar()

	return Token{Type: tokenType, Literal: l.input[start : l.position+1]}
}

func (l *Lexer) peekChar() byte {
	if l.readPosition >= len(l.input) {
		return 0
	}

	return l.input[l.readPosition]
}
