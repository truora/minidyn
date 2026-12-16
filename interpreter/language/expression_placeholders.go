package language

import "strings"

// ExpressionScan is what one lexer pass finds in an expression text.
type ExpressionScan struct {
	// Names are the #name placeholders, each once, in first-seen order.
	Names []string
	// Values are the :value placeholders, each once, in first-seen order.
	Values []string
	// Order are the placeholders of both kinds, each once, in the order they first appear in the
	// text: DynamoDB reports the first one a request does not declare, whichever its kind.
	Order []string
	// Refs are the placeholders of both kinds each time the text names them, in text order: a
	// placeholder used twice is there twice. Nil when there are none.
	Refs []string
	// IndexSyntax is the detail of the first syntax error DynamoDB finds in a list index while
	// parsing: a token between [ and ] that is not an integer literal, or a literal with a
	// leading zero. It is "" when there is none.
	IndexSyntax string
	// IndexRange is the error for the first literal list index above DynamoDB's range, or "".
	// DynamoDB reports it after the syntax checks.
	IndexRange string
}

// scanTokensOnStack and scanPlaceholdersOnStack are how many tokens and placeholders
// ScanExpression keeps in buffers on its stack; a longer text grows them on the heap.
const (
	scanTokensOnStack       = 32
	scanPlaceholdersOnStack = 16
)

type scanToken struct {
	tok        Token
	start, end int
}

// ScanExpression lexes the expression once. An empty expression yields an empty scan. Lexing is
// the same for every expression kind.
func ScanExpression(expression string) ExpressionScan {
	l := NewLexer(expression)

	var (
		tokBuf   [scanTokensOnStack]scanToken
		orderBuf [scanPlaceholdersOnStack]string
		refsBuf  [scanPlaceholdersOnStack]string
	)

	toks := tokBuf[:0]

	for tok, start, end := l.nextSpan(); tok.Type != EOF; tok, start, end = l.nextSpan() {
		toks = append(toks, scanToken{tok, start, end})
	}

	var scan ExpressionScan

	order := orderBuf[:0]
	refs := refsBuf[:0]
	names := 0

	var index map[string]bool

	for i, st := range toks {
		tok := st.tok

		// The first token after a bracket is a list index, whatever it is.
		if i > 0 && toks[i-1].tok.Type == LBRACKET {
			near := expression[toks[i-1].start:st.end]
			if i+1 < len(toks) {
				near = expression[toks[i-1].start:toks[i+1].end]
			}

			scan.noteListIndex(classifyListIndexToken(tok, near))
		}

		if tok.Type == IDENT && isPlaceholder(tok.Literal) {
			refs = append(refs, tok.Literal)
		}

		if tok.Type != IDENT || !isPlaceholder(tok.Literal) || seenPlaceholder(order, index, tok.Literal) {
			continue
		}

		order = append(order, tok.Literal)
		index = indexPlaceholders(order, index)

		if tok.Literal[0] == '#' {
			names++
		}
	}

	scan.Names, scan.Values, scan.Order, scan.Refs = splitPlaceholders(order, refs, names)

	return scan
}

func isPlaceholder(literal string) bool {
	return strings.HasPrefix(literal, "#") || strings.HasPrefix(literal, ":")
}

// seenPlaceholder says whether a scan has seen placeholder already: in index once there is one,
// in the order otherwise.
func seenPlaceholder(order []string, index map[string]bool, placeholder string) bool {
	if index != nil {
		return index[placeholder]
	}

	for _, seen := range order {
		if seen == placeholder {
			return true
		}
	}

	return false
}

// indexPlaceholders keeps index up to date with the last placeholder of order, and builds it
// once order holds more than a stack buffer does, so that a long text is not scanned in quadratic
// time.
func indexPlaceholders(order []string, index map[string]bool) map[string]bool {
	switch {
	case index != nil:
		index[order[len(order)-1]] = true
	case len(order) > scanPlaceholdersOnStack:
		index = make(map[string]bool, 2*len(order))
		for _, seen := range order {
			index[seen] = true
		}
	}

	return index
}

// splitPlaceholders copies the placeholders, in order, into one array that holds Order, then
// the names and the values apart, then the mentions (Refs). Each slice is capped at its own end, so appending to one
// never writes into another. Names and Values are empty, not nil, when there are none, and Order
// is nil.
func splitPlaceholders(order, refs []string, names int) (nameList, valueList, all, mentions []string) {
	if len(order) == 0 {
		return []string{}, []string{}, nil, nil
	}

	n := len(order)
	buf := make([]string, 2*n+len(refs))

	mentions = buf[2*n : 2*n+len(refs) : 2*n+len(refs)]
	copy(mentions, refs)

	all = buf[:n:n]
	copy(all, order)

	nameList = buf[n : n : n+names]
	valueList = buf[n+names : n+names : 2*n]

	for _, placeholder := range order {
		if placeholder[0] == '#' {
			nameList = append(nameList, placeholder)
		} else {
			valueList = append(valueList, placeholder)
		}
	}

	return nameList, valueList, all, mentions
}

// noteListIndex keeps the first syntax error and the first range error among the list indexes.
func (s *ExpressionScan) noteListIndex(syntax, rangeErr string) {
	if s.IndexSyntax == "" {
		s.IndexSyntax = syntax
	}

	if s.IndexRange == "" {
		s.IndexRange = rangeErr
	}
}

// Placeholders scans the expression once for attribute name placeholders (#name) and
// attribute value placeholders (:value), returning each one once in first-seen order. An
// empty expression yields no results.
func Placeholders(expression string) (names, values []string) {
	scan := ScanExpression(expression)

	return scan.Names, scan.Values
}
