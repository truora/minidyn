package language

import (
	"strings"
	"unicode/utf8"
)

// SyntaxKind is the grammar an expression is checked against.
type SyntaxKind int

const (
	// ConditionSyntax is the grammar of condition, filter and key condition expressions.
	ConditionSyntax SyntaxKind = iota
	// UpdateSyntax is the grammar of update expressions.
	UpdateSyntax
	// ProjectionSyntax is the grammar of projection expressions.
	ProjectionSyntax
)

// CheckSyntax returns the detail of the first syntax error in input, worded as DynamoDB Local
// words it (`token: "=", near: "= = :v"`), or "" when the text parses. The token is the first one
// the grammar cannot take; near is the source from the token before it to the end of the one
// after it (to the end of the text when that one is the end of the input). A text with a syntax
// error is the same for every operation, so the caller adds the "Invalid <Expression>: Syntax
// error; " prefix of the expression it is checking.
//
// It reads the grammar DynamoDB Local accepts, which the Pratt parser of this package is looser
// about, and it is the one place that words the error: the parser still builds the tree of a text
// that passes.
func CheckSyntax(kind SyntaxKind, input string) string {
	c := &syntaxChecker{input: input, toks: lexSyntax(input)}

	switch kind {
	case UpdateSyntax:
		c.update()
	case ProjectionSyntax:
		c.projection()
	default:
		c.condition()
	}

	return c.detail
}

// RedundantParentheses is what CheckSyntax returns, in place of the detail of a token, for a
// parenthesized expression that holds only another one: DynamoDB words it as a complaint of its
// own, not as a syntax error, so the caller must not give it the "Syntax error; " prefix.
const RedundantParentheses = "The expression has redundant parentheses;"

type syntaxTokenKind int

const (
	synEOF syntaxTokenKind = iota
	// synWord is a name: a letter followed by letters, digits and underscores, that is not a keyword.
	synWord
	// synKeyword is AND, OR, NOT, BETWEEN, IN, SET, REMOVE, ADD or DELETE, in any case.
	synKeyword
	// synNumber is 0, or digits that do not start with a zero.
	synNumber
	// synValue is a :placeholder.
	synValue
	// synName is a #placeholder.
	synName
	// synSymbol is any other character, or the comparison operators of two characters.
	synSymbol
)

type syntaxToken struct {
	kind       syntaxTokenKind
	text       string
	start, end int
}

var syntaxKeywords = map[string]bool{
	"AND": true, "OR": true, "NOT": true, "BETWEEN": true, "IN": true,
	"SET": true, "REMOVE": true, "ADD": true, "DELETE": true,
}

// lexSyntax splits input into the tokens of DynamoDB Local's lexer, which differ from the
// interpreter's in the details that its error texts show: a number is its own token, so 12ab is 12
// and ab, and an underscore does not start a name.
func lexSyntax(input string) []syntaxToken {
	var toks []syntaxToken

	for i := 0; i < len(input); {
		if isSyntaxSpace(input[i]) {
			i++

			continue
		}

		kind, end := lexSyntaxToken(input, i)
		toks = append(toks, syntaxToken{kind: kind, text: input[i:end], start: i, end: end})
		i = end
	}

	return append(toks, syntaxToken{kind: synEOF, text: "<EOF>", start: len(input), end: len(input)})
}

// lexSyntaxToken reads the token that starts at input[start], and returns its kind and where it ends.
func lexSyntaxToken(input string, start int) (kind syntaxTokenKind, end int) {
	ch := input[start]

	switch {
	case isLetter(ch):
		end = skipWordChars(input, start+1)

		if syntaxKeywords[strings.ToUpper(input[start:end])] {
			return synKeyword, end
		}

		return synWord, end
	case ch >= '0' && ch <= '9':
		end = start + 1

		// A zero is a number of its own: 007 is 0, 0 and 7.
		for ch != '0' && end < len(input) && input[end] >= '0' && input[end] <= '9' {
			end++
		}

		return synNumber, end
	case (ch == ':' || ch == '#') && start+1 < len(input) && isWordChar(input[start+1]):
		if ch == '#' {
			return synName, skipWordChars(input, start+1)
		}

		return synValue, skipWordChars(input, start+1)
	}

	return synSymbol, start + symbolLength(input, start)
}

func isSyntaxSpace(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r'
}

func isWordChar(ch byte) bool {
	return isLetter(ch) || ch >= '0' && ch <= '9' || ch == '_'
}

func skipWordChars(input string, i int) int {
	for i < len(input) && isWordChar(input[i]) {
		i++
	}

	return i
}

// symbolLength is the length of the symbol at input[i]: <>, <= and >= are one token, any other
// character, whatever its size in bytes, is its own.
func symbolLength(input string, i int) int {
	if (input[i] == '<' || input[i] == '>') && i+1 < len(input) {
		if next := input[i+1]; next == '=' || input[i] == '<' && next == '>' {
			return 2
		}
	}

	_, size := utf8.DecodeRuneInString(input[i:])

	return size
}

// operandKind says what a parsed piece of a condition is, which decides the token that DynamoDB
// rejects after it: a bare path or value is no condition, and a comparison is no operand.
type operandKind int

const (
	// operandValue is a path, a value placeholder or a parenthesized one of those.
	operandValue operandKind = iota
	// operandCall is a function call, which may stand alone as a condition or be an operand.
	operandCall
	// operandBool is a comparison, BETWEEN, IN, or a combination of them with AND, OR or NOT.
	operandBool
)

type syntaxChecker struct {
	input  string
	toks   []syntaxToken
	pos    int
	detail string
	// lastGroupOpen and lastGroupClose are the token positions of the parentheses of the group
	// closed last, which tell a group that holds only another group (RedundantParentheses).
	lastGroupOpen, lastGroupClose int
	// redundantOperand is set by a redundant group around a bare operand, which is a condition
	// only if a comparison follows it: DynamoDB reports the parentheses then, and a syntax error
	// at the next token when none does.
	redundantOperand bool
	// callDepth is how many function calls the checker is inside, and redundantInCall whether a
	// redundant group was read in the innermost one: DynamoDB reports it when that call closes.
	callDepth       int
	redundantInCall bool
}

// redundant records a redundant group: DynamoDB's error, unless the checker is inside a call,
// whose closing parenthesis comes first.
func (c *syntaxChecker) redundant() {
	switch {
	case c.failed():
	case c.callDepth > 0:
		c.redundantInCall = true
	default:
		c.detail = RedundantParentheses
	}
}

func (c *syntaxChecker) cur() syntaxToken { return c.toks[c.pos] }

func (c *syntaxChecker) next() { c.pos = min(c.pos+1, len(c.toks)-1) }

func (c *syntaxChecker) failed() bool { return c.detail != "" }

func (c *syntaxChecker) curIsSymbol(text string) bool {
	t := c.cur()

	return t.kind == synSymbol && t.text == text
}

func (c *syntaxChecker) curIsKeyword(word string) bool {
	t := c.cur()

	return t.kind == synKeyword && strings.EqualFold(t.text, word)
}

// fail records the error at the current token, unless one is already recorded.
func (c *syntaxChecker) fail() {
	if c.failed() {
		return
	}

	start := 0
	if c.pos > 0 {
		start = c.toks[c.pos-1].start
	}

	end := c.toks[c.pos].end
	if c.pos+1 < len(c.toks) {
		end = c.toks[c.pos+1].end
	}

	c.detail = `token: "` + c.cur().text + `", near: "` + c.input[start:end] + `"`
}

// closeGroup takes the closing parenthesis of the group opened at toks[open], or fails at the
// current token, and reports whether the group is redundant: its whole content is another group.
func (c *syntaxChecker) closeGroup(open int) (redundant bool) {
	if !c.expectSymbol(")") {
		return false
	}

	closeAt := c.pos - 1
	redundant = c.lastGroupOpen == open+1 && c.lastGroupClose == closeAt-1
	c.lastGroupOpen, c.lastGroupClose = open, closeAt

	return redundant
}

// closeOperandGroup is closeGroup for a group that can only be an operand: a redundant one is
// DynamoDB's error as it reads the closing parenthesis, ahead of whatever follows in the text.
func (c *syntaxChecker) closeOperandGroup(open int) {
	if c.closeGroup(open) {
		c.redundant()
	}
}

// expectSymbol takes the symbol or fails at the current token.
func (c *syntaxChecker) expectSymbol(text string) bool {
	if !c.curIsSymbol(text) {
		c.fail()

		return false
	}

	c.next()

	return true
}

// atEnd fails unless the whole text is read.
func (c *syntaxChecker) atEnd() {
	if c.cur().kind != synEOF {
		c.fail()
	}
}

func (c *syntaxChecker) condition() {
	kind := c.or()
	if c.failed() {
		return
	}

	if kind == operandValue {
		c.fail()

		return
	}

	c.atEnd()
}

// requireBool fails at the current token, the one after kind, when kind is a bare operand: a
// condition is a comparison or a call, and an operand without an operator is no condition.
func (c *syntaxChecker) requireBool(kind operandKind) bool {
	if kind == operandValue {
		c.fail()

		return false
	}

	return true
}

func (c *syntaxChecker) or() operandKind {
	return c.chain("OR", c.and)
}

func (c *syntaxChecker) and() operandKind {
	return c.chain("AND", c.not)
}

// chain parses operands separated by the keyword, each of which must be a condition.
func (c *syntaxChecker) chain(keyword string, operand func() operandKind) operandKind {
	kind := operand()
	if c.failed() {
		return kind
	}

	for c.curIsKeyword(keyword) {
		if !c.requireBool(kind) {
			return kind
		}

		c.next()

		kind = operand()
		if c.failed() || !c.requireBool(kind) {
			return kind
		}

		kind = operandBool
	}

	return kind
}

func (c *syntaxChecker) not() operandKind {
	if !c.curIsKeyword("NOT") {
		return c.comparison()
	}

	c.next()

	kind := c.not()
	if c.failed() || !c.requireBool(kind) {
		return kind
	}

	return operandBool
}

var comparisonOperators = map[string]bool{"=": true, "<>": true, "<": true, "<=": true, ">": true, ">=": true}

// comparison is an operand, or a group of conditions, that may be followed by a comparison
// operator, BETWEEN or IN. A bare operand is returned as one: whether it is a condition depends on
// what follows it, which the caller knows.
func (c *syntaxChecker) comparison() operandKind {
	left := c.operandOrGroup()
	if c.failed() {
		return left
	}

	t := c.cur()

	if c.redundantOperand {
		c.redundantOperand = false

		if t.kind == synSymbol && comparisonOperators[t.text] || c.curIsKeyword("BETWEEN") || c.curIsKeyword("IN") {
			c.redundant()

			return left
		}
	}

	switch {
	case t.kind == synSymbol && comparisonOperators[t.text]:
		return c.comparisonRest(left, func() {
			c.next()
			c.operand()
		})
	case c.curIsKeyword("BETWEEN"):
		return c.comparisonRest(left, func() {
			c.next()

			c.operand()

			if c.failed() {
				return
			}

			if !c.curIsKeyword("AND") {
				c.fail()

				return
			}

			c.next()
			c.operand()
		})
	case c.curIsKeyword("IN"):
		return c.comparisonRest(left, func() {
			c.next()

			if c.expectSymbol("(") {
				c.operandList()
			}
		})
	}

	return left
}

// comparisonRest checks that left can be compared, a group of conditions cannot, and reads the
// rest of the comparison.
func (c *syntaxChecker) comparisonRest(left operandKind, rest func()) operandKind {
	if left == operandBool {
		c.fail()

		return left
	}

	rest()

	return operandBool
}

// operandList reads operands separated by commas up to the closing parenthesis.
func (c *syntaxChecker) operandList() {
	for {
		c.operand()

		if c.failed() {
			return
		}

		if !c.curIsSymbol(",") {
			c.expectSymbol(")")

			return
		}

		c.next()
	}
}

// operandOrGroup is operand, or a parenthesized condition: the opening parenthesis of a condition
// is the one that is not followed by an operand and its closing parenthesis.
func (c *syntaxChecker) operandOrGroup() operandKind {
	if !c.curIsSymbol("(") {
		return c.operand()
	}

	open := c.pos

	c.next()

	kind := c.or()
	if c.failed() {
		return kind
	}

	if c.closeGroup(open) && !c.failed() {
		if kind != operandValue {
			c.redundant()
		} else {
			c.redundantOperand = true
		}
	}

	return kind
}

// operand reads a path, a value placeholder, a function call or a parenthesized operand.
func (c *syntaxChecker) operand() operandKind {
	t := c.cur()

	switch {
	case t.kind == synValue:
		c.next()

		return operandValue
	case c.curIsSymbol("("):
		open := c.pos

		c.next()
		c.operand()

		if !c.failed() {
			c.closeOperandGroup(open)
		}

		return operandValue
	case t.kind == synWord && c.toks[c.pos+1].kind == synSymbol && c.toks[c.pos+1].text == "(":
		c.next()
		c.next()

		if c.curIsSymbol(")") {
			c.fail()

			return operandCall
		}

		outer := c.redundantInCall
		c.redundantInCall = false
		c.callDepth++

		c.operandList()

		c.callDepth--

		if c.redundantInCall && !c.failed() {
			c.detail = RedundantParentheses
		}

		c.redundantInCall = outer

		return operandCall
	}

	c.path()

	return operandValue
}

// path reads a document path: a name followed by .name and [number] steps.
func (c *syntaxChecker) path() {
	if !c.name() {
		return
	}

	for !c.failed() {
		switch {
		case c.curIsSymbol("."):
			c.next()
			c.name()
		case c.curIsSymbol("["):
			c.next()

			if c.cur().kind != synNumber {
				c.fail()

				return
			}

			c.next()
			c.expectSymbol("]")
		default:
			return
		}
	}
}

// name takes an attribute name, a word or a #placeholder, or fails.
func (c *syntaxChecker) name() bool {
	if k := c.cur().kind; k != synWord && k != synName {
		c.fail()

		return false
	}

	c.next()

	return true
}

func (c *syntaxChecker) projection() {
	for {
		c.path()

		if c.failed() {
			return
		}

		if !c.curIsSymbol(",") {
			c.atEnd()

			return
		}

		c.next()
	}
}

var updateClauses = map[string]bool{"SET": true, "REMOVE": true, "ADD": true, "DELETE": true}

func (c *syntaxChecker) update() {
	for {
		t := c.cur()
		if t.kind != synKeyword || !updateClauses[strings.ToUpper(t.text)] {
			c.fail()

			return
		}

		c.next()
		c.actions(strings.ToUpper(t.text))

		if c.failed() {
			return
		}

		if c.cur().kind == synEOF {
			return
		}
	}
}

// actions reads the comma separated actions of a clause, which end at the next clause or the end.
func (c *syntaxChecker) actions(clause string) {
	for {
		c.path()

		if c.failed() {
			return
		}

		switch clause {
		case "SET":
			if !c.expectSymbol("=") {
				return
			}

			c.setValue()
		case "ADD", "DELETE":
			if c.cur().kind != synValue {
				c.fail()

				return
			}

			c.next()
		}

		if c.failed() {
			return
		}

		if !c.curIsSymbol(",") {
			return
		}

		c.next()
	}
}

// setValue reads an operand, or the sum or difference of two, the right side of a SET action. A
// parenthesized sum is the whole value, as in Local: no operator follows it, and a sum is not an
// operand after an operator.
func (c *syntaxChecker) setValue() {
	isSum := c.setOperand(true)

	if c.failed() || !c.curIsSymbol("+") && !c.curIsSymbol("-") {
		return
	}

	if isSum {
		c.fail()

		return
	}

	c.next()
	c.setOperand(false)
}

// setOperand is operand, where a parenthesized operand may hold a sum when allowSum is set. It
// reports whether it read such a sum.
func (c *syntaxChecker) setOperand(allowSum bool) bool {
	if !c.curIsSymbol("(") {
		c.operand()

		return false
	}

	open := c.pos

	c.next()

	isSum := c.setOperand(allowSum)

	if !c.failed() && (c.curIsSymbol("+") || c.curIsSymbol("-")) {
		if !allowSum || isSum {
			c.fail()

			return false
		}

		isSum = true

		c.next()
		c.setOperand(false)
	}

	if !c.failed() {
		c.closeOperandGroup(open)
	}

	return isSum
}
