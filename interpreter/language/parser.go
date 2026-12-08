package language

import (
	"fmt"
	"slices"
	"strings"
)

// Parser represent the interpreter parser
type Parser struct {
	l         *Lexer
	curToken  Token
	peekToken Token
	// prevStart is where the token before curToken starts in the input, curEnd where curToken
	// ends and peekEnd where peekToken ends, to quote the context of a list index error.
	prevStart, curStart, peekStart, curEnd, peekEnd int
	errors                                          []string

	unsupported bool

	// indexRange is the error for the first literal list index above DynamoDB's range. It is
	// kept out of errors because DynamoDB reports it only when the text has no syntax error.
	indexRange string

	// duplicateClause is DynamoDB's text for the first update clause (SET, REMOVE, ADD or
	// DELETE) that appears more than once, which it reports once the whole text parsed.
	duplicateClause string

	// actionCount is the number of actions parsed so far, and duplicateActions how many of them
	// DynamoDB has read when it reports duplicateClause: those up to the end of the clause that
	// repeats (see DuplicateClauseActions).
	actionCount      int
	duplicateActions int

	// updateClauseHeaders tracks SET/ADD/REMOVE/DELETE clause headers for the
	// current ParseUpdateExpression (each keyword at most once, per DynamoDB).
	updateClauseHeaders map[TokenType]bool

	prefixParseFns map[TokenType]prefixParseFn
	infixParseFns  map[TokenType]infixParseFn

	// nesting are the tokens that start an operand made of another one: NOT and an opening
	// parenthesis. They have no prefix function; parseNested reads them without recursion.
	nesting map[TokenType]bool
}

type (
	prefixParseFn func() Expression
	infixParseFn  func(Expression) Expression
)

const (
	_ int = iota
	precedenceValueLowset
	precedenceValueOR                // OR
	precedenceValueAND               // AND
	precedenceValueNOT               // NOT
	precedenceValueEqualComparators  // = <>
	precedenceValueBetweenComparator // BETWEEN
	precedenceValueComparators       // < <= > >=
	precedenceValueOperators         // + -
	precedenceValueCall              // myFunction(X)
	precedenceValueINDEX             // [] .
	precedenceValueInComparator      // IN
)

var precedences = map[TokenType]int{
	EQ:       precedenceValueEqualComparators,
	NotEQ:    precedenceValueEqualComparators,
	BETWEEN:  precedenceValueBetweenComparator,
	LT:       precedenceValueComparators,
	GT:       precedenceValueComparators,
	LTE:      precedenceValueComparators,
	GTE:      precedenceValueComparators,
	AND:      precedenceValueAND,
	OR:       precedenceValueOR,
	PLUS:     precedenceValueOperators,
	MINUS:    precedenceValueOperators,
	LPAREN:   precedenceValueCall,
	LBRACKET: precedenceValueINDEX,
	DOT:      precedenceValueINDEX,
	IN:       precedenceValueInComparator,
}

// NewParser creates a new parser
func NewParser(l *Lexer) *Parser {
	p := &Parser{
		l:      l,
		errors: []string{},
	}

	p.prefixParseFns = map[TokenType]prefixParseFn{}
	p.registerPrefix(IDENT, p.parseIdentifier)
	p.nesting = map[TokenType]bool{NOT: true, LPAREN: true}

	p.infixParseFns = make(map[TokenType]infixParseFn)
	p.registerInfix(EQ, p.parseInfixExpression)
	p.registerInfix(NotEQ, p.parseInfixExpression)
	p.registerInfix(LBRACKET, p.parseIndexExpression)
	p.registerInfix(DOT, p.parseIndexExpression)
	p.registerInfix(BETWEEN, p.parseBetweenExpression)
	p.registerInfix(LT, p.parseInfixExpression)
	p.registerInfix(GT, p.parseInfixExpression)
	p.registerInfix(LTE, p.parseInfixExpression)
	p.registerInfix(GTE, p.parseInfixExpression)
	p.registerInfix(AND, p.parseInfixExpression)
	p.registerInfix(OR, p.parseInfixExpression)
	p.registerInfix(LPAREN, p.parseCallExpression)
	p.registerInfix(IN, p.parseInExpression)

	// Read two tokens, so curToken and peekToken are both set
	p.nextToken()
	p.nextToken()

	return p
}

// NewUpdateParser creates a new parser for update expressions
func NewUpdateParser(l *Lexer) *Parser {
	p := &Parser{
		l:      l,
		errors: []string{},
	}

	p.prefixParseFns = map[TokenType]prefixParseFn{}
	p.registerPrefix(IDENT, p.parseIdentifier)
	p.nesting = map[TokenType]bool{LPAREN: true}
	p.registerPrefix(SET, p.parseUpdateActionExpression)
	p.registerPrefix(ADD, p.parseUpdateActionExpression)
	p.registerPrefix(REMOVE, p.parseUpdateActionExpression)
	p.registerPrefix(DELETE, p.parseUpdateActionExpression)

	p.infixParseFns = make(map[TokenType]infixParseFn)
	p.registerInfix(LBRACKET, p.parseIndexExpression)
	p.registerInfix(DOT, p.parseIndexExpression)
	p.registerInfix(LPAREN, p.parseCallExpression)

	p.registerInfix(PLUS, p.parseInfixExpression)
	p.registerInfix(MINUS, p.parseInfixExpression)

	// Read two tokens, so curToken and peekToken are both set
	p.nextToken()
	p.nextToken()

	return p
}

// IsUnsupportedExpression return if the parsed expression is not a supported feature
func (p *Parser) IsUnsupportedExpression() bool {
	return p.unsupported
}

// checkListIndex applies DynamoDB's rules for a list index to the token between brackets: a
// token that is not digits, or a literal with a leading zero, is a syntax error with the text
// Local reports; a literal above the range is only recorded (IndexRangeError).
func (p *Parser) checkListIndex() {
	// near runs from the bracket to the end of the token after the index.
	end := p.curEnd
	if p.peekToken.Type != EOF {
		end = p.peekEnd
	}

	syntax, rangeErr := classifyListIndexToken(p.curToken, p.l.input[p.prevStart:end])

	if syntax != "" {
		p.errors = append(p.errors, "Syntax error; "+syntax)
	}

	if rangeErr != "" && p.indexRange == "" {
		p.indexRange = rangeErr
	}
}

// DuplicateClauseError returns DynamoDB's error for an update clause that appears twice, or "".
func (p *Parser) DuplicateClauseError() string {
	return p.duplicateClause
}

// endClause records, for the first clause that repeats, how many actions DynamoDB has read when
// that clause ends.
func (p *Parser) endClause(repeated bool) {
	if repeated && p.duplicateActions < 0 {
		p.duplicateActions = p.actionCount
	}
}

// DuplicateClauseActions is how many of the actions of the update, in the order of the text,
// DynamoDB has read when it reports DuplicateClauseError: those up to the end of the clause that
// repeats, whose problems come first. It is only meaningful when DuplicateClauseError is not "".
func (p *Parser) DuplicateClauseActions() int {
	return p.duplicateActions
}

// IndexRangeError returns the error DynamoDB reports for the first literal list index above
// 2147483647, or "". It is only meaningful when Errors is empty: DynamoDB reports a syntax
// error anywhere in the text first.
func (p *Parser) IndexRangeError() string {
	return p.indexRange
}

func (p *Parser) parseIdentifier() Expression {
	return &Identifier{Token: p.curToken, Value: p.curToken.Literal}
}

// Errors returns the errors found while parsing
func (p *Parser) Errors() []string {
	return p.errors
}

func (p *Parser) nextToken() {
	p.curToken = p.peekToken
	p.prevStart, p.curStart, p.curEnd = p.curStart, p.peekStart, p.peekEnd
	p.peekToken, p.peekStart, p.peekEnd = p.l.nextSpan()
}

// ParseProjectionExpression parses a comma-separated list of path expressions (ProjectionExpression).
// Whitespace may appear between paths. An empty input yields an empty slice and no errors.
func (p *Parser) ParseProjectionExpression() []Expression {
	var expressions []Expression

	if p.curToken.Type == EOF {
		return expressions
	}

	expressions = append(expressions, p.parseExpression(precedenceValueLowset))

	for p.peekTokenIs(COMMA) {
		p.nextToken()
		p.nextToken()
		expressions = append(expressions, p.parseExpression(precedenceValueLowset))
	}

	if !p.peekTokenIs(EOF) {
		p.peekError(EOF)
	}

	return expressions
}

// ParseConditionalExpression tokenizes a ConditionalExpression
func (p *Parser) ParseConditionalExpression() *ConditionalExpression {
	stmt := &ConditionalExpression{Token: p.curToken}

	for p.curToken.Type != EOF {
		stmt.Expression = p.parseExpression(precedenceValueLowset)

		p.nextToken()
	}

	return stmt
}

// nestedLevel is an operand that is being read inside a NOT (not is its node) or a pair of
// parentheses (not is nil), and the precedence of the expression it is an operand of.
type nestedLevel struct {
	not        *PrefixExpression
	precedence int
}

// nestedLevelsOnStack is how many levels of NOT and parentheses in a row parseNested keeps on the
// call stack; a deeper run moves them to the heap.
const nestedLevelsOnStack = 16

// parseNested is parseExpression for an operand that starts with NOT or an opening parenthesis.
// The levels of a run of them, as in NOT (NOT (NOT (...))) or ((((...)))), are read with a loop
// and a stack of its own, not with a call per level, so the depth of the text does not grow the
// call stack (#406). Each level, as it closes, goes on with the operators that follow it at the
// precedence of the expression it belongs to, as the call of that level would.
func (p *Parser) parseNested(precedence int) Expression {
	var buf [nestedLevelsOnStack]nestedLevel

	levels := buf[:0]

	for p.nesting[p.curToken.Type] {
		if p.curToken.Type == NOT {
			levels = append(levels, nestedLevel{
				not:        &PrefixExpression{Token: p.curToken, Operator: string(p.curToken.Type)},
				precedence: precedence,
			})
			precedence = precedenceValueNOT
		} else {
			levels = append(levels, nestedLevel{precedence: precedence})
			precedence = precedenceValueLowset
		}

		p.nextToken()
	}

	exp := p.parseExpression(precedence)

	for _, level := range slices.Backward(levels) {
		if level.not != nil {
			level.not.Right = exp
			exp = level.not
		} else if !p.expectPeek(RPAREN) {
			exp = nil
		}

		exp = p.parseOperators(exp, level.precedence)
	}

	return exp
}

func (p *Parser) noPrefixParseFnError(t TokenType) {
	msg := fmt.Sprintf("no prefix parse function for %s found", t)
	p.errors = append(p.errors, msg)
}

func (p *Parser) parseExpression(precedence int) Expression {
	if p.nesting[p.curToken.Type] {
		return p.parseNested(precedence)
	}

	prefix, ok := p.prefixParseFns[p.curToken.Type]
	if !ok {
		p.noPrefixParseFnError(p.curToken.Type)

		return nil
	}

	return p.parseOperators(prefix(), precedence)
}

// parseOperators goes on reading, after the operand leftExp, the operators that bind tighter than
// precedence.
func (p *Parser) parseOperators(leftExp Expression, precedence int) Expression {
	for !p.peekTokenIs(EOF) && precedence < p.peekPrecedence() {
		infix := p.infixParseFns[p.peekToken.Type]
		if infix == nil {
			return leftExp
		}

		p.nextToken()

		leftExp = infix(leftExp)
	}

	return leftExp
}

func (p *Parser) parseInfixExpression(left Expression) Expression {
	expression := &InfixExpression{
		Token:    p.curToken,
		Operator: string(p.curToken.Type),
		Left:     left,
	}

	precedence := precedenceValueLowset
	if p, ok := precedences[p.curToken.Type]; ok {
		precedence = p
	}

	p.nextToken()
	expression.Right = p.parseExpression(precedence)

	return expression
}

func (p *Parser) parseCallExpression(function Expression) Expression {
	exp := &CallExpression{Token: p.curToken, Function: function}

	exp.Arguments = p.parseCallArguments()

	return exp
}

func (p *Parser) parseIndexExpression(left Expression) Expression {
	expression := &IndexExpression{Token: p.curToken, Left: left, Type: ObjectTypeList}

	p.nextToken()

	expression.Index = p.parseIdentifier()

	// DynamoDB takes only an integer literal as a list index: a placeholder, a name or a keyword
	// is a syntax error (#164), so the parse carries it and no expression is evaluated to find it.
	// CheckSyntax reports that error first, before any parse, so only the parser's unit tests reach
	// this branch.
	if expression.Token.Type == LBRACKET && p.curToken.Type != EOF {
		p.checkListIndex()
	}

	if expression.Token.Type == DOT {
		expression.Type = ObjectTypeMap
		return expression
	}

	if !p.expectPeek(RBRACKET) {
		return nil
	}

	return expression
}

func (p *Parser) parseBetweenExpression(left Expression) Expression {
	expression := &BetweenExpression{
		Token: p.curToken,
		Left:  left,
		Range: [2]Expression{},
	}

	// A bound is an operand, a path or a call too, not an expression with an operator: the AND
	// between the bounds ends the first one.
	p.nextToken()
	expression.Range[0] = p.parseExpression(precedenceValueOperators)

	if !p.expectPeek(AND) {
		return nil
	}

	p.nextToken()
	expression.Range[1] = p.parseExpression(precedenceValueOperators)

	return expression
}

func (p *Parser) parseInExpression(left Expression) Expression {
	p.nextToken()

	return &InExpression{
		Token: p.curToken,
		Left:  left,
		Range: p.parseCallArguments(),
	}
}

func (p *Parser) parseCallArguments() []Expression {
	args := []Expression{}

	if p.peekTokenIs(RPAREN) {
		p.nextToken()
		p.errors = append(p.errors, "a function call needs at least one operand")

		return nil
	}

	p.nextToken()
	args = append(args, p.parseExpression(precedenceValueLowset))

	for p.peekTokenIs(COMMA) {
		p.nextToken()
		p.nextToken()
		args = append(args, p.parseExpression(precedenceValueLowset))
	}

	if !p.expectPeek(RPAREN) {
		return nil
	}

	return args
}

// ParseUpdateExpression it tokenizes the update expression and returns an UpdateStatement
func (p *Parser) ParseUpdateExpression() *UpdateStatement {
	p.updateClauseHeaders = make(map[TokenType]bool)

	stmt := &UpdateStatement{Token: p.curToken}

	if p.curToken.Type == EOF {
		return stmt
	}

	stmt.Expression = p.parseExpression(precedenceValueLowset)

	if !p.peekTokenIs(EOF) {
		msg := fmt.Sprintf("unexpected token after update expression: %s", p.peekToken.Type)
		p.errors = append(p.errors, msg)
	}

	return stmt
}

func (p *Parser) parseUnsupportedExpression() Expression {
	msg := fmt.Sprintf("the %s expression is not supported yet", p.curToken.Type)
	p.errors = append(p.errors, msg)

	p.unsupported = true

	return nil
}

func (p *Parser) parseUpdateActionExpression() Expression {
	expression := &UpdateExpression{
		Token:       p.curToken,
		Expressions: p.parseActions(p.curToken),
	}

	return expression
}

func (p *Parser) parseAction(token Token) *ActionExpression {
	p.actionCount++

	action := &ActionExpression{
		Token: token,
		Left:  p.parseExpression(precedenceValueLowset),
	}

	if token.Type == SET && !p.expectPeek(EQ) {
		return nil
	}

	if token.Type != REMOVE {
		p.nextToken()

		action.Right = p.parseExpression(precedenceValueLowset)
	}

	return action
}

func (p *Parser) parseActions(token Token) []Expression {
	actions := []Expression{}

	if p.updateClauseHeaders == nil {
		p.updateClauseHeaders = make(map[TokenType]bool)
	}

	// A clause that repeats is parsed like any other, so that what it holds is read too: DynamoDB
	// reports the repetition when the clause ends, after the problems of the text up to there.
	repeated := p.updateClauseHeaders[token.Type]
	if repeated && p.duplicateClause == "" {
		p.errors = append(p.errors, fmt.Sprintf("duplicate update clause keyword: %s", token.Literal))
		p.duplicateClause = fmt.Sprintf("The %q section can only be used once in an update expression;",
			strings.ToUpper(token.Literal))
		p.duplicateActions = -1
	}

	p.updateClauseHeaders[token.Type] = true

	if p.peekTokenIs(EOF) {
		p.endClause(repeated)

		return actions
	}

	p.nextToken()

	actions = append(actions, p.parseAction(token))
	updateTokens := []TokenType{SET, ADD, REMOVE, DELETE}

	for p.peekTokenIs(COMMA) || p.tokenIsOneOf(updateTokens) {
		if p.peekTokenIs(COMMA) {
			p.nextToken()
			p.nextToken()

			actions = append(actions, p.parseAction(token))

			continue
		}

		p.endClause(repeated)

		p.nextToken()

		otherUpdate := p.parseUpdateActionExpression()
		if updateExpression, ok := otherUpdate.(*UpdateExpression); ok {
			actions = append(actions, updateExpression.Expressions...)
		}
	}

	p.endClause(repeated)

	if !p.expectPeek(EOF) {
		return nil
	}

	return actions
}

// helpers

func (p *Parser) peekTokenIs(t TokenType) bool {
	return p.peekToken.Type == t
}

func (p *Parser) tokenIsOneOf(ts []TokenType) bool {
	return slices.ContainsFunc(ts, p.peekTokenIs)
}

func (p *Parser) expectPeek(t TokenType) bool {
	if !p.peekTokenIs(t) {
		p.peekError(t)

		return false
	}

	p.nextToken()

	return true
}

func (p *Parser) peekError(t TokenType) {
	msg := fmt.Sprintf("expected next token to be %s, got %s instead",
		t, p.peekToken.Type)
	p.errors = append(p.errors, msg)
}

func (p *Parser) registerPrefix(tokenType TokenType, fn prefixParseFn) {
	p.prefixParseFns[tokenType] = fn
}

func (p *Parser) registerInfix(tokenType TokenType, fn infixParseFn) {
	p.infixParseFns[tokenType] = fn
}

func (p *Parser) peekPrecedence() int {
	if p, ok := precedences[p.peekToken.Type]; ok {
		return p
	}

	return precedenceValueLowset
}
