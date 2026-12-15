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

	// clauseHeaders are the SET, ADD, REMOVE and DELETE clause headers of the current
	// ParseUpdateExpression, one bit each (clauseBit): each keyword at most once, per DynamoDB.
	clauseHeaders uint8

	// update says which grammar the parser reads: an update expression, or a condition, a key
	// condition, a filter or a projection. The grammar is in nests, prefixFn and infixKindOf.
	update bool

	// parseClause reads an update clause: parseUpdateActionExpression, set by NewUpdateParser. It
	// is a field and not a direct call so that the call stays opaque to the compiler: a static
	// call would make openOperand recursive with parseExpression, which would then move its frame
	// buffer to the heap on every parse.
	parseClause prefixParseFn
}

// prefixParseFn reads an operand that starts with the current token.
type prefixParseFn func(*Parser) Expression

// nests tells whether tokenType starts an operand made of another one: an opening parenthesis,
// and NOT outside an update. Such a token has no prefix function; parseExpression reads it with
// the others.
func (p *Parser) nests(tokenType TokenType) bool {
	return tokenType == LPAREN || (tokenType == NOT && !p.update)
}

// prefixFn is the function that reads an operand starting with tokenType, if any: an identifier,
// and in an update the clause keywords.
func (p *Parser) prefixFn(tokenType TokenType) (prefixParseFn, bool) {
	switch {
	case tokenType == IDENT:
		return (*Parser).parseIdentifier, true
	case p.update && clauseBit(tokenType) != 0:
		return p.parseClause, true
	default:
		return nil, false
	}
}

// infixKindOf says how a token that continues an operand is read. The operators are read by
// parseExpression itself, without a call per level of nesting (#406), so a kind is a case of its
// loop and not a function.
func (p *Parser) infixKindOf(tokenType TokenType) infixKind {
	switch tokenType {
	case LBRACKET, DOT:
		return infixIndex
	case LPAREN:
		return infixCall
	}

	if p.update {
		if tokenType == PLUS || tokenType == MINUS {
			return infixOperator
		}

		return infixNone
	}

	switch tokenType {
	case EQ, NotEQ, LT, GT, LTE, GTE, AND, OR:
		return infixOperator
	case BETWEEN:
		return infixBetween
	case IN:
		return infixIn
	default:
		return infixNone
	}
}

// clauseBit is the bit of an update clause keyword in Parser.clauseHeaders.
func clauseBit(tokenType TokenType) uint8 {
	switch tokenType {
	case SET:
		return 1
	case ADD:
		return 2
	case REMOVE:
		return 4
	case DELETE:
		return 8
	default:
		return 0
	}
}

// infixKind is how a token that continues an operand is read. The zero value is a token that
// does not continue one.
type infixKind uint8

const (
	// infixNone is a token with no infix reading.
	infixNone infixKind = iota
	// infixOperator is a binary operator, whose right side is an operand.
	infixOperator
	// infixCall is the opening parenthesis of a function call.
	infixCall
	// infixIndex is a list index or a map key of a path.
	infixIndex
	// infixBetween is BETWEEN.
	infixBetween
	// infixIn is IN.
	infixIn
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

	// Read two tokens, so curToken and peekToken are both set
	p.nextToken()
	p.nextToken()

	return p
}

// NewUpdateParser creates a new parser for update expressions
func NewUpdateParser(l *Lexer) *Parser {
	p := &Parser{
		l:           l,
		errors:      []string{},
		update:      true,
		parseClause: (*Parser).parseUpdateActionExpression,
	}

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

func (p *Parser) noPrefixParseFnError(t TokenType) {
	msg := fmt.Sprintf("no prefix parse function for %s found", t)
	p.errors = append(p.errors, msg)
}

// parseFrame is an operand that is being read and waits for another one inside it: node is the
// operator whose right side is read (an *InfixExpression), the NOT (a *PrefixExpression), the
// call (a *CallExpression), the IN (an *InExpression) or the BETWEEN (a *BetweenExpression) that
// owns it, or nil for a pair of parentheses. outer is the precedence of the loop of operators
// the node was found in, which goes on when the frame closes, as it would when the call that
// read the node returned.
type parseFrame struct {
	node  Expression
	args  []Expression
	outer int
	// stage is the bound of a BETWEEN that is being read.
	stage uint8
}

// parsePhase is what parseExpression does next.
type parsePhase uint8

const (
	// phaseOpen reads the start of an operand.
	phaseOpen parsePhase = iota
	// phaseOperators reads the operators that follow the operand in exp.
	phaseOperators
	// phaseClose gives exp, an operand that is complete, to the frame that waits for it.
	phaseClose
)

// parseRun is the state of a parseExpression, besides the frames that wait: the operand just read
// (exp), the precedence it is read at and what to do next. The frames go in and out of the
// methods that change them as values, not in the state: a slice kept in a pointer is moved to the
// heap with its array, and these live on the call stack.
type parseRun struct {
	exp   Expression
	prec  int
	phase parsePhase
}

// parseFramesOnStack is how many levels of nesting parseExpression keeps on the call stack; a
// deeper expression moves its frames to the heap.
const parseFramesOnStack = 16

// parseExpression reads an expression whose operators bind tighter than precedence. An operand
// made of another one (the right side of an operator, NOT, parentheses, the arguments of a
// call, the bounds of BETWEEN) is read with a loop and a stack of frames of its own, not with a
// call per level, so the depth of the text does not grow the call stack (#406).
func (p *Parser) parseExpression(precedence int) Expression {
	var buf [parseFramesOnStack]parseFrame

	run := parseRun{prec: precedence}
	frames := buf[:0]

	for {
		switch run.phase {
		case phaseOpen:
			frames = p.openOperand(&run, frames)
		case phaseOperators:
			frames = p.readOperators(&run, frames)
		default:
			if len(frames) == 0 {
				return run.exp
			}

			frames = p.closeFrame(&run, frames)
		}
	}
}

// openOperand reads the start of an operand at run.prec: a NOT or an opening parenthesis opens
// a frame and waits for the operand inside, anything else is a prefix.
func (p *Parser) openOperand(run *parseRun, frames []parseFrame) []parseFrame {
	tokenType := p.curToken.Type

	if p.nests(tokenType) {
		frame := parseFrame{outer: run.prec}
		run.prec = precedenceValueLowset

		if tokenType == NOT {
			frame.node = &PrefixExpression{Token: p.curToken, Operator: string(tokenType)}
			run.prec = precedenceValueNOT
		}

		p.nextToken()

		return append(frames, frame)
	}

	prefix, ok := p.prefixFn(tokenType)
	if !ok {
		p.noPrefixParseFnError(tokenType)

		run.exp, run.phase = nil, phaseClose

		return frames
	}

	run.exp, run.phase = prefix(p), phaseOperators

	return frames
}

// readOperators goes on, after the operand in run.exp, with the operators that bind tighter than
// run.prec. An operator whose right side is another operand opens a frame for it.
func (p *Parser) readOperators(run *parseRun, frames []parseFrame) []parseFrame {
	if p.peekTokenIs(EOF) || run.prec >= p.peekPrecedence() {
		run.phase = phaseClose

		return frames
	}

	kind := p.infixKindOf(p.peekToken.Type)
	if kind == infixNone {
		run.phase = phaseClose

		return frames
	}

	p.nextToken()

	switch kind {
	case infixIndex:
		run.exp = p.parseIndexExpression(run.exp)
	case infixOperator:
		return p.openInfix(run, frames)
	case infixCall:
		return p.openArguments(run, frames, &CallExpression{Token: p.curToken, Function: run.exp})
	case infixBetween:
		return p.openBetween(run, frames)
	case infixIn:
		p.nextToken()

		return p.openArguments(run, frames, &InExpression{Token: p.curToken, Left: run.exp})
	}

	return frames
}

// openInfix starts the right side of the operator at the current token.
func (p *Parser) openInfix(run *parseRun, frames []parseFrame) []parseFrame {
	node := &InfixExpression{
		Token:    p.curToken,
		Operator: string(p.curToken.Type),
		Left:     run.exp,
	}

	precedence := precedenceValueLowset
	if found, ok := precedences[p.curToken.Type]; ok {
		precedence = found
	}

	p.nextToken()

	frames = append(frames, parseFrame{node: node, outer: run.prec})
	run.prec, run.phase = precedence, phaseOpen

	return frames
}

// openBetween starts the first bound of the BETWEEN at the current token. A bound is an operand,
// a path or a call too, not an expression with an operator: the AND between the bounds ends the
// first one.
func (p *Parser) openBetween(run *parseRun, frames []parseFrame) []parseFrame {
	node := &BetweenExpression{
		Token: p.curToken,
		Left:  run.exp,
		Range: [2]Expression{},
	}

	p.nextToken()

	frames = append(frames, parseFrame{node: node, outer: run.prec})
	run.prec, run.phase = precedenceValueOperators, phaseOpen

	return frames
}

// openArguments starts the first argument of a call or an IN, node, whose opening parenthesis is
// the current token.
func (p *Parser) openArguments(run *parseRun, frames []parseFrame, node Expression) []parseFrame {
	if p.peekTokenIs(RPAREN) {
		p.nextToken()
		p.errors = append(p.errors, "a function call needs at least one operand")

		p.setArguments(node, nil)

		run.exp = node

		return frames
	}

	p.nextToken()

	frames = append(frames, parseFrame{node: node, outer: run.prec, args: []Expression{}})
	run.prec, run.phase = precedenceValueLowset, phaseOpen

	return frames
}

// setArguments gives the arguments to the call or the values to the IN. The token of an IN is the
// one where its arguments ended, as the parser has always built it.
func (p *Parser) setArguments(node Expression, args []Expression) {
	switch n := node.(type) {
	case *CallExpression:
		n.Arguments = args
	case *InExpression:
		n.Token = p.curToken
		n.Range = args
	}
}

// closeFrame gives the operand in run.exp, which is complete, to the innermost frame.
func (p *Parser) closeFrame(run *parseRun, frames []parseFrame) []parseFrame {
	frame := &frames[len(frames)-1]

	switch node := frame.node.(type) {
	case *InfixExpression:
		node.Right = run.exp
		run.exp = node
	case *PrefixExpression:
		node.Right = run.exp
		run.exp = node
	case *BetweenExpression:
		if !p.closeBound(run, frame, node) {
			return frames
		}
	case nil:
		if !p.expectPeek(RPAREN) {
			run.exp = nil
		}
	default:
		if !p.closeArgument(run, frame) {
			return frames
		}
	}

	run.prec, run.phase = frame.outer, phaseOperators

	return frames[:len(frames)-1]
}

// closeBound takes the bound of the BETWEEN in run.exp, and reports whether the BETWEEN is
// complete: after the first bound it reads the AND and opens the second.
func (p *Parser) closeBound(run *parseRun, frame *parseFrame, node *BetweenExpression) bool {
	node.Range[frame.stage] = run.exp

	if frame.stage == 1 {
		run.exp = node

		return true
	}

	if !p.expectPeek(AND) {
		run.exp = nil

		return true
	}

	p.nextToken()

	frame.stage = 1
	run.prec, run.phase = precedenceValueOperators, phaseOpen

	return false
}

// closeArgument takes the argument of a call or an IN in run.exp, and reports whether its list
// is complete: after an argument a comma opens the next one, and a closing parenthesis ends it.
func (p *Parser) closeArgument(run *parseRun, frame *parseFrame) bool {
	frame.args = append(frame.args, run.exp)

	if p.peekTokenIs(COMMA) {
		p.nextToken()
		p.nextToken()

		run.prec, run.phase = precedenceValueLowset, phaseOpen

		return false
	}

	args := frame.args
	if !p.expectPeek(RPAREN) {
		args = nil
	}

	p.setArguments(frame.node, args)

	run.exp = frame.node

	return true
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

// ParseUpdateExpression it tokenizes the update expression and returns an UpdateStatement
func (p *Parser) ParseUpdateExpression() *UpdateStatement {
	p.clauseHeaders = 0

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

// clauseLevel is an update clause (SET, REMOVE, ADD or DELETE) whose actions are being read, and
// that is followed by another clause, which the text nests in it.
type clauseLevel struct {
	token    Token
	repeated bool
	actions  []Expression
}

// clauseLevelsOnStack is how many clauses of an update parseUpdateActionExpression keeps on the
// call stack: the four there can be without a repeated one. More move to the heap.
const clauseLevelsOnStack = 4

// parseUpdateActionExpression reads the clause at the current token, and the clauses that follow
// it, each of which ends the one before it. They are read with a loop and a stack of their own,
// not with a call per clause, so a text that repeats clauses (which is a syntax error that is
// only reported once the whole text is read) does not grow the call stack (#406).
func (p *Parser) parseUpdateActionExpression() Expression {
	var buf [clauseLevelsOnStack]clauseLevel

	run := p.openClause(p.curToken, buf[:0])

	for len(run.levels) > 0 {
		if !run.opened {
			// The clause that just ended is nested in the one before it, which gets its actions.
			parent := &run.levels[len(run.levels)-1]
			parent.actions = append(parent.actions, run.actions...)
		}

		run = p.readClauseActions(run.levels)
	}

	return &UpdateExpression{Token: p.curToken, Expressions: run.actions}
}

// clauseRun is where the reading of the clauses of an update is: the clauses that are open, and
// what the last step gave: the actions of a clause that ended, or the fact that it opened one. It
// goes in and out of the steps as a value, because a slice kept in a pointer is moved to the heap
// with its array, and the levels live on the call stack.
type clauseRun struct {
	levels  []clauseLevel
	actions []Expression
	opened  bool
}

// readClauseActions reads what follows the actions read so far of the innermost clause: more
// actions, which it reads, the end of the clause, which it closes, and a clause that is nested in
// it, which it opens.
func (p *Parser) readClauseActions(levels []clauseLevel) clauseRun {
	level := &levels[len(levels)-1]
	updateTokens := []TokenType{SET, ADD, REMOVE, DELETE}

	for p.peekTokenIs(COMMA) || p.tokenIsOneOf(updateTokens) {
		if p.peekTokenIs(COMMA) {
			p.nextToken()
			p.nextToken()

			level.actions = append(level.actions, p.parseAction(level.token))

			continue
		}

		p.endClause(level.repeated)

		p.nextToken()

		return p.openClause(p.curToken, levels)
	}

	p.endClause(level.repeated)

	actions := level.actions
	if !p.expectPeek(EOF) {
		actions = nil
	}

	return clauseRun{levels: levels[:len(levels)-1], actions: actions}
}

// openClause starts the clause that begins with token, which is the current one: it notes that it
// has been seen and, when it has actions, reads the first and puts the clause on levels. A clause
// with none is complete, and its actions are the result.
func (p *Parser) openClause(token Token, levels []clauseLevel) clauseRun {
	// A clause that repeats is parsed like any other, so that what it holds is read too: DynamoDB
	// reports the repetition when the clause ends, after the problems of the text up to there.
	bit := clauseBit(token.Type)

	repeated := p.clauseHeaders&bit != 0
	if repeated && p.duplicateClause == "" {
		p.errors = append(p.errors, fmt.Sprintf("duplicate update clause keyword: %s", token.Literal))
		p.duplicateClause = fmt.Sprintf("The %q section can only be used once in an update expression;",
			strings.ToUpper(token.Literal))
		p.duplicateActions = -1
	}

	p.clauseHeaders |= bit

	if p.peekTokenIs(EOF) {
		p.endClause(repeated)

		return clauseRun{levels: levels, actions: []Expression{}}
	}

	p.nextToken()

	actions := []Expression{p.parseAction(token)}

	return clauseRun{levels: append(levels, clauseLevel{token: token, repeated: repeated, actions: actions}), opened: true}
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

func (p *Parser) peekPrecedence() int {
	if p, ok := precedences[p.peekToken.Type]; ok {
		return p
	}

	return precedenceValueLowset
}
