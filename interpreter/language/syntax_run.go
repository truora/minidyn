package language

// The grammar of a condition nests (a group, NOT, the argument of a call), and a text of 4 KB
// nests 2000 levels. The checker reads it with a stack of frames of its own, one for each rule
// that is open, and not with a call per rule, which needs about seven calls per parenthesis and
// overflows the stack of the JavaScript host under TinyGo's wasm target (#406). A frame is a rule
// of the grammar and the point of it that the checker has reached; the rule that ends gives its
// result in the ret fields of the checker, and the rule that called it goes on from there.
//
// An error ends the check, as the first error of the text is the only one reported (every write of
// detail is guarded by failed), so a frame never has to finish what it was doing after one.

// synFn is a rule of the grammar.
type synFn uint8

const (
	// fnOr is the conditions joined by OR.
	fnOr synFn = iota
	// fnAnd is the conditions joined by AND.
	fnAnd
	// fnNot is a NOT before a condition.
	fnNot
	// fnComparison is an operand or group that may be followed by a comparison.
	fnComparison
	// fnGroup is an operand, or a parenthesized condition.
	fnGroup
	// fnOperand is a path, a value, a call or a parenthesized operand.
	fnOperand
	// fnOperandList is the operands of a call or of an IN, up to the closing parenthesis.
	fnOperandList
	// fnSetValue is the right side of a SET action.
	fnSetValue
	// fnSetOperand is an operand of the right side of a SET action.
	fnSetOperand
)

// synOp is what the checker does after a step of the frame on top.
type synOp uint8

const (
	// opStay runs the frame again, which has changed its rule or its point.
	opStay synOp = iota
	// opCall opens a frame for the rule that the step returns.
	opCall
	// opReturn closes the frame, whose result is in the ret fields.
	opReturn
)

// synFrame is a rule that is being read and the point of it that was reached: st is 0 when it
// starts and after that the number of the call that it is waiting for.
type synFrame struct {
	fn synFn
	st uint8
	// flag is the value of redundantInCall outside the call of an operand that is a call, and
	// allowSum for a SET operand.
	flag bool
	// sum is whether the group of a SET operand holds a sum.
	sum bool
	// open is the token of the opening parenthesis of a group.
	open int
}

// synFramesOnStack is how many rules deep the checker keeps its frames on the call stack: enough
// for the usual condition. A deeper text moves them to the heap.
const synFramesOnStack = 32

// run reads the rule fn at the current token, and returns the kind of what it read. The check
// is over, and the result is not meaningful, when failed.
func (c *syntaxChecker) run(fn synFn) operandKind {
	var buf [synFramesOnStack]synFrame

	frames := append(buf[:0], synFrame{fn: fn})

	for len(frames) > 0 && !c.failed() {
		callee, op := c.step(&frames[len(frames)-1])

		switch op {
		case opCall:
			frames = append(frames, synFrame{fn: callee})
		case opReturn:
			frames = frames[:len(frames)-1]
		}
	}

	return c.ret
}

// step runs the frame on top until it calls another rule or returns.
func (c *syntaxChecker) step(f *synFrame) (synFn, synOp) {
	switch f.fn {
	case fnOr:
		return c.stepChain(f, "OR", fnAnd)
	case fnAnd:
		return c.stepChain(f, "AND", fnNot)
	case fnNot:
		return c.stepNot(f)
	case fnComparison:
		return c.stepComparison(f)
	case fnGroup:
		return c.stepGroup(f)
	case fnOperand:
		return c.stepOperand(f)
	case fnOperandList:
		return c.stepOperandList(f)
	case fnSetValue:
		return c.stepSetValue(f)
	}

	return c.stepSetOperand(f)
}

// stepChain reads operands separated by the keyword, each of which must be a condition.
func (c *syntaxChecker) stepChain(f *synFrame, keyword string, operand synFn) (synFn, synOp) {
	if f.st == 0 {
		f.st = 1

		return operand, opCall
	}

	kind := c.ret

	if f.st == 2 {
		if !c.requireBool(kind) {
			return 0, opReturn
		}

		kind = operandBool
	}

	if !c.curIsKeyword(keyword) {
		c.ret = kind

		return 0, opReturn
	}

	if !c.requireBool(kind) {
		return 0, opReturn
	}

	c.next()

	f.st = 2

	return operand, opCall
}

// stepNot reads NOT and a condition, or the comparison when there is no NOT.
func (c *syntaxChecker) stepNot(f *synFrame) (synFn, synOp) {
	if f.st == 0 {
		if !c.curIsKeyword("NOT") {
			f.fn = fnComparison

			return 0, opStay
		}

		c.next()

		f.st = 1

		return fnNot, opCall
	}

	if !c.requireBool(c.ret) {
		return 0, opReturn
	}

	c.ret = operandBool

	return 0, opReturn
}

// stepComparison reads an operand, or a group of conditions, that may be followed by a comparison
// operator, BETWEEN or IN. A bare operand is returned as one: whether it is a condition depends
// on what follows it, which the caller knows.
func (c *syntaxChecker) stepComparison(f *synFrame) (synFn, synOp) {
	switch f.st {
	case 0:
		f.st = 1

		return fnGroup, opCall
	case 1:
		return c.stepComparisonOperator(f)
	case 3:
		// After the first bound of BETWEEN.
		if !c.curIsKeyword("AND") {
			c.fail()

			return 0, opReturn
		}

		c.next()

		f.st = 2

		return fnOperand, opCall
	}

	// After the operand of a comparison, the second bound or the list of an IN.
	c.ret = operandBool

	return 0, opReturn
}

// stepComparisonOperator reads what follows the left side of a comparison: the operator and the
// operands that go with it. A group of conditions cannot be compared.
func (c *syntaxChecker) stepComparisonOperator(f *synFrame) (synFn, synOp) {
	left := c.ret
	t := c.cur()
	isOperator := t.kind == synSymbol && comparisonOperators[t.text]
	isBetween, isIn := c.curIsKeyword("BETWEEN"), c.curIsKeyword("IN")

	if c.redundantOperand {
		c.redundantOperand = false

		if isOperator || isBetween || isIn {
			c.redundant()

			return 0, opReturn
		}
	}

	switch {
	case !isOperator && !isBetween && !isIn:
		return 0, opReturn
	case left == operandBool:
		c.fail()

		return 0, opReturn
	}

	c.next()

	switch {
	case isOperator:
		f.st = 2
	case isBetween:
		f.st = 3
	case !c.expectSymbol("("):
		return 0, opReturn
	default:
		f.st = 2

		return fnOperandList, opCall
	}

	return fnOperand, opCall
}

// stepGroup reads an operand, or a parenthesized condition: the opening parenthesis of a
// condition is the one that is not followed by an operand and its closing parenthesis.
func (c *syntaxChecker) stepGroup(f *synFrame) (synFn, synOp) {
	if f.st == 0 {
		if !c.curIsSymbol("(") {
			f.fn = fnOperand

			return 0, opStay
		}

		f.open = c.pos

		c.next()

		f.st = 1

		return fnOr, opCall
	}

	kind := c.ret

	if c.closeGroup(f.open) && !c.failed() {
		if kind != operandValue {
			c.redundant()
		} else {
			c.redundantOperand = true
		}
	}

	c.ret = kind

	return 0, opReturn
}

// stepOperand reads a path, a value placeholder, a function call or a parenthesized operand.
func (c *syntaxChecker) stepOperand(f *synFrame) (synFn, synOp) {
	switch f.st {
	case 0:
		return c.startOperand(f)
	case 1:
		// The operand of a parenthesized operand was read.
		c.closeOperandGroup(f.open)

		c.ret = operandValue

		return 0, opReturn
	}

	// The operands of a call were read.
	c.callDepth--

	if c.redundantInCall && !c.failed() {
		c.detail = RedundantParentheses
	}

	c.redundantInCall = f.flag
	c.ret = operandCall

	return 0, opReturn
}

// startOperand reads the first token of an operand.
func (c *syntaxChecker) startOperand(f *synFrame) (synFn, synOp) {
	t := c.cur()

	switch {
	case t.kind == synValue:
		c.next()

		c.ret = operandValue

		return 0, opReturn
	case c.curIsSymbol("("):
		f.open = c.pos

		c.next()

		f.st = 1

		return fnOperand, opCall
	case t.kind == synWord && c.toks[c.pos+1].kind == synSymbol && c.toks[c.pos+1].text == "(":
		c.next()
		c.next()

		if c.curIsSymbol(")") {
			c.fail()

			return 0, opReturn
		}

		f.flag = c.redundantInCall
		c.redundantInCall = false
		c.callDepth++

		f.st = 2

		return fnOperandList, opCall
	}

	c.path()

	c.ret = operandValue

	return 0, opReturn
}

// stepOperandList reads operands separated by commas up to the closing parenthesis.
func (c *syntaxChecker) stepOperandList(f *synFrame) (synFn, synOp) {
	if f.st == 1 {
		// An operand was read: a comma goes on with the next one.
		if !c.curIsSymbol(",") {
			c.expectSymbol(")")

			return 0, opReturn
		}

		c.next()
	}

	f.st = 1

	return fnOperand, opCall
}

// stepSetValue reads an operand, or the sum or difference of two, the right side of a SET action.
// A parenthesized sum is the whole value, as in Local: no operator follows it, and a sum is not
// an operand after an operator.
func (c *syntaxChecker) stepSetValue(f *synFrame) (synFn, synOp) {
	if f.st == 0 {
		f.st = 1
		c.allowSum = true

		return fnSetOperand, opCall
	}

	if f.st == 2 || !c.curIsSymbol("+") && !c.curIsSymbol("-") {
		return 0, opReturn
	}

	if c.retSum {
		c.fail()

		return 0, opReturn
	}

	c.next()

	f.st = 2
	c.allowSum = false

	return fnSetOperand, opCall
}

// stepSetOperand is an operand, where a parenthesized operand may hold a sum when the checker
// allows it. It reports in retSum whether it read such a sum.
func (c *syntaxChecker) stepSetOperand(f *synFrame) (synFn, synOp) {
	switch f.st {
	case 0:
		f.flag = c.allowSum

		if !c.curIsSymbol("(") {
			f.st = 3

			return fnOperand, opCall
		}

		f.open = c.pos

		c.next()

		f.st = 1

		return fnSetOperand, opCall
	case 1:
		f.sum = c.retSum

		if c.curIsSymbol("+") || c.curIsSymbol("-") {
			return c.stepSetSum(f)
		}
	case 3:
		// The operand is not a group.
		c.retSum = false

		return 0, opReturn
	}

	c.closeOperandGroup(f.open)

	c.retSum = f.sum

	return 0, opReturn
}

// stepSetSum reads the second operand of the sum in a group, when the group may hold one.
func (c *syntaxChecker) stepSetSum(f *synFrame) (synFn, synOp) {
	if !f.flag || f.sum {
		c.fail()

		c.retSum = false

		return 0, opReturn
	}

	f.sum = true

	c.next()

	f.st = 2
	c.allowSum = false

	return fnSetOperand, opCall
}
