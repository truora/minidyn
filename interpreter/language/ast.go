package language

// Node the AST node type
type Node interface {
	TokenLiteral() string
	String() string
}

// Statement represents the node type statement
type Statement interface {
	Node
	statementNode()
}

// Expression represents the node type expression
type Expression interface {
	Node
	expressionNode()
}

// Identifier identifier expression node
type Identifier struct {
	Token Token // the token.IDENT token
	Value string
}

func (i *Identifier) expressionNode() {
	_ = 1 // HACK for passing coverage
}

// TokenLiteral returns the literal token of the node
func (i *Identifier) TokenLiteral() string { return i.Token.Literal }

func (i *Identifier) String() string { return i.Value }

// ConditionalExpression is the conditional expression root node
type ConditionalExpression struct {
	Token      Token // the return token
	Expression Expression
}

func (ce *ConditionalExpression) statementNode() {
	_ = 1 // HACK for passing coverage
}

// TokenLiteral returns the literal token of the node
func (ce *ConditionalExpression) TokenLiteral() string { return ce.Token.Literal }

func (ce *ConditionalExpression) String() string { return render(ce) }

// PrefixExpression prefix operator expression
type PrefixExpression struct {
	Token    Token // The prefix token, e.g. NOT
	Operator string
	Right    Expression
}

func (pe *PrefixExpression) expressionNode() {
	_ = 1 // HACK for passing coverage
}

// TokenLiteral returns the literal token of the node
func (pe *PrefixExpression) TokenLiteral() string {
	return pe.Token.Literal
}

func (pe *PrefixExpression) String() string { return render(pe) }

// InfixExpression infix operator expression
type InfixExpression struct {
	Token    Token // The operator token, e.g. =
	Left     Expression
	Operator string
	Right    Expression
}

func (oe *InfixExpression) expressionNode() {
	_ = 1 // HACK for passing coverage
}

// TokenLiteral returns the literal token of the node
func (oe *InfixExpression) TokenLiteral() string {
	return oe.Token.Literal
}

func (oe *InfixExpression) String() string { return render(oe) }

// CallExpression function call expression
type CallExpression struct {
	Token    Token // The '(' token
	Function Expression
	// Identifier or FunctionLiteral
	Arguments []Expression
}

func (ce *CallExpression) expressionNode() {
	_ = 1 // HACK for passing coverage
}

// TokenLiteral returns the literal token of the node
func (ce *CallExpression) TokenLiteral() string {
	return ce.Token.Literal
}

func (ce *CallExpression) String() string { return render(ce) }

// IndexExpression access list index expression
type IndexExpression struct {
	Token Token // The [ token
	Left  Expression
	Index Expression
	Type  ObjectType
}

func (ie *IndexExpression) expressionNode() {
	_ = 1 // HACK for passing coverage
}

// TokenLiteral returns Token Literal from IndexExpression
func (ie *IndexExpression) TokenLiteral() string { return ie.Token.Literal }

func (ie *IndexExpression) String() string { return render(ie) }

// BetweenExpression function between expression
type BetweenExpression struct {
	Token Token // The 'BETWEEN' token
	Left  Expression
	// Identifiers
	Range [2]Expression
}

func (ce *BetweenExpression) expressionNode() {
	_ = 1 // HACK for passing coverage
}

// TokenLiteral returns the literal token of the node
func (ce *BetweenExpression) TokenLiteral() string {
	return ce.Token.Literal
}

func (ce *BetweenExpression) String() string { return render(ce) }

// UpdateStatement is the update expression root node
type UpdateStatement struct {
	Token      Token // the action token
	Expression Expression
}

func (us *UpdateStatement) statementNode() {
	_ = 1 // HACK for passing coverage
}

// TokenLiteral returns the literal token of the node
func (us *UpdateStatement) TokenLiteral() string { return us.Token.Literal }

func (us *UpdateStatement) String() string { return render(us) }

// UpdateExpression is the update expression
type UpdateExpression struct {
	Token       Token // set
	Expressions []Expression
}

func (ue *UpdateExpression) expressionNode() {
	_ = 1 // HACK for passing coverage
}

// TokenLiteral returns the literal token of the node
func (ue *UpdateExpression) TokenLiteral() string { return ue.Token.Literal }

func (ue *UpdateExpression) String() string { return render(ue) }

// ActionExpression is the action expression of an update expression
type ActionExpression struct {
	Token Token // ADD REMOVE DELETE
	Left  Expression
	Right Expression
}

func (st *ActionExpression) expressionNode() {
	_ = 1 // HACK for passing coverage
}

// TokenLiteral returns the literal token of the node
func (st *ActionExpression) TokenLiteral() string { return st.Token.Literal }

func (st *ActionExpression) String() string { return render(st) }

// InExpression function in expression
type InExpression struct {
	Token Token // The 'IN' token
	Left  Expression
	// Identifiers
	Range []Expression
}

func (ine *InExpression) expressionNode() {
	_ = 1 // HACK for passing coverage
}

// TokenLiteral returns the literal token of the node
func (ine *InExpression) TokenLiteral() string { return ine.Token.Literal }

func (ine *InExpression) String() string { return render(ine) }
