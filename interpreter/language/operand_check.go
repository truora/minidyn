package language

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/truora/minidyn/types"
)

// OperandMessageError is a problem of an operand that DynamoDB reports before it reads an item,
// worded as DynamoDB words it (without the "Invalid <X>Expression: " prefix, which depends on the
// expression): an operand of the wrong type, or one that must be a document path and is not.
type OperandMessageError struct {
	Message string
}

func (e *OperandMessageError) Error() string { return e.Message }

// UndeclaredPlaceholderError is a #name or :value the request does not declare, found by the walk of
// the operands in the place DynamoDB reads it.
type UndeclaredPlaceholderError struct {
	Name string
}

func (e *UndeclaredPlaceholderError) Error() string {
	return "placeholder not declared: " + e.Name
}

// OperandChecker is what a request declares, for CheckConditionOperands and CheckUpdateOperands.
type OperandChecker struct {
	// Names are the expression attribute names of the request, which the walk checks only when
	// CheckNames is set.
	Names      map[string]string
	CheckNames bool
	// Values are the expression attribute values of the request. A :value that is not one of
	// them ends the walk, and the type of one that is is known before any item is read.
	Values map[string]*types.Item
}

// CheckConditionOperands returns the first problem DynamoDB finds in the operands of a condition
// (a ConditionExpression, a FilterExpression or a KeyConditionExpression) without reading an item,
// or nil. Local walks the text once, from left to right, a call after its operands, and stops at
// the first of:
//
//   - a #name or :value the request does not declare (an UndeclaredPlaceholderError);
//   - a call of a built-in function with the wrong number of operands;
//   - an operand that must be a document path and is a value or the result of a function;
//   - an operand of a type the function or operator does not take, when it is known: the value of
//     a placeholder, or the number size returns.
//
// After the walk it counts the operators: more than MaxOperators (300) is an error, and an IN with
// more than MaxInOperands (100) operands is one as soon as the walk has passed its operands, so an
// operand problem before it wins and one after it does not. Local reports the operator count as 301
// however many there are. The core reports it before an unused name or value.
//
// The static walk (StaticError) comes before it, and the syntax before that.
func CheckConditionOperands(e Expression, chk OperandChecker) error {
	// The operators are counted by the walk of the operands, which runs once per item of a scan:
	// a second walk to count them would cost as much again.
	w := operandWalker{chk: chk}
	operators := 0

	err := walkPostOrder(e, func(n Expression) error {
		switch n.(type) {
		case *InfixExpression, *PrefixExpression, *BetweenExpression, *InExpression, *CallExpression:
			operators++
		}

		return w.finish(n)
	})
	if err != nil {
		return err
	}

	return operatorCountError(operators)
}

type operandWalker struct {
	chk OperandChecker
}

// CheckUpdateOperands is CheckConditionOperands for an update expression, with its + and - and
// functions counted action by action, last to first, against the same 300. Local checks the
// actions of an update from the last to the first, each one from left to right: an undefined
// value, a call with the wrong number of operands, a document path that is not one, and an operand
// of a type that ADD, DELETE, +, - or list_append do not take, whichever the action is, and an
// undeclared #name of an operand is one more of those problems, found where it stands (#407). The
// #names of the targets are CheckUpdateTargets', which comes first. When the problem is an undeclared
// #name or :value, the one reported is the first of the operands, as on real DynamoDB (#473); Local
// reports the last.
func CheckUpdateOperands(stmt *UpdateStatement, chk OperandChecker) error {
	if stmt == nil {
		return nil
	}

	w := operandWalker{chk: chk}
	operators := 0

	err := w.updateActions(stmt.Expression, &operators)
	if err == nil {
		return nil // before errors.As, whose target is allocated
	}

	var undeclared *UndeclaredPlaceholderError
	if errors.As(err, &undeclared) {
		return w.firstUndeclared(stmt)
	}

	return err
}

// firstUndeclared is the error of the first #name or :value in the operands of an update that the
// request does not declare.
func (w operandWalker) firstUndeclared(stmt *UpdateStatement) error {
	for _, action := range appendActions(nil, stmt.Expression) {
		err := walkPostOrder(action.Right, func(e Expression) error {
			if id, ok := e.(*Identifier); ok {
				return w.placeholder(id.Value)
			}

			return nil
		})
		if err != nil {
			return err
		}
	}

	return nil
}

// updateActions is the check of the actions of an update from the last to the first, each from
// left to right, stopping at the first problem. It does not collect the actions: it runs up to four
// times per UpdateItem and allocates nothing for a valid update.
func (w operandWalker) updateActions(expr Expression, operators *int) error {
	switch n := expr.(type) {
	case *UpdateExpression:
		for _, sub := range slices.Backward(n.Expressions) {
			if err := w.updateActions(sub, operators); err != nil {
				return err
			}
		}
	case *ActionExpression:
		if err := w.action(n); err != nil {
			return err
		}

		*operators = countOperators(n.Right, *operators)

		return operatorCountError(*operators)
	}

	return nil
}

// walk is the check of e: its operands first, in the order of the text, then e itself. It does not
// recurse (see walkPostOrder), so the depth of the expression does not grow the call stack.
func (w operandWalker) walk(root Expression) error {
	return walkPostOrder(root, w.finish)
}

// finish is the check of a node whose operands have been read.
func (w operandWalker) finish(e Expression) error {
	switch node := e.(type) {
	case *Identifier:
		return w.placeholder(node.Value)
	case *InfixExpression:
		return w.infix(node)
	case *BetweenExpression:
		return w.between(node)
	case *InExpression:
		if err := inOperandsError(len(node.Range)); err != nil {
			return err
		}

		return w.distinct("IN", node.Left, node.Range...)
	case *CallExpression:
		return w.call(node)
	}

	return nil
}

// placeholder is the check of a #name or :value against what the request declares.
func (w operandWalker) placeholder(name string) error {
	if name == "" {
		return nil
	}

	switch name[0] {
	case '#':
		if _, ok := w.chk.Names[name]; !ok && w.chk.CheckNames {
			return &UndeclaredPlaceholderError{Name: name}
		}
	case ':':
		if _, ok := w.chk.Values[name]; !ok {
			return &UndeclaredPlaceholderError{Name: name}
		}
	}

	return nil
}

// operandType is the type of an operand when it is known without an item: a value of the request,
// or the number a call of size gives. It is "" for a path and for the other calls.
func (w operandWalker) operandType(e Expression) ObjectType {
	switch node := e.(type) {
	case *Identifier:
		if strings.HasPrefix(node.Value, ":") {
			if item, ok := w.chk.Values[node.Value]; ok && item != nil {
				return ObjectType(item.TypeName())
			}
		}
	case *CallExpression:
		if id, ok := node.Function.(*Identifier); ok && id.Value == "size" {
			return ObjectTypeNumber
		}
	}

	return ""
}

// typeError is DynamoDB's error for an operand of a type the operator or function does not take.
func typeError(operator string, t ObjectType) error {
	return &OperandMessageError{Message: fmt.Sprintf(
		"Incorrect operand type for operator or function; operator or function: %s, operand type: %s", operator, t)}
}

// firstOtherThan returns the type error for the first operand whose type is known and is not one of
// allowed.
func (w operandWalker) firstOtherThan(operator string, allowed []ObjectType, operands ...Expression) error {
	for _, e := range operands {
		if t := w.operandType(e); t != "" && !slices.Contains(allowed, t) {
			return typeError(operator, t)
		}
	}

	return nil
}

var (
	orderable = []ObjectType{ObjectTypeNumber, ObjectTypeString, ObjectTypeBinary}
	sizable   = []ObjectType{
		ObjectTypeString, ObjectTypeBinary, ObjectTypeStringSet, ObjectTypeNumberSet, ObjectTypeBinarySet,
		ObjectTypeList, ObjectTypeMap,
	}
	stringOrBinary = []ObjectType{ObjectTypeString, ObjectTypeBinary}
	onlyNumber     = []ObjectType{ObjectTypeNumber}
	onlyList       = []ObjectType{ObjectTypeList}
	onlyString     = []ObjectType{ObjectTypeString}
	addable        = []ObjectType{ObjectTypeNumber, ObjectTypeStringSet, ObjectTypeNumberSet, ObjectTypeBinarySet}
	deletable      = []ObjectType{ObjectTypeStringSet, ObjectTypeNumberSet, ObjectTypeBinarySet}
)

// infix is a comparison, AND or OR (whose operands are conditions) or the sum of an update.
func (w operandWalker) infix(node *InfixExpression) error {
	switch node.Operator {
	case "<", "<=", ">", ">=":
		if err := w.firstOtherThan(node.Operator, orderable, node.Left, node.Right); err != nil {
			return err
		}

		return w.distinct(node.Operator, node.Left, node.Right)
	case "=", "<>":
		return w.distinct(node.Operator, node.Left, node.Right)
	case "+", "-":
		return w.firstOtherThan(node.Operator, onlyNumber, node.Left, node.Right)
	}

	return nil
}

// between takes the types a comparison takes, each of the three operands.
func (w operandWalker) between(node *BetweenExpression) error {
	if err := w.firstOtherThan("BETWEEN", orderable, node.Left, node.Range[0], node.Range[1]); err != nil {
		return err
	}

	if err := w.sameBoundTypes(node.Left, node.Range[0], node.Range[1]); err != nil {
		return err
	}

	if err := w.boundsOutOfOrder(node.Left, node.Range[0], node.Range[1]); err != nil {
		return err
	}

	return w.distinct("BETWEEN", node.Left, node.Range[:]...)
}

// sameBoundTypes is the error for two bounds that are values of different types, in a key condition
// as in any other condition (Local reports it in this walk, ahead of what follows in the text). Only
// values are compared: a path, or the number size returns, is not, and neither is a value that
// holds no type.
// The detail names the attribute of the BETWEEN (D4).
func (w operandWalker) sameBoundTypes(attribute, lower, upper Expression) error {
	low, high := w.operandValue(lower), w.operandValue(upper)
	if low == nil || high == nil {
		return nil
	}

	lowType, highType := low.TypeName(), high.TypeName()
	if lowType == "" || highType == "" || lowType == highType {
		return nil
	}

	return &OperandMessageError{Message: types.WithDetail(fmt.Sprintf(
		"The BETWEEN operator requires same data type for lower and upper bounds; lower bound operand: %s, upper bound operand: %s",
		attributeValueText(low), attributeValueText(high)), "attribute", w.operandName(attribute))}
}

// boundsOutOfOrder is the error for two bounds that are values of the same orderable type whose
// lower bound is above the upper one: numbers compare by value, strings and binary values by their
// bytes. Only values are compared, as for the types: a path, or the number size returns, is not, so
// a BETWEEN with one of those never fails here. The detail names the attribute of the BETWEEN (D4).
func (w operandWalker) boundsOutOfOrder(attribute, lower, upper Expression) error {
	low, high := w.operandValue(lower), w.operandValue(upper)
	if low == nil || high == nil || !boundAbove(low, high) {
		return nil
	}

	return &OperandMessageError{Message: types.WithDetail(fmt.Sprintf(
		"The BETWEEN operator requires upper bound to be greater than or equal to lower bound; lower bound operand: %s, upper bound operand: %s",
		attributeValueText(low), attributeValueText(high)), "attribute", w.operandName(attribute))}
}

// boundAbove reports whether low is above high, when both are numbers, strings or binary values of
// the same type.
func boundAbove(low, high *types.Item) bool {
	switch {
	case low.N != nil && high.N != nil:
		lowNum, lowOK := types.ParseDecimal(*low.N)
		highNum, highOK := types.ParseDecimal(*high.N)

		return lowOK && highOK && lowNum.Cmp(highNum) > 0
	case low.S != nil && high.S != nil:
		return *low.S > *high.S
	case low.B != nil && high.B != nil:
		return bytes.Compare(low.B, high.B) > 0
	}

	return false
}

// distinct is DynamoDB's error for a comparison, BETWEEN, IN, begins_with, contains, attribute_type
// or if_not_exists whose first operand is a document path that one of the others repeats: the same
// path once the #names are resolved, whatever the parentheses. A value and the result of a function
// are not paths, so they are never repeated.
func (w operandWalker) distinct(operator string, first Expression, others ...Expression) error {
	if !isDocumentPath(first) {
		return nil
	}

	for _, other := range others {
		if isDocumentPath(other) && samePath(first, other, w.chk.Names) {
			return &OperandMessageError{Message: fmt.Sprintf(
				"The first operand must be distinct from the remaining operands for this operator or function; operator: %s, first operand: [%s]",
				operator, pathText(first, w.chk.Names))}
		}
	}

	return nil
}

// operandName is how an operand is named in a detail: a #name the request declares is resolved, and
// any other operand is printed as written.
func (w operandWalker) operandName(e Expression) string {
	if id, ok := e.(*Identifier); ok {
		if name, ok := w.chk.Names[id.Value]; ok {
			return name
		}
	}

	return e.String()
}

// operandValue is the value of the operand when it is a placeholder the request declares.
func (w operandWalker) operandValue(e Expression) *types.Item {
	if id, ok := e.(*Identifier); ok && strings.HasPrefix(id.Value, ":") {
		return w.chk.Values[id.Value]
	}

	return nil
}

// attributeValueText is how DynamoDB Local prints a value of a type a BETWEEN takes: a binary value
// is printed as the buffer that holds it.
func attributeValueText(item *types.Item) string {
	switch {
	case item.S != nil:
		return "AttributeValue: {S:" + *item.S + "}"
	case item.N != nil:
		return "AttributeValue: {N:" + *item.N + "}"
	default:
		return fmt.Sprintf("AttributeValue: {B:java.nio.HeapByteBuffer[pos=0 lim=%d cap=%d]}", len(item.B), len(item.B))
	}
}

const (
	// attributeTypeNames are the names of the types attribute_type takes, in the order real DynamoDB
	// lists them (#473). Local lists them in another.
	attributeTypeNames = "{S,SS,N,NS,B,BS,BOOL,NULL,L,M}"
	// pathOperandTypes is the operand type real DynamoDB prints for a path given as the type of
	// attribute_type: every type it knows, since that of a path is not known (#473).
	pathOperandTypes ObjectType = "{S,SS,N,NS,B,BS,BOOL,NULL,L,M,HD,DOUBLE,FLOAT,HDS,FS,DOUBLESET,DICT,DECIMAL,INT,DECIMALSET,INTSET}"
)

// call walks the operands of a call, then judges the call: its operand count, its document paths
// and the types of its operands. The checks of a function Local does not know are the static
// walk's.
func (w operandWalker) call(call *CallExpression) error {
	id, ok := call.Function.(*Identifier)
	if !ok {
		return nil
	}

	fn, known := functions[id.Value]
	if !known {
		return nil
	}

	if err := operandCountError(fn, len(call.Arguments)); err != nil {
		return err
	}

	args := call.Arguments

	switch fn.Name {
	case "attribute_exists", "attribute_not_exists", "if_not_exists":
		if !isDocumentPath(args[0]) {
			return &OperandMessageError{Message: "Operator or function requires a document path; operator or function: " + fn.Name}
		}

		if fn.Name == "if_not_exists" {
			return w.distinct(fn.Name, args[0], args[1:]...)
		}
	case "size":
		return w.firstOtherThan(fn.Name, sizable, args[0])
	case "begins_with":
		if err := w.firstOtherThan(fn.Name, stringOrBinary, args[0], args[1]); err != nil {
			return err
		}

		return w.distinct(fn.Name, args[0], args[1:]...)
	case "contains":
		return w.distinct(fn.Name, args[0], args[1:]...)
	case "attribute_type":
		if err := w.distinct(fn.Name, args[0], args[1:]...); err != nil {
			return err
		}

		return w.attributeType(args[1])
	case "list_append":
		return w.firstOtherThan(fn.Name, onlyList, args...)
	}

	return nil
}

// attributeType is the check of the second operand of attribute_type: a value, not a path, that is a
// string and the name of a type. A path is rejected without being read, with every type in
// the message, in an order that is fixed on real DynamoDB (#473) and random on Local.
func (w operandWalker) attributeType(name Expression) error {
	if isDocumentPath(name) {
		return typeError("attribute_type", pathOperandTypes)
	}

	if err := w.firstOtherThan("attribute_type", onlyString, name); err != nil {
		return err
	}

	item := w.operandValue(name)
	if item == nil || item.S == nil {
		return nil
	}

	switch *item.S {
	case "N", "BS", "L", "B", "NULL", "M", "S", "SS", "NS", "BOOL":
		return nil
	}

	return &OperandMessageError{Message: fmt.Sprintf(
		"Invalid attribute type name found; type: %s, valid types: %s", *item.S, attributeTypeNames)}
}

// isDocumentPath reports whether e is a path: an attribute name, a #placeholder or a path indexed
// with a step. A value, and the result of a function, are not.
func isDocumentPath(e Expression) bool {
	for {
		switch node := e.(type) {
		case *Identifier:
			return !strings.HasPrefix(node.Value, ":")
		case *IndexExpression:
			e = node.Left
		default:
			return false
		}
	}
}

// action is the check of one action of an update: its operand, then the type of the operand ADD
// and DELETE take.
func (w operandWalker) action(node *ActionExpression) error {
	if node.Right == nil {
		return nil
	}

	if err := w.walk(node.Right); err != nil {
		return err
	}

	var allowed []ObjectType

	switch node.Token.Type {
	case ADD:
		allowed = addable
	case DELETE:
		allowed = deletable
	default:
		return nil
	}

	t := w.operandType(node.Right)
	if t == "" || slices.Contains(allowed, t) {
		return nil
	}

	operator, typeSet := "ADD", "ALLOWED_FOR_ADD_OPERAND"
	if node.Token.Type == DELETE {
		operator, typeSet = "DELETE", "ALLOWED_FOR_DELETE_OPERAND"
	}

	return &OperandMessageError{Message: fmt.Sprintf(
		"Incorrect operand type for operator or function; operator: %s, operand type: %s, typeSet: %s",
		operator, dynamoDBTypeName(t), typeSet)}
}
