package e2e

import (
	"fmt"
	"strings"
	"testing"

	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// An expression has at most 300 operators and functions, and an IN at most 100 operands (#387).
// Local counts every comparator, AND, OR, NOT, BETWEEN, IN and function, and in an update every
// + and -, as one operator. The AND of a BETWEEN, the operands of an IN, parentheses, paths and
// the actions of an update are not counted. Each case is sent to minidyn and to DynamoDB Local,
// whose answers must be equal.

func opRep(s string, n int, sep string) string { return strings.Repeat(s+sep, n-1) + s }

func opSeq(f string, n int, sep string) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = strings.ReplaceAll(f, "%d", fmt.Sprint(i))
	}

	return strings.Join(parts, sep)
}

func opNum(v string) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberN{Value: v}
}

// opCond is a condition of exactly n operators: k comparisons joined by AND are 2k-1 of them, so
// an even n adds a NOT in front.
func opCond(n int) string {
	if n%2 == 0 {
		return "NOT " + opRep("a = :v", n/2, " AND ")
	}

	return opRep("a = :v", (n+1)/2, " AND ")
}

// opUpdate is a SET of exactly n operators, a sum each.
func opUpdate(n int) string { return "SET " + opSeq("p%d=:n+:n", n, ",") }

func opIn(n int) string { return "a IN (" + opRep(":v", n, ", ") + ")" }

// opValues declares the placeholders the expressions use (:n is a number, :ss a string set, the others strings), and
// the extra ones, which no expression uses.
func opValues(exprs []string, extra ...string) map[string]dynamodbtypes.AttributeValue {
	all := strings.Join(exprs, " ")
	m := map[string]dynamodbtypes.AttributeValue{}

	for _, k := range []string{":v", ":k"} {
		if strings.Contains(all, k) {
			m[k] = limStr("x")
		}
	}

	if strings.Contains(all, ":n") {
		m[":n"] = opNum("1")
	}

	if strings.Contains(all, ":ss") {
		m[":ss"] = &dynamodbtypes.AttributeValueMemberSS{Value: []string{"x"}}
	}

	if len(m) == 0 && len(extra) == 0 {
		return nil
	}

	for _, k := range extra {
		m[k] = limStr("x")
	}

	return m
}

// opPad pads an expression with spaces to n bytes.
func opPad(expr string, n int) string { return expr + strings.Repeat(" ", n-len(expr)) }

// operatorLimitCases are the cases of TestE2E_OperatorLimit.
func operatorLimitCases() []limCase {
	var cases []limCase

	add := func(name, op string, p limParts) {
		if p.values == nil {
			p.values = opValues([]string{p.cond, p.update})
		}

		cases = append(cases, limCase{name, op, p})
	}
	cond := func(name, expr string) { add(name, "Put", limParts{cond: expr}) }

	// Every operation that takes a condition: at the limit, over it, and the IN operands.
	for _, op := range []string{"Put", "Delete", "Scan", "Query", "TransactPut", "TransactDelete", "TransactCheck"} {
		add(op+"At300", op, limParts{cond: opCond(300)})
		add(op+"Over301", op, limParts{cond: opCond(301)})
		add(op+"In100", op, limParts{cond: opIn(100)})
		add(op+"In101", op, limParts{cond: opIn(101)})
	}

	for _, op := range []string{"Update", "TransactUpdate"} {
		add(op+"CondAt300", op, limParts{update: "REMOVE r", cond: opCond(300)})
		add(op+"CondOver301", op, limParts{update: "REMOVE r", cond: opCond(301)})
		add(op+"CondIn101", op, limParts{update: "REMOVE r", cond: opIn(101)})
		add(op+"At300", op, limParts{update: opUpdate(300)})
		add(op+"Over301", op, limParts{update: opUpdate(301)})
	}

	// What counts as an operator, each at the limit and one over.
	units := []struct {
		name, unit, sep string
		at, over        int
	}{
		{"Comparison", "a <> :v", " AND ", 150, 151},
		{"Or", "a < :v", " OR ", 150, 151},
		{"Between", "a BETWEEN :v AND :v", " AND ", 150, 151},
		{"In", "a IN (:v, :v, :v)", " AND ", 150, 151},
		{"Function", "contains(a, :v)", " AND ", 150, 151},
		{"Parentheses", "(a = :v)", " AND ", 150, 151},
		{"Not", "NOT a = :v", " AND ", 100, 101},
		{"SizeComparison", "size(a) = :v", " AND ", 100, 101},
		{"SizeBetween", "size(a) BETWEEN :v AND :v", " AND ", 100, 101},
	}
	for _, u := range units {
		cond(u.name+"At", opRep(u.unit, u.at, u.sep))
		cond(u.name+"Over", opRep(u.unit, u.over, u.sep))
	}

	cond("NestedNot", opRep("NOT (", 299, "")+"a = :v"+strings.Repeat(")", 299))
	cond("NestedNotOver", opRep("NOT (", 300, "")+"a = :v"+strings.Repeat(")", 300))
	cond("PathsAreFree", opCond(298)+" AND a.b[1].c.d[2] = :v")
	cond("PathsAreFreeOver", opCond(299)+" AND a.b[1].c.d[2] = :v")
	cond("InOperandsAreFree", opRep(opIn(100), 3, " AND "))

	// Updates: a sum and a difference are an operator each, a function too, an action is not.
	add("UpdateActionsAreFree", "Update", limParts{update: "SET " + opSeq("p%d=:n", 350, ",")})
	add("UpdateRemovesAreFree", "Update", limParts{update: "REMOVE " + opSeq("p%d", 400, ",")})
	add("UpdateDifferenceAt", "Update", limParts{update: "SET " + opSeq("p%d=:n-:n", 300, ",")})
	add("UpdateDifferenceOver", "Update", limParts{update: "SET " + opSeq("p%d=:n-:n", 301, ",")})
	add("UpdateFunctionsCount", "Update", limParts{update: "SET " + opSeq("p%d=if_not_exists(p%d,:n)+:n", 100, ",") + ", " + opSeq("q%d=:n+:n", 100, ",")})
	add("UpdateFunctionsCountOver", "Update", limParts{update: "SET " + opSeq("p%d=if_not_exists(p%d,:n)+:n", 100, ",") + ", " + opSeq("q%d=:n+:n", 101, ",")})
	add("UpdateAddDeleteAreFree", "Update", limParts{update: "ADD " + opSeq("p%d :n", 200, ",") + " DELETE " + opSeq("d%d :ss", 100, ", ")})
	add("UpdateAddDeleteOver", "Update", limParts{update: "ADD " + opSeq("p%d :n", 200, ",") + " DELETE " + opSeq("d%d :ss", 100, ", ") + " SET " + opSeq("s%d=:n+:n", 301, ",")})

	return append(cases, operatorOrderCases()...)
}

// operatorOrderCases are the cases of where the operator and the IN checks fall among the others.
func operatorOrderCases() []limCase {
	var cases []limCase

	over := opCond(301)
	inOver := opIn(101)
	add := func(name, op string, p limParts) {
		if p.values == nil {
			p.values = opValues([]string{p.cond, p.update})
		}

		cases = append(cases, limCase{name, op, p})
	}
	both := func(name, before, after string) {
		add(name+"Before", "Put", limParts{cond: before + " AND " + over})
		add(name+"After", "Put", limParts{cond: over + " AND " + after})
		add(name+"InBefore", "Put", limParts{cond: before + " AND " + inOver})
		add(name+"InAfter", "Put", limParts{cond: inOver + " AND " + after})
	}

	// The size is the first check, the syntax comes before the count.
	add("OverAndSize", "Put", limParts{cond: opPad(over, 5000)})
	add("InOverAndSize", "Put", limParts{cond: opPad(inOver, 5000)})
	add("OverAndSyntaxAfter", "Put", limParts{cond: over + " AND"})
	add("OverAndSyntaxBefore", "Put", limParts{cond: "a = = :v AND " + over})
	add("InOverAndSyntaxAfter", "Put", limParts{cond: inOver + " AND"})
	add("OverAndBlankIndex", "Put", limParts{cond: over + " AND a[:v] = :v"})
	both("UnknownFunction", "foo(a)", "foo(a)")
	both("ReservedWord", "name = :v", "name = :v")
	both("ListIndexRange", "a[2147483648] = :v", "a[2147483648] = :v")
	both("ConditionFunctionAsOperand", "a = attribute_exists(a)", "a = attribute_exists(a)")
	both("UpdateFunctionInCondition", "a = if_not_exists(a, :v)", "a = if_not_exists(a, :v)")
	both("UndefinedValue", "a = :x", "a = :x")
	both("UndeclaredName", "#x = :v", "#x = :v")
	both("WrongArity", "contains(a)", "contains(a)")
	both("NeedsPath", "attribute_exists(:v)", "attribute_exists(:v)")
	both("WrongType", "begins_with(a, :n)", "begins_with(a, :n)")
	both("WrongBetweenTypes", "a BETWEEN :v AND :n", "a BETWEEN :v AND :n")

	add("OverUnusedValue", "Put", limParts{cond: over, values: opValues([]string{over}, ":u")})
	add("InOverUnusedValue", "Put", limParts{cond: inOver, values: opValues([]string{inOver}, ":u")})
	add("OverUnusedName", "Put", limParts{cond: over, names: map[string]string{"#u": "x"}})
	add("InOverUnusedName", "Put", limParts{cond: inOver, names: map[string]string{"#u": "x"}})
	add("InOverUndefinedOperand", "Put", limParts{cond: "a IN (" + opRep(":v", 101, ", ") + ", :x)"})
	// An operand error and an unused placeholder, in an expression that is over the limit.
	unusedName := map[string]string{"#u": "x"}
	add("OverWrongArityUnusedName", "Put", limParts{cond: over + " AND contains(a)", names: unusedName})
	add("OverWrongArityUnusedValue", "Put", limParts{cond: over + " AND contains(a)", values: opValues([]string{over}, ":u")})
	add("OverWrongTypeUnusedName", "Put", limParts{cond: over + " AND begins_with(a, :n)", names: unusedName})
	add("OverWrongTypeUnusedValue", "Scan", limParts{cond: over + " AND begins_with(a, :n)", values: opValues([]string{over, ":n"}, ":u")})
	add("InOverWrongArityUnusedName", "Put", limParts{cond: "contains(a) AND " + inOver, names: unusedName})
	add("UpdateOverWrongTypeUnusedName", "Update", limParts{update: opUpdate(301) + ", z = :v + :n", names: unusedName})
	add("UpdateOverWrongTypeUnusedValue", "Update", limParts{update: opUpdate(301) + ", z = :v + :n", values: opValues([]string{opUpdate(301), ":v"}, ":u")})
	add("OverThenIn", "Put", limParts{cond: over + " AND " + inOver})
	add("InThenOver", "Put", limParts{cond: inOver + " AND " + over})
	add("OverThenInAt", "Put", limParts{cond: over + " AND " + opIn(100)})
	add("InNestedInFunctionsOver", "Put", limParts{cond: "NOT (" + inOver + ")"})
	add("InOverBetweenOps", "Scan", limParts{cond: inOver + " AND contains(a)"})

	// The filter is checked before the unused names.
	add("QueryFilterOverBeforeUnusedName", "Query", limParts{cond: over, names: map[string]string{"#u": "x"}})

	add("ProjectionPathsAreFree", "Get", limParts{proj: opSeq("p%d", 400, ",")})

	// A key condition. Local counts before it checks which keys the condition has.
	key := func(name, expr string, p limParts) {
		p.cond = expr
		p.values = opValues([]string{expr})
		p.values[":k"] = limStr("p1")
		cases = append(cases, limCase{name, "QueryKeyCondition", p})
	}
	key("KeyConditionAt300", "NOT "+opRep("id = :k", 150, " AND "), limParts{})
	key("KeyConditionOver301", opRep("id = :k", 151, " AND "), limParts{})
	key("KeyConditionOverWrongKeys", "id = :k AND a = :k AND "+opRep("id = :k", 150, " AND "), limParts{})
	key("KeyConditionIn100", "id = :k AND "+opIn(100), limParts{})
	key("KeyConditionIn101", "id = :k AND "+opIn(101), limParts{})
	key("KeyConditionInOverAfterOps", opRep("id = :k", 151, " AND ")+" AND "+opIn(101), limParts{})
	key("KeyConditionInOverBeforeOps", opIn(101)+" AND "+opRep("id = :k", 151, " AND "), limParts{})
	key("KeyConditionOverSyntax", opRep("id = :k", 151, " AND ")+" AND", limParts{})
	key("KeyConditionOverUndefinedValue", opRep("id = :k", 151, " AND ")+" AND id = :x", limParts{})
	key("KeyConditionOverReserved", opRep("id = :k", 151, " AND ")+" AND name = :k", limParts{})

	// An update checks its own expression in full, then the condition.
	upd := opUpdate(301)
	add("UpdateOverSyntaxAfter", "Update", limParts{update: upd + ","})
	add("UpdateOverSyntaxBefore", "Update", limParts{update: "SET , " + upd[4:]})
	add("UpdateSize", "Update", limParts{update: opPad(upd, 5000)})
	add("UpdateOverReservedAfter", "Update", limParts{update: upd + ", name = :n"})
	add("UpdateOverReservedBefore", "Update", limParts{update: "SET name = :n, " + upd[4:]})
	add("UpdateOverUnknownFunctionAfter", "Update", limParts{update: upd + ", z = foo(a)"})
	add("UpdateOverUnknownFunctionBefore", "Update", limParts{update: "SET z = foo(a), " + upd[4:]})
	add("UpdateOverListIndexAfter", "Update", limParts{update: upd + ", z[2147483648] = :n"})
	add("UpdateOverUndefinedValueAfter", "Update", limParts{update: upd + ", z = :x"})
	add("UpdateOverUndefinedValueBefore", "Update", limParts{update: "SET z = :x, " + upd[4:]})
	add("UpdateOverUndeclaredNameAfter", "Update", limParts{update: upd + ", #x = :n"})
	add("UpdateOverUndeclaredNameBefore", "Update", limParts{update: "SET #x = :n, " + upd[4:]})
	add("UpdateOverDuplicateClause", "Update", limParts{update: upd + " SET z = :n"})
	add("UpdateOverUnusedValue", "Update", limParts{update: upd, values: opValues([]string{upd}, ":u")})
	add("UpdateOverUnusedName", "Update", limParts{update: upd, names: map[string]string{"#u": "x"}})
	add("UpdateOverWrongArity", "Update", limParts{update: upd + ", z = if_not_exists(a)"})
	add("UpdateOverWrongArityBefore", "Update", limParts{update: "SET z = if_not_exists(a), " + upd[4:]})
	add("UpdateOverNeedsPathBefore", "Update", limParts{update: "SET z = if_not_exists(:n, :n), " + upd[4:]})
	add("UpdateOverNeedsPathAfter", "Update", limParts{update: upd + ", z = if_not_exists(:n, :n)"})
	add("UpdateOverWrongTypeBefore", "Update", limParts{update: "ADD z :v " + upd})
	add("UpdateOverWrongTypeAfter", "Update", limParts{update: upd + " ADD z :v"})
	add("UpdateOverSumWrongTypeBefore", "Update", limParts{update: "SET z = :v + :n, " + upd[4:]})
	add("UpdateOverSumWrongTypeAfter", "Update", limParts{update: upd + ", z = :v + :n"})
	add("UpdateOverUndefinedSumInAction", "Update", limParts{update: "SET z = :x + :n, " + opUpdate(300)[4:]})
	add("UpdateOverWrongSumInAction", "Update", limParts{update: "SET z = :v + :n, " + opUpdate(300)[4:]})
	add("UpdateOverArityInAction", "Update", limParts{update: "SET z = if_not_exists(a) + :n, " + opUpdate(300)[4:]})
	add("UpdateOverThenConditionOver", "Update", limParts{update: upd, cond: over})
	add("UpdateThenConditionOver", "Update", limParts{update: "REMOVE r", cond: over})
	add("UpdateConditionSyntaxUpdateOver", "Update", limParts{update: upd, cond: "((("})
	add("UpdateSyntaxConditionOver", "Update", limParts{update: "SET", cond: over})
	add("UpdateUndefinedValueConditionOver", "Update", limParts{update: "SET z = :x", cond: over})
	add("UpdateOverConditionInOver", "Update", limParts{update: upd, cond: inOver})
	add("UpdateAndConditionOpsAreSeparate", "Update", limParts{update: opUpdate(300), cond: opCond(300)})

	return cases
}

func TestE2E_OperatorLimit(t *testing.T) {
	runLimitCases(t, operatorLimitCases())
}
