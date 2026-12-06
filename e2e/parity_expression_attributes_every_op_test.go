package e2e

import (
	"testing"

	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// ExpressionAttributeNames and ExpressionAttributeValues that no expression of the request uses,
// or sent with no expression at all, on every operation that takes them (#185, #399). Both
// engines answer the same text for each.
func TestE2E_ExpressionAttributesOnEveryOperation(t *testing.T) {
	names := map[string]string{"#n": "a", "#u": "b"}
	values := map[string]dynamodbtypes.AttributeValue{":v": limStr("x")}
	valuesU := map[string]dynamodbtypes.AttributeValue{":v": limStr("x"), ":u": limStr("y")}

	var cases []limCase

	add := func(op string, withExpr limParts, valued bool) {
		bare := func(p limParts) limParts {
			p.cond, p.update, p.proj = "", "", ""
			return p
		}

		unusedNames, unusedValues := withExpr, withExpr
		unusedNames.names = names
		unusedValues.values = valuesU

		// Query's "Query" builder always sends KeyConditionExpression, so its bare cases use the
		// builder that takes it from p.cond and leaves it out when empty.
		bareOp := op
		if op == "Query" {
			bareOp = "QueryKeyCondition"
		}

		cases = append(cases,
			limCase{op + "UnusedName", op, unusedNames},
			limCase{op + "NamesWithoutExpression", bareOp, bare(limParts{names: map[string]string{"#a": "x"}})},
		)

		if valued {
			cases = append(cases,
				limCase{op + "UnusedValue", op, unusedValues},
				limCase{op + "ValuesWithoutExpression", bareOp, bare(limParts{values: values})},
				limCase{op + "NamesAndValuesWithoutExpression", bareOp, bare(limParts{names: map[string]string{"#a": "x"}, values: values})},
			)
		}
	}

	cond := limParts{cond: "#n = :v", names: map[string]string{"#n": "a"}, values: values}
	update := limParts{update: "SET #n = :v", names: map[string]string{"#n": "a"}, values: values}
	proj := limParts{proj: "#n", names: map[string]string{"#n": "a"}}

	add("Put", cond, true)
	add("Delete", cond, true)
	add("Update", update, true)
	add("Get", proj, false)
	add("BatchGet", proj, false)
	add("TransactGet", proj, false)
	add("TransactPut", cond, true)
	add("TransactDelete", cond, true)
	add("TransactCheck", cond, true)
	add("Scan", limParts{cond: "#n = :v", names: map[string]string{"#n": "a"}, values: values}, true)
	add("Query", limParts{cond: "#n = :v", names: map[string]string{"#n": "a"}, values: values}, true)

	// A transaction Update with no UpdateExpression is "Member must not be null" in Local, so its
	// no-expression cases are not compared (see TestNoExpressionIsReportedBeforeItsOwnLimits).
	cases = append(cases,
		limCase{"TransactUpdateUnusedName", "TransactUpdate", limParts{update: "SET #n = :v", names: names, values: values}},
		limCase{"TransactUpdateUnusedValue", "TransactUpdate", limParts{update: "SET #n = :v", names: map[string]string{"#n": "a"}, values: valuesU}},
	)

	runLimitCases(t, cases)
}
