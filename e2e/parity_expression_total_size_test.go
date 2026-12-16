package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// An expression that weighs over 1 MiB (1048576 bytes) is rejected by DynamoDB Local and by real
// DynamoDB, with the label of the expression and no size (#468, record SizeExpressionTotal of
// docs/verification/real-dynamodb-2026-12-10). A value of 1048577 bytes is over it; one of 1048000
// bytes is not.
func TestE2E_ExpressionTotalSizeOver1MiB(t *testing.T) {
	const want = "Invalid FilterExpression: Expression size has exceeded the maximum allowed size;"

	scan := func(size int) func(t *testing.T, client *dynamodb.Client) string {
		return func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()

			ctx := context.Background()
			parityCreatePokemonTable(ctx, t, client)

			_, err := client.Scan(ctx, &dynamodb.ScanInput{
				TableName:                 aws.String(parityPokemonTable),
				FilterExpression:          aws.String("a = :v"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": limStr(strings.Repeat("x", size))},
			})

			return errString(err)
		}
	}

	t.Run("OneByteOver", func(t *testing.T) {
		defOnEach(t, nil, scan(1048577), contains(want), contains(want))
	})

	t.Run("JustUnder", func(t *testing.T) {
		defOnEach(t, nil, scan(1048000), equals("<nil>"), equals("<nil>"))
	})

	t.Run("Values1100000And900000", func(t *testing.T) {
		two := func(t *testing.T, client *dynamodb.Client) string {
			t.Helper()

			ctx := context.Background()
			parityCreatePokemonTable(ctx, t, client)

			_, err := client.Scan(ctx, &dynamodb.ScanInput{
				TableName:        aws.String(parityPokemonTable),
				FilterExpression: aws.String("a = :v AND a = :w"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{
					":v": limStr(strings.Repeat("x", 1100000)),
					":w": limStr(strings.Repeat("x", 900000)),
				},
			})

			return errString(err)
		}

		defOnEach(t, nil, two, contains(want), contains(want))
	})
}

// How DynamoDB Local weighs an expression, probed with a binary search of the first size that
// fails (#468). It is the bytes of the text, plus, each time the text names a placeholder, the bytes
// of the attribute name or the size of the value (numbers by their encoded size, as for the 2 MiB of
// the values). The keys of the placeholders do not count, and neither do the names and values that
// other expressions of the request use. Each expression is weighed apart: an update expression and
// its condition, or a key condition and a filter. It is checked after the 4096 bytes, the syntax, the
// undeclared placeholders and the operands of the expression, and before the names and values that
// no expression uses.
func TestE2E_ExpressionTotalSizeBoundary(t *testing.T) {
	const limit = 1024 * 1024

	x := func(n int) string { return strings.Repeat("x", n) }
	value := func(n int) map[string]dynamodbtypes.AttributeValue {
		return map[string]dynamodbtypes.AttributeValue{":v": limStr(x(n))}
	}
	// names of 65535 bytes, each of a letter of its own so that the paths do not overlap
	names := func(count int) (map[string]string, string) {
		m := make(map[string]string, count)
		list := make([]string, 0, count)

		for i := range count {
			k := fmt.Sprintf("#a%c", 'a'+i)
			m[k] = strings.Repeat(string(rune('a'+i)), 65535)
			list = append(list, k)
		}

		return m, strings.Join(list, ",")
	}
	names15, proj15 := names(15)
	names17, proj17 := names(17)

	numbers := func(count int) map[string]dynamodbtypes.AttributeValue {
		set := make([]string, count)
		for i := range set {
			set[i] = fmt.Sprintf("1%036d7", i)
		}

		return map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberNS{Value: set}}
	}

	runLimitCases(t, []limCase{
		// "a = :v" is 6 bytes; the key ":v" does not count
		{"ScanAtLimit", "Scan", limParts{cond: "a = :v", values: value(limit - 6)}},
		{"ScanOneByteOver", "Scan", limParts{cond: "a = :v", values: value(limit - 5)}},
		{"PutAtLimit", "Put", limParts{cond: "a = :v", values: value(limit - 6)}},
		{"PutOneByteOver", "Put", limParts{cond: "a = :v", values: value(limit - 5)}},
		{"ScanLongKeyAtLimit", "Scan", limParts{cond: "a = :vvvvvvvvvv", values: map[string]dynamodbtypes.AttributeValue{":vvvvvvvvvv": limStr(x(limit - 15))}}},
		{"ScanLongKeyOneByteOver", "Scan", limParts{cond: "a = :vvvvvvvvvv", values: map[string]dynamodbtypes.AttributeValue{":vvvvvvvvvv": limStr(x(limit - 14))}}},
		{"ScanLongTextAtLimit", "Scan", limParts{cond: limPad("a = :v", 100), values: value(limit - 106)}},
		{"ScanLongTextOneByteOver", "Scan", limParts{cond: limPad("a = :v", 100), values: value(limit - 105)}},
		// a name counts by its value, "a": 7 bytes of text and 1
		{"ScanNameAtLimit", "Scan", limParts{cond: "#n = :v", names: map[string]string{"#n": "a"}, values: value(limit - 8)}},
		{"ScanNameOneByteOver", "Scan", limParts{cond: "#n = :v", names: map[string]string{"#n": "a"}, values: value(limit - 7)}},
		// every mention counts: 19 bytes of text, the name of 1000 bytes twice, and :w of a byte
		{"ScanNameTwiceAtLimit", "Scan", limParts{cond: "#n = :v AND #n = :w", names: map[string]string{"#n": x(1000)}, values: map[string]dynamodbtypes.AttributeValue{":v": limStr(x(limit - 2020)), ":w": limStr("x")}}},
		{"ScanNameTwiceOneByteOver", "Scan", limParts{cond: "#n = :v AND #n = :w", names: map[string]string{"#n": x(1000)}, values: map[string]dynamodbtypes.AttributeValue{":v": limStr(x(limit - 2019)), ":w": limStr("x")}}},
		{"ScanValueTwiceAtLimit", "Scan", limParts{cond: "a = :v AND b = :v", values: value((limit - 17) / 2)}},
		{"ScanValueTwiceOneByteOver", "Scan", limParts{cond: "a = :v AND b = :v", values: value((limit-17)/2 + 1)}},
		// the filter of a Query does not weigh its key condition ("id = :k" and the value "p1")
		{"QueryFilterAtLimit", "Query", limParts{cond: "a = :v", values: value(limit - 6)}},
		{"QueryFilterOneByteOver", "Query", limParts{cond: "a = :v", values: value(limit - 5)}},
		// the key condition has its own weight
		{"QueryKeyConditionAtLimit", "QueryKeyCondition", limParts{cond: "id = :v", values: value(limit - 7)}},
		{"QueryKeyConditionOneByteOver", "QueryKeyCondition", limParts{cond: "id = :v", values: value(limit - 6)}},
		// an update expression and its condition are weighed apart, each with the values it names
		{"UpdateConditionAtLimit", "Update", limParts{update: "SET b = :u", cond: "a = :v", values: map[string]dynamodbtypes.AttributeValue{":u": limStr(x(1000)), ":v": limStr(x(limit - 6))}}},
		{"UpdateConditionOneByteOver", "Update", limParts{update: "SET b = :u", cond: "a = :v", values: map[string]dynamodbtypes.AttributeValue{":u": limStr(x(1000)), ":v": limStr(x(limit - 5))}}},
		{"UpdateAndConditionOver", "Update", limParts{update: "SET b = :v", cond: "a = :v", values: value(limit - 5)}},
		{"UpdateOnlyOver", "Update", limParts{update: "SET b = :v", cond: "a = :w", values: map[string]dynamodbtypes.AttributeValue{":v": limStr(x(limit - 9)), ":w": limStr("x")}}},
		// a projection weighs its text and the names it lists: 17 names of 65535 bytes are over
		{"ProjectionOf17Names", "Get", limParts{proj: proj17, names: names17}},
		{"ProjectionOf15Names", "Get", limParts{proj: proj15, names: names15}},
		{"ScanProjectionOf17Names", "Scan", limParts{proj: proj17, names: names17}},
		// numbers weigh their encoded size: 20 bytes for these, 38 as text
		{"NumberSetAtLimit", "Scan", limParts{cond: "a = :v", values: numbers(52428)}},
		{"NumberSetOneOver", "Scan", limParts{cond: "a = :v", values: numbers(52429)}},
		// binary values and sets count their bytes
		{"BinaryAtLimit", "Scan", limParts{cond: "a = :v", values: map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberB{Value: make([]byte, limit-6)}}}},
		{"BinaryOneByteOver", "Scan", limParts{cond: "a = :v", values: map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberB{Value: make([]byte, limit-5)}}}},
		{"StringSetAtLimit", "Scan", limParts{cond: "a = :v", values: map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberSS{Value: []string{x(limit - 6)}}}}},
		{"StringSetOneByteOver", "Scan", limParts{cond: "a = :v", values: map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberSS{Value: []string{x(limit - 5)}}}}},
		// the order of the checks: the syntax, an undefined placeholder, a function that is not one
		// and a wrong operand come before the size; the size comes before the names and values that
		// no expression uses; the 4096 bytes come before the size, and the 2 MiB of the maps first
		{"SyntaxBeforeSize", "Scan", limParts{cond: "a = :v AND (((", values: value(limit)}},
		{"UndefinedBeforeSize", "Scan", limParts{cond: "a = :v AND b = :w", values: value(limit)}},
		{"FunctionBeforeSize", "Scan", limParts{cond: "nofunc(a) AND a = :v", values: value(limit)}},
		{"OperandBeforeSize", "Scan", limParts{cond: "a = :v AND attribute_exists(:v)", values: value(limit)}},
		{"SizeBeforeUnusedValue", "Scan", limParts{cond: "a = :v", values: map[string]dynamodbtypes.AttributeValue{":v": limStr(x(limit)), ":u": limStr("x")}}},
		{"SizeBeforeUnusedName", "Scan", limParts{cond: "a = :v", names: map[string]string{"#u": "u"}, values: value(limit)}},
		{"UnusedBigValueIsNotWeighed", "Scan", limParts{cond: "a = :v", values: map[string]dynamodbtypes.AttributeValue{":v": limStr("x"), ":u": limStr(x(limit + 100))}}},
		{"FourKilobytesBeforeSize", "Scan", limParts{cond: limPad("a = :v", 5000), values: value(limit)}},
		{"FourKilobytesFirstWithinTheLimit", "Scan", limParts{cond: limPad("a = :v", 5000), values: value(500000)}},
		{"MapOver2MiBBeforeSize", "Scan", limParts{cond: "a = :v", values: value(2*1024*1024 - 1)}},
	})
}

// Two orders of an UpdateItem with two expressions (#468): an update expression whose operand is over
// the 400 KB of an item and a condition over 1 MiB, and an update expression over 1 MiB with a
// condition that has a syntax error.
func TestE2E_ExpressionTotalSizeUpdateOrder(t *testing.T) {
	const limit = 1024 * 1024

	x := func(n int) string { return strings.Repeat("x", n) }

	runLimitCases(t, []limCase{
		{"OperandOverItemSizeBeforeConditionOverLimit", "Update", limParts{
			update: "SET b = :u", cond: "a = :v",
			values: map[string]dynamodbtypes.AttributeValue{":u": limStr(x(500000)), ":v": limStr(x(limit))},
		}},
		{"UpdateOverLimitBeforeConditionSyntax", "Update", limParts{
			update: "SET b = :v", cond: "a = :v AND (((",
			values: map[string]dynamodbtypes.AttributeValue{":v": limStr(x(limit))},
		}},
	})
}
