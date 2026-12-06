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

// A comparison of two values of different types is false in DynamoDB Local, not an error (#389): a
// condition fails with ConditionalCheckFailed, a filter skips the item. It holds for the paths of an
// item (whose types only the item gives), for the values of the request (:w < :v, N against S), and
// for a path against a value, with <, <=, >, >=, = and <>, and for BETWEEN, over each pair (and
// triple) of the types S, N, B, BOOL, NULL, L, M, SS, NS and BS. The item holds an attribute of each
// type three times (z, y and x prefixes), so that no text uses one path twice: Local rejects
// `a < a` ("The first operand must be distinct from the remaining operands", a finding of #389).
//
// Left out, because Local reports a ValidationException before it reads an item (the static operand
// check of #368, with its own parity in TestE2E_OperandChecks): a value (:name) that is not N, S or B
// in <, <=, >, >= or BETWEEN, and BETWEEN bounds that are two values of different types.
type mixedType struct{ name, value string }

var mixedTypes = []mixedType{
	{"S", ":v"},
	{"N", ":w"},
	{"B", ":b"},
	{"BOOL", ":t"},
	{"NULL", ":nl"},
	{"L", ":l"},
	{"M", ":m"},
	{"SS", ":ss"},
	{"NS", ":ns"},
	{"BS", ":bs"},
}

func mixedItem() map[string]dynamodbtypes.AttributeValue {
	item := fuzzKey("a", "1")

	for _, tp := range mixedTypes {
		for _, prefix := range []string{"z", "y", "x"} {
			item[prefix+tp.name] = operandValueCatalog()[tp.value]
		}
	}

	return item
}

// mixedOperand is the text of an operand: the path of that type, or its value.
type mixedOperand struct {
	tp   mixedType
	path bool
}

func (o mixedOperand) text(prefix string) string {
	if o.path {
		return prefix + o.tp.name
	}

	return o.tp.value
}

// ordered reports whether Local accepts the operand in an ordering, whatever the item holds: a path
// always, a value only when it is N, S or B.
func (o mixedOperand) ordered() bool {
	return o.path || o.tp.name == "S" || o.tp.name == "N" || o.tp.name == "B"
}

// mixedOperands lists every operand: each type as a path and as a value.
func mixedOperands() []mixedOperand {
	var out []mixedOperand

	for _, tp := range mixedTypes {
		out = append(out, mixedOperand{tp, true}, mixedOperand{tp, false})
	}

	return out
}

func mixedCases() []string {
	var out []string

	for _, op := range []string{"<", "<=", ">", ">=", "=", "<>"} {
		ordering := op != "=" && op != "<>"

		for _, left := range mixedOperands() {
			for _, right := range mixedOperands() {
				if ordering && !(left.ordered() && right.ordered()) {
					continue
				}

				out = append(out, left.text("z")+" "+op+" "+right.text("y"))
			}
		}
	}

	return append(out, mixedBetweenCases()...)
}

func mixedBetweenCases() []string {
	var out []string

	for _, val := range mixedOperands() {
		for _, lo := range mixedTypes {
			for _, hi := range mixedTypes {
				for _, bounds := range []bool{true, false} {
					low, high := mixedOperand{lo, bounds}, mixedOperand{hi, bounds}
					// Bounds that are both values: a wrong type, or two types, is static.
					if !val.ordered() || !low.ordered() || !high.ordered() || (!bounds && lo.name != hi.name) {
						continue
					}

					out = append(out, val.text("z")+" BETWEEN "+low.text("y")+" AND "+high.text("x"))
				}
			}
		}
	}

	return out
}

func TestE2E_MixedTypeComparisons(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
		ctx := context.Background()
		fuzzSetup(ctx, t, client, mixedItem())

		table, key := fuzzTable, fuzzKey("a", "1")

		var out strings.Builder

		for _, text := range mixedCases() {
			values := operandValues(text)

			scan, err := client.Scan(ctx, &dynamodb.ScanInput{
				TableName: &table, FilterExpression: aws.String(text), ExpressionAttributeValues: values,
			})

			scanAnswer := fuzzErrString(err)
			if err == nil {
				scanAnswer = fmt.Sprintf("count=%d", scan.Count)
			}

			queryValues := map[string]dynamodbtypes.AttributeValue{":p": fzS("a")}
			for k, v := range values {
				queryValues[k] = v
			}

			query, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: aws.String("pk = :p"), FilterExpression: aws.String(text), ExpressionAttributeValues: queryValues,
			})

			queryAnswer := fuzzErrString(err)
			if err == nil {
				queryAnswer = fmt.Sprintf("count=%d", query.Count)
			}

			_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: &table, Item: mixedItem(), ConditionExpression: aws.String(text), ExpressionAttributeValues: values,
			})
			putAnswer := fuzzErrString(err)

			_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: &table, Key: key, UpdateExpression: aws.String("REMOVE zz"), ConditionExpression: aws.String(text), ExpressionAttributeValues: values,
			})
			updateAnswer := fuzzErrString(err)

			_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				ConditionCheck: &dynamodbtypes.ConditionCheck{TableName: &table, Key: key, ConditionExpression: aws.String(text), ExpressionAttributeValues: values},
			}}})
			checkAnswer := fuzzErrString(err)

			_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: &table, Key: key, ConditionExpression: aws.String(text), ExpressionAttributeValues: values,
			})
			deleteAnswer := fuzzErrString(err)

			if err == nil {
				// The condition held: the item is gone, put it back for the next text.
				_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: mixedItem()})
				if err != nil {
					t.Fatalf("put back: %v", err)
				}
			}

			fmt.Fprintf(&out, "%s | scan %s | query %s | put %s | update %s | check %s | delete %s\n",
				text, scanAnswer, queryAnswer, putAnswer, updateAnswer, checkAnswer, deleteAnswer)
		}

		return out.String()
	})
}
