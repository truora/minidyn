package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// Parity for what DynamoDB rejects in an expression without reading an item (#338): a function
// that is not one (names are case sensitive), a function used where it is not allowed (a number
// or an update function as a condition, a condition as an operand, a condition function or size
// in an update, an update function in a condition, list_append inside a sum or another function)
// and a reserved word at any step of a path (a.name). Local walks the expression once, from left
// to right, a call before its operands, and stops at the first problem; a literal list index
// above the range is one more of them. That walk comes after the syntax and before the
// placeholders and the operand counts. Every text is sent on an empty table, where no expression
// is ever evaluated, and on a table that holds an item, to each operation that reads the kind of
// expression. The comparison is of the whole message, the label of the expression included.
//
// The unused names and values of a PutItem, an UpdateItem and a DeleteItem come after the
// expression's problem on both engines (TestE2E_StaticExpressionChecksBeforeUnusedPlaceholders,
// #243). Not compared here: a function with the wrong number of operands relative to an undefined placeholder
// (Local reads them in text order in a condition and from the last action in an update: #338
// finding), and the type of an operand (`size(size(a))`, `attribute_exists(size(a))`).

// staticConditions are conditions DynamoDB rejects for a function or a reserved word.
var staticConditions = []string{
	// a function that is not one
	"foo(a)", "a = foo(b)", "SIZE(a) = :v", "Contains(a, :v)", "attribute_exists(foo(a))", "foo(attribute_exists(a))", "foo(a, b)",
	// a function used where it is not allowed
	"size(a)", "NOT size(a)", "a = :v AND size(b)", "a = :v OR (n = :w AND size(c))", "(size(a))", "size(a, b)",
	"contains(a, :v) = :v", "attribute_exists(a) = :v", "a = attribute_exists(b)", "a BETWEEN contains(b, :v) AND :v",
	"a BETWEEN :v AND contains(b, :v)", "contains(b, :v) BETWEEN :v AND :v", "a IN (size(b), contains(b, :v))",
	"contains(a, :v) IN (:v)", "attribute_exists(attribute_exists(a))", "contains(a, attribute_exists(b))",
	"begins_with(a, contains(b, :v))", "size(contains(a, :v)) = :v",
	"if_not_exists(a, :v)", "a = if_not_exists(b, :v)", "list_append(a, :v)", "a = list_append(a, :v)", "a = :v AND if_not_exists(a, :v)",
	// a reserved word at any step of a path, in any case
	"name = :v", "NAME = :v", "a.name = :v", "a.NAME = :v", "a[0].name = :v", "a.b[1].c.name = :v", "a.table = :v", "a.timestamp = :v",
	"size(name) = :v", "attribute_type(a, name)", "contains(a, name)", "a IN (name, :v)", "a BETWEEN :v AND name",
	"NOT (a = :v OR a.status = :v)", "a = :v OR name = :v", "attribute_exists(a.b[0].table)",
}

// staticConditionOrder are conditions with several problems, or one problem and a placeholder, an
// operand count or a syntax error: the first in the text wins, and the walk comes before the
// placeholders, after the syntax. :x is not declared, nor is #m.
var staticConditionOrder = []string{
	"foo(a) AND size(b)", "size(a) AND foo(b)", "attribute_exists(b) = foo(a)", "foo(a) = attribute_exists(b)",
	"contains(foo(a), :v) = :v", "contains(a, :v) = name", "name = contains(a, :v)", "attribute_exists(b) = if_not_exists(b, :v)",
	"if_not_exists(a, :v) AND foo(a)", "foo(a) AND if_not_exists(a, :v)", "name = :v AND foo(a)", "foo(a) AND name = :v",
	"foo(a) AND a[2147483648] = :v", "a[2147483648] = :v AND foo(a)", "name = :v AND a[2147483648] = :v",
	"foo(a) AND b = :x", "size(a) AND b = :x", "name = :x", "foo(#m) = :v", "name = :v AND #m = :v", "if_not_exists(a, :x)", "a.name = :x",
	"size(a, b) = :v AND foo(a)", "size(a, b) = :v AND name = :v", "attribute_exists(a, b) AND name = :v",
	"foo(a) AND a = = :v", "name = :v AND a[x] = :v", "foo(a) AND",
}

// staticConditionsAccepted are texts DynamoDB takes: size is a number, the others are conditions,
// a placeholder is no reserved word, nor is size.
var staticConditionsAccepted = []string{
	"size(a) = :w", "size(a) IN (:w)", "a BETWEEN :v AND size(b)", "(size(a)) = :w", "size(a) > :w AND NOT contains(a, :v)",
	"begins_with(a, :v) AND attribute_not_exists(b)", "size = :w AND attribute_exists(size)", "#n.a = :v AND a.#n = :v",
	"a[2147483647] = :v",
}

var staticUpdates = []string{
	"SET a = foo(:v)", "SET a = SIZE(a)", "SET a = If_Not_Exists(a, :v)", "SET a = list_append(foo(a), :v)",
	"SET a = size(a)", "SET a = (size(a))", "SET a = attribute_exists(b)", "SET a = contains(b, :v)",
	"SET a = if_not_exists(b, size(a))", "SET a = size(a) + :w", "SET a = :w + size(a)", "SET a = size(a, b)",
	"SET a = attribute_exists(foo(a))", "SET a = size(a) + foo(a)", "SET a = foo(a) + size(a)",
	"SET a = list_append(a, :v) + :w", "SET a = :w + list_append(a, :v)", "SET a = list_append(a, :v) - :w",
	"SET a = (list_append(a, :v) + :w)", "SET a = (list_append(a, :v)) + :w", "SET a = list_append(list_append(a, :v), :v)",
	"SET a = list_append(a, list_append(a, :v))", "SET a = if_not_exists(b, list_append(c, :v))",
	"SET a = if_not_exists(a, (list_append(a, :v)))", "SET a = if_not_exists(a, :v) + list_append(a, :v)",
	"SET a = list_append(a, :v) + size(a)",
	"SET name = :v", "SET a.name = :v", "SET a[1].name = :v", "REMOVE status", "REMOVE a.b[1].name", "ADD name :w", "ADD a.name :w",
	"DELETE a.name :v", "SET a = if_not_exists(name, :v)", "SET a = if_not_exists(a.name, :v)", "SET a = :v, name = :v",
	"SET name = :v, a = foo(:v)", "SET a = foo(:v), name = :v", "SET a = foo(a) REMOVE a.name", "REMOVE a.name SET a = foo(a)",
}

var staticUpdateOrder = []string{
	"SET name = :x", "SET a = foo(:x)", "SET a = :x, b = foo(:v)", "SET a = size(a, b), b = :x", "SET a = if_not_exists(a) REMOVE a.name",
	"SET a = foo(a) REMOVE a[x]", "SET a = foo(:v), b[2147483648] = :v", "SET b[2147483648] = :v, a = foo(:v)", "SET a = list_append(a, :v) + :x",
}

var staticUpdatesAccepted = []string{
	"SET size = :w REMOVE n", "SET a = if_not_exists(b, if_not_exists(c, :v))", "SET a = (if_not_exists(a, :v))",
	"SET a = if_not_exists(b, :v), c.#n = :v", "REMOVE size ADD n :w",
}

// staticUpdateConditions are an update and a condition for one UpdateItem, joined by " || ": the
// update is checked in full before the condition.
var staticUpdateConditions = []string{
	"SET a = :v || foo(a)", "SET a = :x || foo(a)", "SET a = foo(:v) || foo(a)", "SET a = foo(:v) || a = = :v", "SET a = :x || a = = :v",
	"SET a = :v || a = = :v", "SET a = size(:v) || name = :v", "SET a = :v || name = :x", "SET a = :v || foo(a) AND b = :x",
	"SET a.name = :v || a = = :v", "SET a = if_not_exists(b) || size(a)", "SET a = if_not_exists(b) || name = :v",
	"REMOVE a.name || size(a)", "REMOVE a || size(a)", "SET a = size(a) || size(a)", "SET a = :v || size(a)",
}

var staticProjections = []string{
	"name", "a.name", "a, name", "a[0].name", "status, #n", "#m, name", "a.NAME", "a, b.status.c", "a[2147483648], name",
	"name, a[2147483648]", "name, foo", "a.b[1].c.table",
}

var staticProjectionsAccepted = []string{"a, b.c[0], #n.d", "size, a.size", "n"}

// staticKeyConditions are key conditions for the table (hash pk, range sk), whose functions and
// reserved words are checked before the shape of the condition.
var staticKeyConditions = []string{
	"pk = :v AND name = :v", "pk = :v AND a.name = :v", "name = :v AND pk = :v", "pk = :v AND foo(sk)", "foo(pk) AND pk = :v",
	"pk = :v AND size(sk)", "pk = :v AND NOT size(sk)", "pk = :v AND if_not_exists(sk, :v)", "pk = :v AND sk = :v AND foo(a)", "foo(a)",
	"name = :v", "pk = :v AND begins_with(name, :v)", "pk = :v AND begins_with(sk, foo(a))", "pk = :v AND begins_with(sk, contains(a, :v))",
	"pk = :v AND foo(a) AND a[2147483648] = :v", "pk = :v AND a[2147483648] = :v AND foo(a)", "pk = :v AND size(sk, sk) = :v AND name = :v",
	"pk = :v AND contains(sk, :v)", "pk = :v AND attribute_exists(sk)", "pk = :v AND size(sk) = :v", "pk = :v AND sk = :v AND a.status = :v",
}

// withUnusedPlaceholders adds a name and a value that no expression uses to what the text needs.
func withUnusedPlaceholders(text string) (map[string]string, map[string]dynamodbtypes.AttributeValue) {
	names := map[string]string{"#zz": "zz"}
	for k, v := range syntaxNames(text) {
		names[k] = v
	}

	values := map[string]dynamodbtypes.AttributeValue{":zz": fzS("zz")}
	for k, v := range syntaxValues(text) {
		values[k] = v
	}

	return names, values
}

// A write with a static problem in its expression (a function that is not one, one used where it
// is not allowed, a reserved word) and a name and a value no expression uses reports the problem of
// the expression, as DynamoDB does (#243).
func TestE2E_StaticExpressionChecksBeforeUnusedPlaceholders(t *testing.T) {
	table, key := fuzzTable, fuzzKey("a", "1")
	optional := func(s string) *string { return &s }

	conditionLists := [][]string{staticConditions, staticConditionOrder}

	conditions := map[string]func(ctx context.Context, client *dynamodb.Client, text string) error{
		"PutItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			names, values := withUnusedPlaceholders(text)
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: &table, Item: key, ConditionExpression: optional(text), ExpressionAttributeValues: values, ExpressionAttributeNames: names,
			})

			return err
		},
		"DeleteItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			names, values := withUnusedPlaceholders(text)
			_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: &table, Key: key, ConditionExpression: optional(text), ExpressionAttributeValues: values, ExpressionAttributeNames: names,
			})

			return err
		},
		"UpdateItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			names, values := withUnusedPlaceholders(text)
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: &table, Key: key, UpdateExpression: optional("REMOVE zz"), ConditionExpression: optional(text),
				ExpressionAttributeValues: values, ExpressionAttributeNames: names,
			})

			return err
		},
	}

	for name, send := range conditions {
		t.Run(name, func(t *testing.T) { RunE2E(t, staticTexts(false, conditionLists, send)) })
	}

	t.Run("UpdateItem", func(t *testing.T) {
		RunE2E(t, staticTexts(false, [][]string{staticUpdates, staticUpdateOrder},
			func(ctx context.Context, client *dynamodb.Client, text string) error {
				names, values := withUnusedPlaceholders(text)
				_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName: &table, Key: key, UpdateExpression: optional(text), ExpressionAttributeValues: values, ExpressionAttributeNames: names,
				})

				return err
			}))
	})
}

// staticTexts runs every text of the lists with send, on a table with or without an item, and
// lists what each answered.
func staticTexts(withItem bool, lists [][]string, send func(ctx context.Context, client *dynamodb.Client, text string) error) func(t *testing.T, client *dynamodb.Client) string {
	return func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()
		ctx := context.Background()

		var items []map[string]dynamodbtypes.AttributeValue

		if withItem {
			item := fuzzKey("a", "1")
			item["n"] = fzN("1")
			item["size"] = fzN("1")
			items = append(items, item)
		}

		fuzzSetup(ctx, t, client, items...)

		var out strings.Builder

		for _, list := range lists {
			for _, text := range list {
				fmt.Fprintf(&out, "%q: %s\n", text, fuzzErrString(send(ctx, client, text)))
			}
		}

		return out.String()
	}
}

func TestE2E_StaticExpressionChecks(t *testing.T) {
	table, key := fuzzTable, fuzzKey("a", "1")
	optional := func(s string) *string { return &s }

	conditionLists := [][]string{staticConditions, staticConditionOrder, staticConditionsAccepted}

	conditions := map[string]func(ctx context.Context, client *dynamodb.Client, text string) error{
		"PutItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: &table, Item: key, ConditionExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"DeleteItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: &table, Key: key, ConditionExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"UpdateItemCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: &table, Key: key, UpdateExpression: optional("REMOVE zz"), ConditionExpression: optional(text),
				ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"TransactConditionCheck": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				ConditionCheck: &dynamodbtypes.ConditionCheck{
					TableName: &table, Key: key, ConditionExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
				},
			}}})

			return err
		},
		"TransactPutCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				Put: &dynamodbtypes.Put{
					TableName: &table, Item: key, ConditionExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
				},
			}}})

			return err
		},
		"TransactDeleteCondition": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				Delete: &dynamodbtypes.Delete{
					TableName: &table, Key: key, ConditionExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
				},
			}}})

			return err
		},
		"ScanFilter": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.Scan(ctx, &dynamodb.ScanInput{
				TableName: &table, FilterExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"QueryFilter": func(ctx context.Context, client *dynamodb.Client, text string) error {
			values := syntaxValues(text)
			if values == nil {
				values = map[string]dynamodbtypes.AttributeValue{}
			}

			values[":p"] = fzS("a")

			_, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: optional("pk = :p"), FilterExpression: optional(text),
				ExpressionAttributeValues: values, ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
	}

	for name, send := range conditions {
		for _, withItem := range []bool{false, true} {
			t.Run(name+itemSuffix(withItem), func(t *testing.T) {
				RunE2E(t, staticTexts(withItem, conditionLists, send))
			})
		}
	}

	updateLists := [][]string{staticUpdates, staticUpdateOrder, staticUpdatesAccepted}

	updates := map[string]func(ctx context.Context, client *dynamodb.Client, text string) error{
		"UpdateItem": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: &table, Key: key, UpdateExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
			})

			return err
		},
		"TransactUpdate": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				Update: &dynamodbtypes.Update{
					TableName: &table, Key: key, UpdateExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
				},
			}}})

			return err
		},
	}

	for name, send := range updates {
		for _, withItem := range []bool{false, true} {
			t.Run(name+itemSuffix(withItem), func(t *testing.T) {
				RunE2E(t, staticTexts(withItem, updateLists, send))
			})
		}
	}

	updateAndCondition := func(ctx context.Context, client *dynamodb.Client, text string) error {
		update, condition, _ := strings.Cut(text, " || ")

		_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: &table, Key: key, UpdateExpression: optional(update), ConditionExpression: optional(condition),
			ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
		})

		return err
	}

	for _, withItem := range []bool{false, true} {
		t.Run("UpdateItemUpdateThenCondition"+itemSuffix(withItem), func(t *testing.T) {
			RunE2E(t, staticTexts(withItem, [][]string{staticUpdateConditions}, updateAndCondition))
		})
	}

	projectionLists := [][]string{staticProjections, staticProjectionsAccepted}

	projections := map[string]func(ctx context.Context, client *dynamodb.Client, text string) error{
		"GetItem": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: key, ProjectionExpression: optional(text), ExpressionAttributeNames: syntaxNames(text)})

			return err
		},
		"BatchGetItem": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				table: {Keys: []map[string]dynamodbtypes.AttributeValue{key}, ProjectionExpression: optional(text), ExpressionAttributeNames: syntaxNames(text)},
			}})

			return err
		},
		"TransactGetItems": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{{
				Get: &dynamodbtypes.Get{TableName: &table, Key: key, ProjectionExpression: optional(text), ExpressionAttributeNames: syntaxNames(text)},
			}}})

			return err
		},
		"ScanProjection": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: &table, ProjectionExpression: optional(text), ExpressionAttributeNames: syntaxNames(text)})

			return err
		},
		"QueryProjection": func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: optional("pk = :p"), ProjectionExpression: optional(text),
				ExpressionAttributeNames:  syntaxNames(text),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":p": fzS("a")},
			})

			return err
		},
	}

	for name, send := range projections {
		for _, withItem := range []bool{false, true} {
			t.Run(name+itemSuffix(withItem), func(t *testing.T) {
				RunE2E(t, staticTexts(withItem, projectionLists, send))
			})
		}
	}

	queryKey := func(ctx context.Context, client *dynamodb.Client, text string) error {
		_, err := client.Query(ctx, &dynamodb.QueryInput{
			TableName: &table, KeyConditionExpression: optional(text), ExpressionAttributeValues: syntaxValues(text), ExpressionAttributeNames: syntaxNames(text),
		})

		return err
	}

	for _, withItem := range []bool{false, true} {
		t.Run("QueryKeyCondition"+itemSuffix(withItem), func(t *testing.T) {
			RunE2E(t, staticTexts(withItem, [][]string{staticKeyConditions}, queryKey))
		})
	}

	// A Query or a Scan reports the problem of an expression ahead of the names and values the
	// request declares and no expression uses.
	unusedPlaceholders := func(text string) (map[string]string, map[string]dynamodbtypes.AttributeValue) {
		values := syntaxValues(text)
		if values == nil {
			values = map[string]dynamodbtypes.AttributeValue{}
		}

		values[":u"] = fzS("u")

		return map[string]string{"#u": "u"}, values
	}

	staticBeforeUnused := []string{"foo(a)", "size(a)", "a.name = :v", "name = :v", "a[2147483648] = :v", "contains(a, :v) = :v", "a = = :v"}

	t.Run("ScanFilterBeforeUnusedPlaceholders", func(t *testing.T) {
		RunE2E(t, staticTexts(true, [][]string{staticBeforeUnused}, func(ctx context.Context, client *dynamodb.Client, text string) error {
			names, values := unusedPlaceholders(text)

			_, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: &table, FilterExpression: optional(text), ExpressionAttributeNames: names, ExpressionAttributeValues: values})

			return err
		}))
	})

	t.Run("QueryKeyConditionBeforeUnusedPlaceholders", func(t *testing.T) {
		RunE2E(t, staticTexts(true, [][]string{{"pk = :v AND foo(sk)", "pk = :v AND size(sk)", "pk = :v AND a.name = :v", "foo(a)"}}, func(ctx context.Context, client *dynamodb.Client, text string) error {
			names, values := unusedPlaceholders(text)

			_, err := client.Query(ctx, &dynamodb.QueryInput{TableName: &table, KeyConditionExpression: optional(text), ExpressionAttributeNames: names, ExpressionAttributeValues: values})

			return err
		}))
	})

	t.Run("ScanProjectionBeforeUnusedNames", func(t *testing.T) {
		RunE2E(t, staticTexts(true, [][]string{{"a.name", "name", "a[2147483648], name"}}, func(ctx context.Context, client *dynamodb.Client, text string) error {
			_, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: &table, ProjectionExpression: optional(text), ExpressionAttributeNames: map[string]string{"#u": "u"}})

			return err
		}))
	})
}

func itemSuffix(withItem bool) string {
	if withItem {
		return "WithItem"
	}

	return "Empty"
}

// CONVERT is on the list of reserved words in the DynamoDB documentation, and DynamoDB Local does
// not reject it, as a name or at any step of a path (the other 571 words of the list are rejected
// by both). minidyn follows the documentation (D1), listed in e2e/README.md.
func TestE2E_ConvertIsReservedOnlyInMinidyn(t *testing.T) {
	run := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()
		ctx := context.Background()

		fuzzSetup(ctx, t, client)

		table := fuzzTable
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: &table, Item: fuzzKey("a", "1"),
			ConditionExpression:       aws.String("a.convert = :v"),
			ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": fzS("x")},
		})

		return fuzzErrString(err)
	}

	t.Run("minidyn", func(t *testing.T) {
		require.Contains(t, run(t, newTracedSDKClient(t, setupMinidynEndpoint(t), &traceRecorder{})),
			"Invalid ConditionExpression: Attribute name is a reserved keyword; reserved keyword: convert")
	})

	t.Run("dynamodb-local", func(t *testing.T) {
		require.Contains(t, run(t, newTracedSDKClient(t, setupDynamoDBLocalEndpoint(t), &traceRecorder{})), "ConditionalCheckFailedException")
	})
}
