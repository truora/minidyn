package e2e

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The documented limits of the expression parameters (an expression is at most 4096 bytes, a
// placeholder 255, the names and the values 2 MiB each) and the text of an empty placeholder key
// (#140, #362), on every operation that takes expressions. Each case is sent to minidyn and to
// DynamoDB Local, whose answers must be equal.

type limParts struct {
	names  map[string]string
	values map[string]dynamodbtypes.AttributeValue
	cond   string // condition, filter and key condition of the operation
	update string
	proj   string
}

func limOptional(s string) *string {
	if s == "" {
		return nil
	}

	return aws.String(s)
}

func limStr(v string) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberS{Value: v}
}

func limPad(base string, extra int) string { return base + strings.Repeat(" ", extra) }

// limOps are the operations a case can use; the table is the pokemon one, keyed by id.
func limOps() map[string]func(ctx context.Context, client *dynamodb.Client, p limParts) error {
	key := map[string]dynamodbtypes.AttributeValue{"id": limStr("p1")}
	tx := func(ctx context.Context, client *dynamodb.Client, item dynamodbtypes.TransactWriteItem) error {
		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{item}})

		return err
	}
	table := aws.String(parityPokemonTable)

	return map[string]func(ctx context.Context, client *dynamodb.Client, p limParts) error{
		"Put": func(ctx context.Context, client *dynamodb.Client, p limParts) error {
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: key, ConditionExpression: limOptional(p.cond), ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values})

			return err
		},
		"Update": func(ctx context.Context, client *dynamodb.Client, p limParts) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: table, Key: key, UpdateExpression: limOptional(p.update), ConditionExpression: limOptional(p.cond), ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values})

			return err
		},
		"Delete": func(ctx context.Context, client *dynamodb.Client, p limParts) error {
			_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: map[string]dynamodbtypes.AttributeValue{"id": limStr("none")}, ConditionExpression: limOptional(p.cond), ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values})

			return err
		},
		"Get": func(ctx context.Context, client *dynamodb.Client, p limParts) error {
			_, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key, ProjectionExpression: limOptional(p.proj), ExpressionAttributeNames: p.names})

			return err
		},
		"Query": func(ctx context.Context, client *dynamodb.Client, p limParts) error {
			values := map[string]dynamodbtypes.AttributeValue{":k": limStr("p1")}
			maps.Copy(values, p.values)

			_, err := client.Query(ctx, &dynamodb.QueryInput{TableName: table, KeyConditionExpression: aws.String("id = :k"), FilterExpression: limOptional(p.cond), ProjectionExpression: limOptional(p.proj), ExpressionAttributeNames: p.names, ExpressionAttributeValues: values})

			return err
		},
		"QueryKeyCondition": func(ctx context.Context, client *dynamodb.Client, p limParts) error {
			_, err := client.Query(ctx, &dynamodb.QueryInput{TableName: table, KeyConditionExpression: limOptional(p.cond), ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values})

			return err
		},
		"Scan": func(ctx context.Context, client *dynamodb.Client, p limParts) error {
			_, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: table, FilterExpression: limOptional(p.cond), ProjectionExpression: limOptional(p.proj), ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values})

			return err
		},
		"BatchGet": func(ctx context.Context, client *dynamodb.Client, p limParts) error {
			_, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{parityPokemonTable: {Keys: []map[string]dynamodbtypes.AttributeValue{key}, ProjectionExpression: limOptional(p.proj), ExpressionAttributeNames: p.names}}})

			return err
		},
		"TransactGet": func(ctx context.Context, client *dynamodb.Client, p limParts) error {
			_, err := client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{{Get: &dynamodbtypes.Get{TableName: table, Key: key, ProjectionExpression: limOptional(p.proj), ExpressionAttributeNames: p.names}}}})

			return err
		},
		"TransactPut": func(ctx context.Context, client *dynamodb.Client, p limParts) error {
			return tx(ctx, client, dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: table, Item: key, ConditionExpression: limOptional(p.cond), ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values}})
		},
		"TransactUpdate": func(ctx context.Context, client *dynamodb.Client, p limParts) error {
			return tx(ctx, client, dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{TableName: table, Key: key, UpdateExpression: limOptional(p.update), ConditionExpression: limOptional(p.cond), ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values}})
		},
		"TransactDelete": func(ctx context.Context, client *dynamodb.Client, p limParts) error {
			return tx(ctx, client, dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: table, Key: key, ConditionExpression: limOptional(p.cond), ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values}})
		},
		"TransactCheck": func(ctx context.Context, client *dynamodb.Client, p limParts) error {
			return tx(ctx, client, dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{TableName: table, Key: key, ConditionExpression: limOptional(p.cond), ExpressionAttributeNames: p.names, ExpressionAttributeValues: p.values}})
		},
	}
}

type limCase struct {
	name  string
	op    string
	parts limParts
}

// runLimitCases sends every case to both engines, one table with an item p1 for all of them.
func runLimitCases(t *testing.T, cases []limCase) {
	t.Helper()

	ops := limOps()

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
				t.Helper()

				ctx := context.Background()
				parityCreatePokemonTable(ctx, t, client)
				parityCreatePokemon(ctx, t, client, parityPokemon{ID: "p1", Type: "fire", Name: "Charmander"})

				return errString(ops[tc.op](ctx, client, tc.parts))
			})
		})
	}
}

func TestE2E_ExpressionSizeLimit(t *testing.T) {
	big := func(base string) string { return limPad(base, 5000) }
	names := map[string]string{"#u": "x"}
	values := map[string]dynamodbtypes.AttributeValue{":u": limStr("x")}

	runLimitCases(t, []limCase{
		{"PutCondition", "Put", limParts{cond: big("attribute_exists(a)")}},
		{"PutConditionAtLimit", "Put", limParts{cond: limPad("attribute_not_exists(a)", 4096-23)}},
		{"PutConditionOverLimit", "Put", limParts{cond: limPad("attribute_not_exists(a)", 4097-23)}},
		{"PutConditionBeforeSyntax", "Put", limParts{cond: big("(((")}},
		{"PutConditionBeforeUndeclaredName", "Put", limParts{cond: big("attribute_exists(#n)")}},
		{"PutConditionBeforeUndefinedValue", "Put", limParts{cond: big("a = :v")}},
		{"PutConditionBeforeUnusedName", "Put", limParts{cond: big("attribute_exists(a)"), names: names}},
		{"PutConditionBeforeUnusedValue", "Put", limParts{cond: big("attribute_exists(a)"), values: values}},
		{"UpdateExpression", "Update", limParts{update: big("REMOVE a")}},
		{"UpdateExpressionAtLimit", "Update", limParts{update: limPad("REMOVE a", 4096-8)}},
		{"UpdateExpressionOverLimit", "Update", limParts{update: limPad("REMOVE a", 4097-8)}},
		{"UpdateExpressionBeforeConditionSyntax", "Update", limParts{update: big("REMOVE a"), cond: "((("}},
		{"UpdateSyntaxBeforeConditionSize", "Update", limParts{update: "SET", cond: big("attribute_exists(a)")}},
		{"UpdateUndefinedValueBeforeConditionSize", "Update", limParts{update: "SET a = :v", cond: big("attribute_exists(a)")}},
		{"UpdateConditionSize", "Update", limParts{update: "REMOVE a", cond: big("attribute_exists(a)")}},
		{"UpdateExpressionBeforeUnusedName", "Update", limParts{update: big("REMOVE a"), names: names}},
		{"DeleteCondition", "Delete", limParts{cond: big("attribute_exists(a)")}},
		{"GetProjection", "Get", limParts{proj: big("a")}},
		{"GetProjectionAtLimit", "Get", limParts{proj: limPad("a", 4095)}},
		{"GetProjectionOverLimit", "Get", limParts{proj: limPad("a", 4096)}},
		{"GetProjectionBeforeSyntax", "Get", limParts{proj: big("a,,")}},
		{"GetProjectionBeforeUnusedName", "Get", limParts{proj: big("a"), names: names}},
		{"ScanFilter", "Scan", limParts{cond: big("attribute_exists(a)")}},
		{"ScanFilterAtLimit", "Scan", limParts{cond: limPad("attribute_exists(a)", 4096-19)}},
		{"ScanFilterOverLimit", "Scan", limParts{cond: limPad("attribute_exists(a)", 4097-19)}},
		{"ScanProjection", "Scan", limParts{proj: big("a")}},
		{"ScanFilterBeforeProjection", "Scan", limParts{cond: big("attribute_exists(a)"), proj: big("a")}},
		{"ScanFilterSyntaxBeforeProjectionSize", "Scan", limParts{cond: "(((", proj: big("a")}},
		{"ScanFilterBeforeUnusedName", "Scan", limParts{cond: big("attribute_exists(a)"), names: names}},
		{"QueryFilter", "Query", limParts{cond: big("attribute_exists(a)")}},
		{"QueryProjection", "Query", limParts{proj: big("a")}},
		{"QueryFilterBeforeProjection", "Query", limParts{cond: big("attribute_exists(a)"), proj: big("a")}},
		{"QueryKeyCondition", "QueryKeyCondition", limParts{cond: big("id = :k"), values: map[string]dynamodbtypes.AttributeValue{":k": limStr("p1")}}},
		{"QueryKeyConditionBeforeSyntax", "QueryKeyCondition", limParts{cond: big("(((")}},
		{"BatchGetProjection", "BatchGet", limParts{proj: big("a")}},
		{"BatchGetProjectionBeforeUnusedName", "BatchGet", limParts{proj: big("a"), names: names}},
		{"TransactGetProjection", "TransactGet", limParts{proj: big("a")}},
		{"TransactGetProjectionBeforeUnusedName", "TransactGet", limParts{proj: big("a"), names: names}},
		{"TransactPutCondition", "TransactPut", limParts{cond: big("attribute_exists(a)")}},
		{"TransactPutConditionBeforeUnusedName", "TransactPut", limParts{cond: big("attribute_exists(a)"), names: names}},
		{"TransactUpdateExpression", "TransactUpdate", limParts{update: big("REMOVE a")}},
		{"TransactUpdateConditionSize", "TransactUpdate", limParts{update: "REMOVE a", cond: big("attribute_exists(a)")}},
		{"TransactDeleteCondition", "TransactDelete", limParts{cond: big("attribute_exists(a)")}},
		{"TransactCheckCondition", "TransactCheck", limParts{cond: big("attribute_exists(a)")}},
		{"TransactCheckConditionBeforeSyntax", "TransactCheck", limParts{cond: big("(((")}},
	})
}

// An empty key of ExpressionAttributeNames or ExpressionAttributeValues is worded "The expression
// attribute map contains an empty key;" (#362). A Get has no values.
func TestE2E_EmptyPlaceholderKey(t *testing.T) {
	cond, upd, proj := "attribute_exists(a)", "REMOVE a", "a"
	emptyNames := map[string]string{"": "x"}
	emptyValues := map[string]dynamodbtypes.AttributeValue{"": limStr("x")}

	runLimitCases(t, []limCase{
		{"PutNames", "Put", limParts{cond: cond, names: emptyNames}},
		{"PutValues", "Put", limParts{cond: cond, values: emptyValues}},
		{"PutNamesWithoutExpression", "Put", limParts{names: emptyNames}},
		{"PutNamesAndValues", "Put", limParts{cond: cond, names: emptyNames, values: emptyValues}},
		{"PutNamesBeforeBadValueKey", "Put", limParts{cond: cond, names: emptyNames, values: map[string]dynamodbtypes.AttributeValue{"a-b": limStr("x")}}},
		{"PutBadNameKeyBeforeValues", "Put", limParts{cond: cond, names: map[string]string{"a-b": "x"}, values: emptyValues}},
		{"PutValuesBeforeUnusedName", "Put", limParts{cond: cond, names: map[string]string{"#u": "x"}, values: emptyValues}},
		{"PutNamesBeforeSyntax", "Put", limParts{cond: "(((", names: emptyNames}},
		{"PutNamesBeforeSize", "Put", limParts{cond: limPad(cond, 5000), names: emptyNames}},
		{"UpdateNames", "Update", limParts{update: upd, names: emptyNames}},
		{"UpdateValues", "Update", limParts{update: upd, values: emptyValues}},
		{"UpdateNamesWithoutExpression", "Update", limParts{names: emptyNames}},
		{"DeleteNames", "Delete", limParts{cond: cond, names: emptyNames}},
		{"DeleteValues", "Delete", limParts{cond: cond, values: emptyValues}},
		{"GetNames", "Get", limParts{proj: proj, names: emptyNames}},
		{"GetNamesWithoutProjection", "Get", limParts{names: emptyNames}},
		{"QueryNames", "Query", limParts{cond: cond, names: emptyNames}},
		{"QueryValues", "Query", limParts{cond: cond, values: emptyValues}},
		{"QueryKeyConditionValues", "QueryKeyCondition", limParts{cond: "id = :k", values: map[string]dynamodbtypes.AttributeValue{"": limStr("x"), ":k": limStr("p1")}}},
		{"ScanNames", "Scan", limParts{cond: cond, names: emptyNames}},
		{"ScanValues", "Scan", limParts{cond: cond, values: emptyValues}},
		{"ScanNamesProjection", "Scan", limParts{proj: proj, names: emptyNames}},
		{"ScanValuesWithoutFilter", "Scan", limParts{proj: proj, values: emptyValues}},
		{"BatchGetNames", "BatchGet", limParts{proj: proj, names: emptyNames}},
		{"BatchGetNamesWithoutProjection", "BatchGet", limParts{names: emptyNames}},
		{"TransactGetNames", "TransactGet", limParts{proj: proj, names: emptyNames}},
		{"TransactPutNames", "TransactPut", limParts{cond: cond, names: emptyNames}},
		{"TransactPutValues", "TransactPut", limParts{cond: cond, values: emptyValues}},
		{"TransactUpdateNames", "TransactUpdate", limParts{update: upd, names: emptyNames}},
		{"TransactUpdateValues", "TransactUpdate", limParts{update: upd, values: emptyValues}},
		{"TransactDeleteNames", "TransactDelete", limParts{cond: cond, names: emptyNames}},
		{"TransactDeleteValues", "TransactDelete", limParts{cond: cond, values: emptyValues}},
		{"TransactCheckNames", "TransactCheck", limParts{cond: cond, names: emptyNames}},
		{"TransactCheckValues", "TransactCheck", limParts{cond: cond, values: emptyValues}},
	})
}

// A placeholder is at most 255 bytes long, its # or : included. Only the names' text says the size.
func TestE2E_PlaceholderKeyLength(t *testing.T) {
	name := func(n int) string { return "#" + strings.Repeat("a", n-1) }
	value := func(n int) string { return ":" + strings.Repeat("a", n-1) }
	vals := func(k string) map[string]dynamodbtypes.AttributeValue {
		return map[string]dynamodbtypes.AttributeValue{k: limStr("x")}
	}

	runLimitCases(t, []limCase{
		{"PutName255", "Put", limParts{cond: "attribute_not_exists(" + name(255) + ")", names: map[string]string{name(255): "x"}}},
		{"PutName256", "Put", limParts{cond: "attribute_not_exists(" + name(256) + ")", names: map[string]string{name(256): "x"}}},
		{"PutName300Unused", "Put", limParts{cond: "attribute_not_exists(a)", names: map[string]string{name(300): "x"}}},
		{"PutValue255", "Put", limParts{cond: "a = " + value(255), values: vals(value(255))}},
		{"PutValue256", "Put", limParts{cond: "a = " + value(256), values: vals(value(256))}},
		{"UpdateName256", "Update", limParts{update: "REMOVE " + name(256), names: map[string]string{name(256): "x"}}},
		{"GetName256", "Get", limParts{proj: name(256), names: map[string]string{name(256): "x"}}},
		{"ScanName256", "Scan", limParts{cond: "attribute_exists(" + name(256) + ")", names: map[string]string{name(256): "x"}}},
		{"ScanValue256", "Scan", limParts{cond: "a = " + value(256), values: vals(value(256))}},
		{"QueryValue256", "Query", limParts{cond: "a = " + value(256), values: vals(value(256))}},
		{"BatchGetName256", "BatchGet", limParts{proj: name(256), names: map[string]string{name(256): "x"}}},
		{"TransactPutName256", "TransactPut", limParts{cond: "attribute_exists(" + name(256) + ")", names: map[string]string{name(256): "x"}}},
		{"TransactCheckValue256", "TransactCheck", limParts{cond: "a = " + value(256), values: vals(value(256))}},
	})
}

// ExpressionAttributeNames and ExpressionAttributeValues are at most 2 MiB each, a key counted with
// its value.
func TestE2E_ExpressionAttributesSize(t *testing.T) {
	// 33 names of 65535 bytes are over 2 MiB. Each is used, in order.
	names := func(n int) (map[string]string, string) {
		m := make(map[string]string, n)
		for i := range n {
			m[fmt.Sprintf("#a%02d", i)] = fmt.Sprintf("%05d", i) + strings.Repeat("a", 65530)
		}

		keys := slices.Sorted(maps.Keys(m))

		return m, strings.Join(keys, ",")
	}
	big, bigProj := names(33)
	bigExists := "attribute_exists(" + strings.ReplaceAll(bigProj, ",", ") AND attribute_exists(") + ")"
	bigRemove := "REMOVE " + strings.ReplaceAll(bigProj, ",", ", ")
	value := func(n int) map[string]dynamodbtypes.AttributeValue {
		return map[string]dynamodbtypes.AttributeValue{":v": limStr(strings.Repeat("x", n))}
	}
	over := 2*1024*1024 - 1

	runLimitCases(t, []limCase{
		{"PutValues", "Put", limParts{cond: "a = :v", values: value(over)}},
		{"UpdateValues", "Update", limParts{update: "SET a = :v", values: value(over)}},
		{"DeleteValues", "Delete", limParts{cond: "a = :v", values: value(over)}},
		{"ScanValues", "Scan", limParts{cond: "a = :v", values: value(over)}},
		{"QueryValues", "Query", limParts{cond: "a = :v", values: value(over)}},
		{"TransactPutValues", "TransactPut", limParts{cond: "a = :v", values: value(over)}},
		{"TransactUpdateValues", "TransactUpdate", limParts{update: "SET a = :v", values: value(over)}},
		{"TransactCheckValues", "TransactCheck", limParts{cond: "a = :v", values: value(over)}},
		{"PutNames", "Put", limParts{cond: bigExists, names: big}},
		{"UpdateNames", "Update", limParts{update: bigRemove, names: big}},
		{"DeleteNames", "Delete", limParts{cond: bigExists, names: big}},
		{"GetNames", "Get", limParts{proj: bigProj, names: big}},
		{"ScanNames", "Scan", limParts{cond: bigExists, names: big}},
		{"QueryNames", "Query", limParts{cond: bigExists, names: big}},
		{"BatchGetNames", "BatchGet", limParts{proj: bigProj, names: big}},
		{"TransactGetNames", "TransactGet", limParts{proj: bigProj, names: big}},
		{"TransactPutNames", "TransactPut", limParts{cond: bigExists, names: big}},
		{"PutNamesBeforeValues", "Put", limParts{cond: bigExists + " AND a = :v", names: big, values: value(over)}},
		{"PutValuesBeforeSyntax", "Put", limParts{cond: "((( :v", values: value(over)}},
		{"PutInvalidNumberBeforeValues", "Put", limParts{cond: "a = :v AND b = :n", values: map[string]dynamodbtypes.AttributeValue{":v": limStr(strings.Repeat("x", over)), ":n": &dynamodbtypes.AttributeValueMemberN{Value: "x"}}}},
	})
}

// DynamoDB Local rejects an expression whose text, names and values together are over 1 MiB, with
// the text of an expression over 4096 bytes but no size. The documentation gives all the
// substitution variables 2 MB and says nothing of 1 MiB, so minidyn follows the documentation
// (D1, e2e/README.md "Intentional divergences", #140).
func TestE2E_ExpressionSubstitutionVariablesOver1MiB(t *testing.T) {
	value := map[string]dynamodbtypes.AttributeValue{":v": limStr(strings.Repeat("x", 1200000))}
	scan := func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()

		ctx := context.Background()
		parityCreatePokemonTable(ctx, t, client)

		_, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(parityPokemonTable), FilterExpression: aws.String("a = :v"), ExpressionAttributeValues: value})

		return errString(err)
	}

	defOnEach(t, nil, scan,
		equals("<nil>"),
		contains("Invalid FilterExpression: Expression size has exceeded the maximum allowed size;"),
	)
}

// An expression of whitespace only is blank to DynamoDB, whatever its length (#140).
func TestE2E_BlankExpressionOverLimit(t *testing.T) {
	blank := strings.Repeat(" ", 5000)
	names := map[string]string{"#a": "x"}

	runLimitCases(t, []limCase{
		{"PutCondition", "Put", limParts{cond: blank}},
		{"PutConditionWithNames", "Put", limParts{cond: blank, names: names}},
		{"UpdateExpression", "Update", limParts{update: blank}},
		{"UpdateConditionWithUpdate", "Update", limParts{update: "REMOVE a", cond: blank}},
		{"DeleteCondition", "Delete", limParts{cond: blank}},
		{"DeleteConditionWithNames", "Delete", limParts{cond: blank, names: names}},
		{"GetProjection", "Get", limParts{proj: blank}},
		{"GetProjectionWithNames", "Get", limParts{proj: blank, names: names}},
		{"ScanFilter", "Scan", limParts{cond: blank}},
		{"ScanProjection", "Scan", limParts{proj: blank}},
		{"ScanFilterWithNames", "Scan", limParts{cond: blank, names: names}},
		{"QueryFilter", "Query", limParts{cond: blank}},
		{"QueryProjection", "Query", limParts{proj: blank}},
		{"QueryKeyCondition", "QueryKeyCondition", limParts{cond: blank}},
		{"BatchGetProjection", "BatchGet", limParts{proj: blank}},
		{"BatchGetProjectionWithNames", "BatchGet", limParts{proj: blank, names: names}},
		{"TransactGetProjection", "TransactGet", limParts{proj: blank}},
		{"TransactGetProjectionWithNames", "TransactGet", limParts{proj: blank, names: names}},
		{"TransactPutCondition", "TransactPut", limParts{cond: blank}},
		{"TransactPutConditionWithNames", "TransactPut", limParts{cond: blank, names: names}},
		{"TransactDeleteCondition", "TransactDelete", limParts{cond: blank}},
		{"TransactCheckCondition", "TransactCheck", limParts{cond: blank}},
	})
}

// Binary values and the members of binary and string sets count by their bytes, not by their wire
// form, and an attribute map over 2 MiB is rejected for them (#140). A list or a map is stopped by
// the 400 KB of an item first. A number set is in TestE2E_ExpressionValuesNumberSetSize.
func TestE2E_ExpressionValuesSizeByType(t *testing.T) {
	half := 1024*1024 + 1
	values := func(v dynamodbtypes.AttributeValue) map[string]dynamodbtypes.AttributeValue {
		return map[string]dynamodbtypes.AttributeValue{":v": v}
	}
	second := append(make([]byte, 1024*1024-1), 1)

	runLimitCases(t, []limCase{
		{"BinaryOver", "Put", limParts{cond: "a = :v", values: values(&dynamodbtypes.AttributeValueMemberB{Value: make([]byte, 2*1024*1024+1)})}},
		{"BinarySetOver", "Put", limParts{cond: "a = :v", values: values(&dynamodbtypes.AttributeValueMemberBS{Value: [][]byte{make([]byte, half), second}})}},
		{"StringSetOver", "Put", limParts{cond: "a = :v", values: values(&dynamodbtypes.AttributeValueMemberSS{Value: []string{strings.Repeat("x", half), strings.Repeat("y", 1024*1024)}})}},
	})
}

// A number counts toward the 2 MiB of ExpressionAttributeValues by its encoded size, not by its
// text (#394): one byte per two digits from the first to the last that is not zero, paired from the
// decimal point, plus one, and one more if negative. Sets of 38-digit numbers with more than 2 MiB
// of text pass the check, and the sets at the boundary are sized with a string of padding, so that
// the values weigh exactly 2 MiB and 2 MiB and a byte.
//
// The cases over the limit compare the engines. A request that passes the check cannot be compared:
// its values weigh over 1 MiB, which DynamoDB Local rejects with the expression size error and
// minidyn does not (an intentional divergence of #140, see "Intentional divergences" in
// e2e/README.md), so for those each engine is asserted not to answer the 2 MiB error, and to answer
// its own next step.
func TestE2E_ExpressionValuesNumberSetSize(t *testing.T) {
	const limit = 2 * 1024 * 1024

	set := func(count int, format string) []string {
		numbers := make([]string, count)
		for i := range numbers {
			numbers[i] = fmt.Sprintf(format, i)
		}

		return numbers
	}
	values := func(numbers []string, pad int) map[string]dynamodbtypes.AttributeValue {
		v := map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberNS{Value: numbers}}
		if pad >= 0 {
			v[":p"] = limStr(strings.Repeat("x", pad))
		}

		return v
	}
	single := func(number string, pad int) map[string]dynamodbtypes.AttributeValue {
		return map[string]dynamodbtypes.AttributeValue{
			":v": &dynamodbtypes.AttributeValueMemberN{Value: number},
			":p": limStr(strings.Repeat("x", pad)),
		}
	}

	const cond = "a = :v AND a <> :p"

	// 1000 numbers of 38 digits ending in 7 (20 bytes), 1000 negative ones of 37 digits (21 bytes), 1000 with
	// decimals and an exponent, 1.abc5 (1|ab|c5, 4 bytes), and 1000 negative ones (5 bytes): 50000
	mixed := slices.Concat(set(1000, "1%036d7"), set(1000, "-1%035d7"), set(1000, "1%03d5e-4"), set(1000, "-1%03d5e-4"))
	atLimit := limit - len(":p") - len(":v") - 50000
	// -1234...78 has 38 digits: 19 pairs, plus one, plus one for the sign. Aligned on the point, -1.234...78
	// takes 20 pairs: they fill 21 bytes and the byte of the sign is not counted (Local, #402)
	const evenNumber, oddNumber = "-12345678901234567890123456789012345678", "-1.2345678901234567890123456789012345678"

	singleAtLimit := limit - len(":p") - len(":v") - 21

	passes := []struct {
		name   string
		values map[string]dynamodbtypes.AttributeValue
		cond   string
	}{
		// 58000 numbers of 38 digits: 2.2 MB of text, 1.16 MB encoded
		{"SetOfTextOverLimit", values(set(58000, "1%036d7"), -1), "a = :v"},
		{"SetEncodedAtLimit", values(mixed, atLimit), cond},
		{"SetEncodedUnderLimitByOne", values(mixed, atLimit-1), cond},
		{"SingleNumberAtLimit", single(evenNumber, singleAtLimit), cond},
		{"SingleOddNumberAtLimit", single(oddNumber, singleAtLimit), cond},
	}

	for _, tc := range passes {
		t.Run(tc.name, func(t *testing.T) {
			ops := limOps()

			for engine, endpoint := range map[string]func(*testing.T) string{
				"minidyn":        setupMinidynEndpoint,
				"dynamodb-local": setupDynamoDBLocalEndpoint,
			} {
				t.Run(engine, func(t *testing.T) {
					client := newSDKClient(t, endpoint(t))
					ctx := context.Background()

					parityCreatePokemonTable(ctx, t, client)
					parityCreatePokemon(ctx, t, client, parityPokemon{ID: "p1", Type: "fire", Name: "Charmander"})

					msg := errString(ops["Put"](ctx, client, limParts{cond: tc.cond, values: tc.values}))

					require.NotContains(t, msg, "ExpressionAttributeValues exceeds max size")

					if engine == "dynamodb-local" {
						require.Contains(t, msg, "Invalid ConditionExpression: Expression size has exceeded the maximum allowed size;")
					} else {
						require.Contains(t, msg, "ConditionalCheckFailedException")
					}
				})
			}
		})
	}

	runLimitCases(t, []limCase{
		// 105000 numbers of 38 digits: 2.1 MB encoded
		{"SetEncodedOverLimit", "Put", limParts{cond: "a = :v", values: values(set(105000, "1%036d7"), -1)}},
		{"SetEncodedOverLimitByOne", "Put", limParts{cond: cond, values: values(mixed, atLimit+1)}},
		{"SingleNumberOverLimit", "Put", limParts{cond: cond, values: single(evenNumber, singleAtLimit+1)}},
		{"SingleOddNumberOverLimit", "Put", limParts{cond: cond, values: single(oddNumber, singleAtLimit+1)}},
	})
}
