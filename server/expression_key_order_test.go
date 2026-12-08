package server

import (
	"context"
	"maps"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// DynamoDB Local checks the keys of ExpressionAttributeNames, then of ExpressionAttributeValues,
// before the numbers, the sizes and the expression of an UpdateItem or of a TransactWriteItems
// item, as it does for a Put, a Delete, a Get and a Scan (#140). Probed on Local with
// UpdateItem and the Update, Put and ConditionCheck of a transaction.
func TestPlaceholderKeysComeBeforeUpdateAndTransactLimits(t *testing.T) {
	api := newLimitsClient(t)
	ops := limOps()

	for _, c := range keyOrderCases() {
		t.Run(c.name, func(t *testing.T) {
			requireLimitError(t, ops[c.op](api, c.parts), c.want)
		})
	}
}

type keyOrderCase struct {
	name  string
	op    string
	parts limParts
	want  string
}

// keyOrderCases combine each bad placeholder key with each limit that Local checks after it.
func keyOrderCases() []keyOrderCase {
	keys := []struct {
		name   string
		names  map[string]string
		values map[string]ddbtypes.AttributeValue
		want   string
	}{
		{"EmptyName", map[string]string{"": "x"}, nil, limEmptyName},
		{"LongName", map[string]string{"#" + strings.Repeat("a", 255): "x"}, nil, limLongName},
		{"SyntaxName", map[string]string{"#a-b": "x"}, nil, `ExpressionAttributeNames contains invalid key: Syntax error; key: "#a-b"`},
		{"EmptyValue", nil, map[string]ddbtypes.AttributeValue{"": limStr("x")}, limEmptyValue},
		{"LongValue", nil, map[string]ddbtypes.AttributeValue{":" + strings.Repeat("a", 255): limStr("x")}, limLongValue},
		{"SyntaxValue", nil, map[string]ddbtypes.AttributeValue{":a-b": limStr("x")}, `ExpressionAttributeValues contains invalid key: Syntax error; key: ":a-b"`},
	}
	limits := []struct {
		name  string
		apply func(p *limParts, update bool)
	}{
		{"BigExpression", func(p *limParts, update bool) {
			if update {
				p.update = limPad("SET a = :v", 5000)
			} else {
				p.cond = limPad("a = :v", 5000)
			}
		}},
		{"BigValues", func(p *limParts, _ bool) { p.values[":big"] = limStr(strings.Repeat("x", 2200000)) }},
		{"BigNameValue", func(p *limParts, _ bool) { p.names["#long"] = strings.Repeat("a", 65536) }},
	}

	var cases []keyOrderCase

	for _, op := range []string{"Update", "TransactUpdate", "TransactPut", "TransactCheck"} {
		for _, k := range keys {
			for _, l := range limits {
				p := limParts{names: map[string]string{}, values: map[string]ddbtypes.AttributeValue{":v": limStr("1")}}
				maps.Copy(p.names, k.names)
				maps.Copy(p.values, k.values)

				update := op == "Update" || op == "TransactUpdate"
				if update {
					p.update = aws.String("SET a = :v")
				} else {
					p.cond = aws.String("a = :v")
				}

				l.apply(&p, update)

				// An empty map is rejected when the request has an expression (#336): a request
				// with no names leaves the field out.
				if len(p.names) == 0 {
					p.names = nil
				}

				cases = append(cases, keyOrderCase{op + k.name + l.name, op, p, k.want})
			}
		}
	}

	return cases
}

// A transaction is checked item by item: a bad key of an item comes before the limits of the
// items after it, and after those of the items before it. An item with no expression has its
// names and values rejected later (probed on Local).
func TestTransactPlaceholderKeysAreCheckedItemByItem(t *testing.T) {
	api := newLimitsClient(t)
	ctx := context.Background()

	update := func(values map[string]ddbtypes.AttributeValue) ddbtypes.TransactWriteItem {
		return ddbtypes.TransactWriteItem{Update: &ddbtypes.Update{
			TableName: aws.String(limTable), Key: limKeyOf("alice"), UpdateExpression: aws.String("SET a = :v"), ExpressionAttributeValues: values,
		}}
	}
	badKey := update(map[string]ddbtypes.AttributeValue{":a-b": limStr("1")})
	bigValues := update(map[string]ddbtypes.AttributeValue{":v": limStr(strings.Repeat("x", 2200000))})
	badNumber := update(map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberN{Value: "abc"}})
	putNoExpression := ddbtypes.TransactWriteItem{Put: &ddbtypes.Put{
		TableName: aws.String(limTable), Item: limKeyOf("alice"), ExpressionAttributeNames: map[string]string{"#a-b": "x"},
	}}

	tests := []struct {
		name  string
		items []ddbtypes.TransactWriteItem
		want  string
	}{
		{"BadKeyThenBigValues", []ddbtypes.TransactWriteItem{badKey, bigValues}, `Syntax error; key: ":a-b"`},
		{"BigValuesThenBadKey", []ddbtypes.TransactWriteItem{bigValues, badKey}, limValuesBig},
		{"BadNumberThenBadKey", []ddbtypes.TransactWriteItem{badNumber, badKey}, "cannot be converted into a number"},
		{"BadKeyThenBadNumber", []ddbtypes.TransactWriteItem{badKey, badNumber}, `Syntax error; key: ":a-b"`},
		{"NoOperationThenBadKey", []ddbtypes.TransactWriteItem{{}, badKey}, "TransactWriteRequest should contain"},
		{"BadKeyThenNoOperation", []ddbtypes.TransactWriteItem{badKey, {}}, `Syntax error; key: ":a-b"`},
		{"NoExpressionThenBadNumber", []ddbtypes.TransactWriteItem{putNoExpression, badNumber}, "cannot be converted into a number"},
		{"NoExpressionThenBigValues", []ddbtypes.TransactWriteItem{putNoExpression, bigValues}, limValuesBig},
		{"NoExpressionAlone", []ddbtypes.TransactWriteItem{putNoExpression}, "ExpressionAttributeNames can only be specified when using expressions"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := api.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: tt.items})
			requireLimitError(t, err, tt.want)
		})
	}
}

// Names and values sent with no expression have DynamoDB's text; the keys, which the text does not
// carry, go in the detail after ` | ` (D4).
func TestNoExpressionMessageKeepsKeysInDetail(t *testing.T) {
	api := newLimitsClient(t)
	ops := limOps()

	err := ops["Put"](api, limParts{names: map[string]string{"#b": "x", "#a": "y"}})
	require.ErrorContains(t, err, "ExpressionAttributeNames can only be specified when using expressions | keys: {#a, #b}")

	err = ops["Put"](api, limParts{values: map[string]ddbtypes.AttributeValue{":v": limStr("x")}})
	require.ErrorContains(t, err, "ExpressionAttributeValues can only be specified when using expressions | keys: {:v}")

	err = ops["Get"](api, limParts{names: map[string]string{"": "x"}})
	require.ErrorContains(t, err, `ExpressionAttributeNames can only be specified when using expressions | keys: {""}`)
	require.NotContains(t, err.Error(), "expressions: keys")
}

// Names or values sent with no expression are rejected for that, ahead of their own numbers and
// sizes, in an UpdateItem, a Put and an Update of a transaction alike. DynamoDB Local skips the
// expression attributes of an item with no expression until it reports that (probed; a
// transaction Update with values and no UpdateExpression gets Local's "Member must not be null"
// instead, which minidyn does not word).
func TestNoExpressionIsReportedBeforeItsOwnLimits(t *testing.T) {
	api := newLimitsClient(t)
	ops := limOps()

	const (
		namesOnly  = "ExpressionAttributeNames can only be specified when using expressions"
		valuesOnly = "ExpressionAttributeValues can only be specified when using expressions"
	)

	badNumber := map[string]ddbtypes.AttributeValue{":v": &ddbtypes.AttributeValueMemberN{Value: "abc"}}
	bigValues := map[string]ddbtypes.AttributeValue{":v": limStr(strings.Repeat("x", 2200000))}
	bigName := map[string]string{"#a": strings.Repeat("a", 65536)}

	tests := []struct {
		name  string
		op    string
		parts limParts
		want  string
	}{
		{"UpdateBadNumber", "Update", limParts{values: badNumber}, valuesOnly},
		{"UpdateBigValues", "Update", limParts{values: bigValues}, valuesOnly},
		{"UpdateBigName", "Update", limParts{names: bigName}, namesOnly},
		{"UpdateNamesAndBadNumber", "Update", limParts{names: map[string]string{"#a": "x"}, values: badNumber}, namesOnly},
		{"TransactPutBadNumber", "TransactPut", limParts{values: badNumber}, valuesOnly},
		{"TransactPutBigValues", "TransactPut", limParts{values: bigValues}, valuesOnly},
		{"TransactPutBigName", "TransactPut", limParts{names: bigName}, namesOnly},
		{"TransactDeleteBadNumber", "TransactDelete", limParts{values: badNumber}, valuesOnly},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireLimitError(t, ops[tt.op](api, tt.parts), tt.want)
		})
	}
}
