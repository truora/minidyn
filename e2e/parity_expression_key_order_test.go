package e2e

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Names or values sent with no expression to use them: DynamoDB's bare text, which minidyn
// keeps, with the keys in the detail the comparison strips (D4, #140).
func TestE2E_ExpressionAttributesWithoutExpression(t *testing.T) {
	runLimitCases(t, []limCase{
		{"PutNames", "Put", limParts{names: map[string]string{"#a": "x"}}},
		{"PutManyNames", "Put", limParts{names: map[string]string{"#b": "x", "#a": "y"}}},
		{"PutValues", "Put", limParts{values: map[string]dynamodbtypes.AttributeValue{":v": limStr("x")}}},
		{"PutNamesAndValues", "Put", limParts{names: map[string]string{"#a": "x"}, values: map[string]dynamodbtypes.AttributeValue{":v": limStr("x")}}},
		{"DeleteNames", "Delete", limParts{names: map[string]string{"#a": "x"}}},
		{"DeleteValues", "Delete", limParts{values: map[string]dynamodbtypes.AttributeValue{":v": limStr("x")}}},
		{"GetNames", "Get", limParts{names: map[string]string{"#a": "x"}}},
	})
}

// DynamoDB Local checks the keys of ExpressionAttributeNames, then of ExpressionAttributeValues,
// before the numbers, the sizes and the expression of an UpdateItem and of a TransactWriteItems
// Update, Put or ConditionCheck, as it does for the other operations (#140).
func TestE2E_PlaceholderKeysBeforeUpdateAndTransactLimits(t *testing.T) {
	runLimitCases(t, keyOrderCases())
}

// keyOrderCases combine each bad placeholder key with each limit that Local checks after it.
func keyOrderCases() []limCase {
	keys := []struct {
		name   string
		names  map[string]string
		values map[string]dynamodbtypes.AttributeValue
	}{
		{"EmptyName", map[string]string{"": "x"}, nil},
		{"LongName", map[string]string{"#" + strings.Repeat("a", 255): "x"}, nil},
		{"SyntaxName", map[string]string{"#a-b": "x"}, nil},
		{"EmptyValue", nil, map[string]dynamodbtypes.AttributeValue{"": limStr("x")}},
		{"LongValue", nil, map[string]dynamodbtypes.AttributeValue{":" + strings.Repeat("a", 255): limStr("x")}},
		{"SyntaxValue", nil, map[string]dynamodbtypes.AttributeValue{":a-b": limStr("x")}},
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

	var cases []limCase

	for _, op := range []string{"Update", "TransactUpdate", "TransactPut", "TransactCheck"} {
		for _, k := range keys {
			for _, l := range limits {
				p := limParts{names: map[string]string{}, values: map[string]dynamodbtypes.AttributeValue{":v": limStr("1")}}
				maps.Copy(p.names, k.names)
				maps.Copy(p.values, k.values)

				update := op == "Update" || op == "TransactUpdate"
				if update {
					p.update = "SET a = :v"
				} else {
					p.cond = "a = :v"
				}

				l.apply(&p, update)

				// Local rejects an empty ExpressionAttributeNames map of a ConditionCheck ("must not be
				// empty") ahead of the rest; a request with no names leaves the field out.
				if len(p.names) == 0 {
					p.names = nil
				}

				cases = append(cases, limCase{op + k.name + l.name, op, p})
			}
		}
	}

	return cases
}

// A transaction is checked item by item: the keys of an item come before the limits of the items
// after it and after those of the items before it, and an item with no expression is rejected
// for that after all of them.
func TestE2E_TransactPlaceholderKeysItemByItem(t *testing.T) {
	update := func(values map[string]dynamodbtypes.AttributeValue) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
			TableName: aws.String(parityPokemonTable), Key: map[string]dynamodbtypes.AttributeValue{"id": limStr("p1")},
			UpdateExpression: aws.String("SET a = :v"), ExpressionAttributeValues: values,
		}}
	}
	badKey := update(map[string]dynamodbtypes.AttributeValue{":a-b": limStr("1")})
	bigValues := update(map[string]dynamodbtypes.AttributeValue{":v": limStr(strings.Repeat("x", 2200000))})
	badNumber := update(map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberN{Value: "abc"}})
	putNoExpression := dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
		TableName: aws.String(parityPokemonTable), Item: map[string]dynamodbtypes.AttributeValue{"id": limStr("p1")},
		ExpressionAttributeNames: map[string]string{"#a-b": "x"},
	}}

	tests := []struct {
		name  string
		items []dynamodbtypes.TransactWriteItem
	}{
		{"BadKeyThenBigValues", []dynamodbtypes.TransactWriteItem{badKey, bigValues}},
		{"BigValuesThenBadKey", []dynamodbtypes.TransactWriteItem{bigValues, badKey}},
		{"BadNumberThenBadKey", []dynamodbtypes.TransactWriteItem{badNumber, badKey}},
		{"BadKeyThenBadNumber", []dynamodbtypes.TransactWriteItem{badKey, badNumber}},
		{"NoOperationThenBadKey", []dynamodbtypes.TransactWriteItem{{}, badKey}},
		{"BadKeyThenNoOperation", []dynamodbtypes.TransactWriteItem{badKey, {}}},
		{"NoExpressionThenBadNumber", []dynamodbtypes.TransactWriteItem{putNoExpression, badNumber}},
		{"NoExpressionThenBigValues", []dynamodbtypes.TransactWriteItem{putNoExpression, bigValues}},
		{"NoExpressionAlone", []dynamodbtypes.TransactWriteItem{putNoExpression}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) string {
				t.Helper()

				ctx := context.Background()
				parityCreatePokemonTable(ctx, t, client)
				parityCreatePokemon(ctx, t, client, parityPokemon{ID: "p1", Type: "fire", Name: "Charmander"})

				_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: tt.items})

				return errString(err)
			}))
		})
	}
}

// Names or values sent with no expression are reported for that ahead of their own numbers and
// sizes, in an UpdateItem and in a Put or Delete of a transaction. A
// transaction Update with no UpdateExpression cannot be sent by the SDK.
func TestE2E_NoExpressionIsReportedBeforeItsOwnLimits(t *testing.T) {
	badNumber := map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberN{Value: "abc"}}
	bigValues := map[string]dynamodbtypes.AttributeValue{":v": limStr(strings.Repeat("x", 2200000))}
	bigName := map[string]string{"#a": strings.Repeat("a", 65536)}
	names := map[string]string{"#a": "x"}

	runLimitCases(t, []limCase{
		{"UpdateBadNumber", "Update", limParts{values: badNumber}},
		{"UpdateBigValues", "Update", limParts{values: bigValues}},
		{"UpdateBigName", "Update", limParts{names: bigName}},
		{"UpdateNamesAndBadNumber", "Update", limParts{names: names, values: badNumber}},
		{"UpdateNamesAndBigValues", "Update", limParts{names: names, values: bigValues}},
		{"TransactPutBadNumber", "TransactPut", limParts{values: badNumber}},
		{"TransactPutBigValues", "TransactPut", limParts{values: bigValues}},
		{"TransactPutBigName", "TransactPut", limParts{names: bigName}},
		{"TransactPutNamesAndBadNumber", "TransactPut", limParts{names: names, values: badNumber}},
		{"TransactDeleteBadNumber", "TransactDelete", limParts{values: badNumber}},
		{"TransactDeleteBigName", "TransactDelete", limParts{names: bigName}},
	})
}

// A TransactGetItems item is checked like a GetItem: the keys of the maps, the entries of
// ExpressionAttributeNames, their 2 MiB and the size of the projection come before the key of the
// item (#140).
func TestE2E_TransactGetChecksExpressionsBeforeKey(t *testing.T) {
	bigName := map[string]string{"#long": strings.Repeat("a", 65536)}
	badKey := map[string]dynamodbtypes.AttributeValue{"nope": limStr("x")}
	manyNames := make(map[string]string, 33)
	refs := make([]string, 0, 33)

	for i := range 33 {
		name := fmt.Sprintf("#a%02d", i)
		manyNames[name] = fmt.Sprintf("%05d", i) + strings.Repeat("a", 65530)
		refs = append(refs, name)
	}

	tests := []struct {
		name  string
		get   dynamodbtypes.Get
		names map[string]string
	}{
		{"NamesWithoutProjectionAndBigName", dynamodbtypes.Get{}, bigName},
		{"EmptyKeyAndBigName", dynamodbtypes.Get{ProjectionExpression: aws.String("a")}, map[string]string{"": "x", "#long": strings.Repeat("a", 65536)}},
		{"LongKeyAndBigName", dynamodbtypes.Get{ProjectionExpression: aws.String("a")}, map[string]string{"#" + strings.Repeat("a", 255): "x", "#long": strings.Repeat("a", 65536)}},
		{"SyntaxKeyAndBigName", dynamodbtypes.Get{ProjectionExpression: aws.String("a")}, map[string]string{"#a-b": "x", "#long": strings.Repeat("a", 65536)}},
		{"BigProjectionAndBadKey", dynamodbtypes.Get{ProjectionExpression: aws.String(limPad("a", 5000)), Key: badKey}, nil},
		{"BigNamesAndBadKey", dynamodbtypes.Get{ProjectionExpression: aws.String(strings.Join(refs, ",")), Key: badKey}, manyNames},
		{"BigNameAndBadKey", dynamodbtypes.Get{ProjectionExpression: aws.String("#long"), Key: badKey}, bigName},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
				t.Helper()

				ctx := context.Background()
				parityCreatePokemonTable(ctx, t, client)

				get := tt.get
				get.TableName = aws.String(parityPokemonTable)
				get.ExpressionAttributeNames = tt.names

				if get.Key == nil {
					get.Key = map[string]dynamodbtypes.AttributeValue{"id": limStr("p1")}
				}

				_, err := client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{{Get: &get}}})

				return errString(err)
			})
		})
	}
}

// A PutItem checks the entries of ExpressionAttributeNames before their 2 MiB, and the primary
// key of the item before both (#140).
func TestE2E_PutChecksNamesAndKeyBeforeAttributesSize(t *testing.T) {
	bigValues := map[string]dynamodbtypes.AttributeValue{":v": limStr(strings.Repeat("x", 2200000))}
	tests := []struct {
		name  string
		input dynamodb.PutItemInput
	}{
		{"BigNameValueOverTwoMiB", dynamodb.PutItemInput{
			Item: map[string]dynamodbtypes.AttributeValue{"id": limStr("p1")}, ConditionExpression: aws.String("attribute_not_exists(#a)"),
			ExpressionAttributeNames: map[string]string{"#a": strings.Repeat("a", 2200000)},
		}},
		{"MissingKeyBeforeBigValues", dynamodb.PutItemInput{
			Item: map[string]dynamodbtypes.AttributeValue{"name": limStr("x")}, ConditionExpression: aws.String("a = :v"),
			ExpressionAttributeValues: bigValues,
		}},
		{"MissingKeyBeforeBigNames", dynamodb.PutItemInput{
			Item: map[string]dynamodbtypes.AttributeValue{"name": limStr("x")}, ConditionExpression: aws.String("attribute_not_exists(#a)"),
			ExpressionAttributeNames: map[string]string{"#a": strings.Repeat("a", 2200000)},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) string {
				t.Helper()

				ctx := context.Background()
				parityCreatePokemonTable(ctx, t, client)

				input := tt.input
				input.TableName = aws.String(parityPokemonTable)

				_, err := client.PutItem(ctx, &input)

				return errString(err)
			})
		})
	}
}
