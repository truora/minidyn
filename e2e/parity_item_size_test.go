package e2e

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	docsize "github.com/truora/minidyn/calculate-size"
)

// Item size limit (#320): an item is at most 400 KB, 409600 bytes, the UTF-8 bytes of its attribute
// names plus the size of its values. A put (PutItem, BatchWriteItem, the Put of a
// TransactWriteItems) says "Item size has exceeded the maximum allowed size" and fails the
// request; an update says "Item size to update has exceeded the maximum allowed size", and inside
// a transaction it is the ValidationError reason of its item. The cases use the tables of
// parity_empty_key_values_test.go; the items of the S table are pk "a", sk "2" (6 bytes) and an
// attribute "n" (1 byte) with its value, so 409593 bytes of value make 409600.
//
// The large items are built here, not stored as fixtures.

const (
	isLimit = 409600
	// isAtLimit is the length of the value of "n" in ksItemOf that makes the item exactly isLimit.
	isAtLimit = isLimit - 7
)

func isNull() dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberNULL{Value: true}
}

func isDoc(av dynamodbtypes.AttributeValue) map[string]any {
	list := func(n int, f func(i int) any) []any {
		out := make([]any, n)
		for i := range out {
			out[i] = f(i)
		}

		return out
	}

	switch v := av.(type) {
	case *dynamodbtypes.AttributeValueMemberS:
		return map[string]any{"S": v.Value}
	case *dynamodbtypes.AttributeValueMemberN:
		return map[string]any{"N": v.Value}
	case *dynamodbtypes.AttributeValueMemberB:
		return map[string]any{"B": base64.StdEncoding.EncodeToString(v.Value)}
	case *dynamodbtypes.AttributeValueMemberBOOL:
		return map[string]any{"BOOL": v.Value}
	case *dynamodbtypes.AttributeValueMemberNULL:
		return map[string]any{"NULL": true}
	case *dynamodbtypes.AttributeValueMemberSS:
		return map[string]any{"SS": list(len(v.Value), func(i int) any { return v.Value[i] })}
	case *dynamodbtypes.AttributeValueMemberNS:
		return map[string]any{"NS": list(len(v.Value), func(i int) any { return v.Value[i] })}
	case *dynamodbtypes.AttributeValueMemberBS:
		return map[string]any{"BS": list(len(v.Value), func(i int) any { return base64.StdEncoding.EncodeToString(v.Value[i]) })}
	case *dynamodbtypes.AttributeValueMemberL:
		return map[string]any{"L": list(len(v.Value), func(i int) any { return isDoc(v.Value[i]) })}
	case *dynamodbtypes.AttributeValueMemberM:
		return map[string]any{"M": isItemDoc(v.Value)}
	}

	panic("unsupported attribute value")
}

func isItemDoc(item ekItem) map[string]any {
	doc := make(map[string]any, len(item))
	for name, value := range item {
		doc[name] = isDoc(value)
	}

	return doc
}

// isItem is an item of the S table with the attributes of shape and a filler "f" that makes it
// total bytes, by the size rules of the developer guide.
func isItem(shape ekItem, total int) ekItem {
	item := ksItemOf(shape)
	item["f"] = ekS("")

	base, err := docsize.CalculateDocumentSize(isItemDoc(item))
	if err != nil {
		panic(err)
	}

	item["f"] = ksS(total - base)

	return item
}

// isShapes are values of every type, sized by the rules of the developer guide: a list or a map is
// 3 bytes plus 1 per element and the elements, a boolean or null is 1, a number is 1 byte per 2
// significant digits plus 1.
func isShapes() map[string]ekItem {
	return map[string]ekItem{
		"Scalar": {},
		"Numbers": {
			"x": voN("12345678901234567890123456789012345678"), "y": voN("-0.00123"), "z": voN("0"),
		},
		"BoolNull": {"x": &dynamodbtypes.AttributeValueMemberBOOL{Value: true}, "y": isNull()},
		"List": {"x": &dynamodbtypes.AttributeValueMemberL{Value: []dynamodbtypes.AttributeValue{
			ekS("ab"), voN("1"), isNull(), &dynamodbtypes.AttributeValueMemberL{},
		}}},
		"Map": {"x": &dynamodbtypes.AttributeValueMemberM{Value: ekItem{
			"abc": ekS("de"), "m": &dynamodbtypes.AttributeValueMemberM{Value: ekItem{}},
		}}},
		"Sets": {
			"x": &dynamodbtypes.AttributeValueMemberSS{Value: []string{"a", "bcd"}},
			"y": &dynamodbtypes.AttributeValueMemberNS{Value: []string{"1", "22.5", "-3"}},
			"z": &dynamodbtypes.AttributeValueMemberBS{Value: [][]byte{{1}, {2, 3}}},
		},
		"MultiByteName": {"é€": ekS("")},
		"IndexKeys":     {"g": ekS("g"), "gs": ekS("s")},
	}
}

func isPut(item ekItem, mod func(*dynamodb.PutItemInput)) func(ctx context.Context, c *dynamodb.Client) error {
	return ksPut(emptyKeyTable, item, mod)
}

// isUpdate runs an UpdateItem on the S table.
func isUpdate(key ekItem, expr string, vals ekItem, mod func(*dynamodb.UpdateItemInput)) func(ctx context.Context, c *dynamodb.Client) error {
	return func(ctx context.Context, c *dynamodb.Client) error {
		in := &dynamodb.UpdateItemInput{
			TableName: aws.String(emptyKeyTable), Key: key, UpdateExpression: aws.String(expr), ExpressionAttributeValues: vals,
		}
		if mod != nil {
			mod(in)
		}

		_, err := c.UpdateItem(ctx, in)

		return err
	}
}

func isTxPut(item ekItem) dynamodbtypes.TransactWriteItem {
	return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: aws.String(emptyKeyTable), Item: item}}
}

func isTxUpdate(key ekItem, expr string, vals ekItem) dynamodbtypes.TransactWriteItem {
	return dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
		TableName: aws.String(emptyKeyTable), Key: key, UpdateExpression: aws.String(expr), ExpressionAttributeValues: vals,
	}}
}

// isSeq runs the steps in order and returns the error of the first that fails.
func isSeq(steps ...func(ctx context.Context, c *dynamodb.Client) error) func(ctx context.Context, c *dynamodb.Client) error {
	return func(ctx context.Context, c *dynamodb.Client) error {
		for _, step := range steps {
			if err := step(ctx, c); err != nil {
				return err
			}
		}

		return nil
	}
}

// isGrown stores the item a/2 with a value of 300000 bytes, 300007 bytes in all. 109593 bytes more
// make 409600: the attribute "m" is 1 byte and its value 109592.
func isGrown(ctx context.Context, c *dynamodb.Client) error {
	_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(emptyKeyTable), Item: ksItemOf(ekItem{"n": ksS(300000)})})

	return err
}

const isGrowRoom = isLimit - 300007 - 1

func TestE2E_ItemSize_Put(t *testing.T) {
	num := voN("1")
	bigN := ekItem{"n": ksS(isAtLimit + 1)}
	tooBig := func(extra ekItem) ekItem {
		item := ksItemOf(extra)
		item["n"] = ksS(isAtLimit + 1)

		return item
	}

	tests := []ikCase{
		{"AtLimit", isPut(ksItemOf(ekItem{"n": ksS(isAtLimit)}), nil)},
		{"OneOver", isPut(ksItemOf(bigN), nil)},
		{"WayOver", isPut(ksItemOf(ekItem{"n": ksS(isLimit)}), nil)},
		{"BinaryAtLimit", isPut(ksItemOf(ekItem{"n": ksB(isAtLimit)}), nil)},
		{"BinaryOver", isPut(ksItemOf(ekItem{"n": ksB(isAtLimit + 1)}), nil)},
		// the base of the S table is 7 bytes, so 136531 runes of 3 bytes make exactly isLimit
		{"ThreeByteRunesAtLimit", isPut(ksItemOf(ekItem{"n": ekS(strings.Repeat("€", 136531))}), nil)},
		{"ThreeByteRunesOver", isPut(ksItemOf(ekItem{"n": ekS(strings.Repeat("€", 136531) + "a")}), nil)},
		{"TwoAttributesAtLimit", isPut(ksItemOf(ekItem{"n": ksS(isAtLimit - 3), "m": ekS("ab")}), nil)},
		{"TwoAttributesOver", isPut(ksItemOf(ekItem{"n": ksS(isAtLimit - 3), "m": ekS("abc")}), nil)},
		{"NameCounts", isPut(ksItemOf(ekItem{"n": ksS(isAtLimit), "m": ekS("")}), nil)},
		{"NonKeyAttributeOverGsiKeys", isPut(ksItemOf(ekItem{"g": ekS("g"), "gs": ekS("s"), "n": ksS(isAtLimit)}), nil)},

		// the numbers and sets of the item come first; the size comes before everything else. Which
		// of a bad number, or an empty set, and an oversized item Local reports is not stable (the
		// cases "OverInvalidNumber", "InvalidNumberAfterOver" and "OverEmptySet" failed
		// intermittently, #341), so they are not asserted.
		{"OverInvalidReturnValues", isPut(tooBig(nil), func(in *dynamodb.PutItemInput) { in.ReturnValues = dynamodbtypes.ReturnValueAllNew })},
		{"OverHashOverLimit", isPut(tooBig(ekItem{"pk": ksS(2049)}), nil)},
		{"OverRangeOverLimit", isPut(tooBig(ekItem{"sk": ksS(1025)}), nil)},
		{"OverHashMissing", isPut(tooBig(ekItem{"pk": nil}), nil)},
		{"OverHashWrongType", isPut(tooBig(ekItem{"pk": num}), nil)},
		{"OverHashEmpty", isPut(tooBig(ekItem{"pk": ekS("")}), nil)},
		{"OverGlobalKeyOverLimit", isPut(tooBig(ekItem{"g": ksS(2049)}), nil)},
		{"OverGlobalKeyEmpty", isPut(tooBig(ekItem{"g": ekS("")}), nil)},
		{"OverLocalKeyWrongType", isPut(tooBig(ekItem{"l": num}), nil)},
		{"OverUndeclaredConditionName", isPut(tooBig(nil), func(in *dynamodb.PutItemInput) { in.ConditionExpression = aws.String("#a = :v") })},
		{"OverFailingCondition", isPut(tooBig(nil), func(in *dynamodb.PutItemInput) { in.ConditionExpression = aws.String("attribute_exists(zzz)") })},
		{"OverConditionSyntaxError", isPut(tooBig(nil), func(in *dynamodb.PutItemInput) { in.ConditionExpression = aws.String("a b") })},
		{"OverInvalidConditionRVOCCF", isPut(tooBig(nil), func(in *dynamodb.PutItemInput) { in.ReturnValuesOnConditionCheckFailure = "X" })},
		{"OverInvalidConditionNumber", isPut(tooBig(nil), func(in *dynamodb.PutItemInput) {
			in.ConditionExpression = aws.String("n = :v")
			in.ExpressionAttributeValues = ekItem{":v": voN("abc")}
		})},
		{"AtLimitFailingCondition", isPut(ksItemOf(ekItem{"n": ksS(isAtLimit)}), func(in *dynamodb.PutItemInput) { in.ConditionExpression = aws.String("attribute_exists(zzz)") })},
		{"BinaryTableOver", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(emptyKeyBinTable), Item: ekItem{"pk": ekB(1), "sk": ekB(1), "n": ksB(isLimit)}})

			return err
		}},
	}

	for name, shape := range isShapes() {
		tests = append(tests,
			ikCase{"Shape" + name + "AtLimit", isPut(isItem(shape, isLimit), nil)},
			ikCase{"Shape" + name + "OneOver", isPut(isItem(shape, isLimit+1), nil)},
		)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, ekRun(tt.fn)) })
	}
}

func TestE2E_ItemSize_Update(t *testing.T) {
	k2 := ekItem{"pk": ekS("a"), "sk": ekS("2")}
	existing := ekItem{"pk": ekS("a"), "sk": ekS("1")}
	failing := func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("attribute_exists(zzz)") }
	grow := func(n int, mod func(*dynamodb.UpdateItemInput)) func(ctx context.Context, c *dynamodb.Client) error {
		return isSeq(isGrown, isUpdate(k2, "SET m = :v", ekItem{":v": ksS(n)}, mod))
	}
	withRVOCCF := func(in *dynamodb.UpdateItemInput) { in.ReturnValuesOnConditionCheckFailure = "X" }

	tests := []ikCase{
		// an item that grows past the limit, one that reaches it, one that is replaced
		{"GrowAtLimit", grow(isGrowRoom, nil)},
		{"GrowOneOver", grow(isGrowRoom+1, nil)},
		{"GrowOneOverAllNew", grow(isGrowRoom+1, func(in *dynamodb.UpdateItemInput) { in.ReturnValues = dynamodbtypes.ReturnValueAllNew })},
		{"ReplaceAtLimit", isSeq(isGrown, isUpdate(k2, "SET n = :v", ekItem{":v": ksS(isAtLimit)}, nil))},
		{"ReplaceOneOver", isSeq(isGrown, isUpdate(k2, "SET n = :v", ekItem{":v": ksS(isAtLimit + 1)}, nil))},
		{"ReplaceSameSize", isSeq(isGrown, isUpdate(k2, "SET n = :v", ekItem{":v": ksS(300000)}, nil))},
		{"RemoveAndGrow", isSeq(isGrown, isUpdate(k2, "SET m = :v REMOVE n", ekItem{":v": ksS(isGrowRoom + 1)}, nil))},
		{"ExistingSmallItemAtLimit", isUpdate(existing, "SET n = :v", ekItem{":v": ksS(isLimit - 15)}, nil)},
		{"ExistingSmallItemOneOver", isUpdate(existing, "SET n = :v", ekItem{":v": ksS(isLimit - 14)}, nil)},
		{"NewItemAtLimit", isUpdate(ekItem{"pk": ekS("a"), "sk": ekS("zz")}, "SET n = :v", ekItem{":v": ksS(isLimit - 8)}, nil)},
		{"NewItemOneOver", isUpdate(ekItem{"pk": ekS("a"), "sk": ekS("zz")}, "SET n = :v", ekItem{":v": ksS(isLimit - 7)}, nil)},

		// after the condition has been evaluated and the update has run, before the index keys
		{"GrowOverFailingCondition", grow(isGrowRoom+1, failing)},
		{"GrowOverPassingCondition", grow(isGrowRoom+1, func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("attribute_exists(n)") })},
		{"GrowOverUndeclaredConditionName", grow(isGrowRoom+1, func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("#a = :v") })},
		{"GrowOverInvalidRVOCCF", grow(isGrowRoom+1, withRVOCCF)},
		{"GrowOverOperandOfTheWrongType", isSeq(isGrown, isUpdate(k2, "SET m = :v ADD n :one", ekItem{":v": ksS(isGrowRoom + 1), ":one": voN("1")}, nil))},
		{"GrowOverGlobalKeyOverLimit", isSeq(isGrown, isUpdate(k2, "SET m = :v, g = :g", ekItem{":v": ksS(isGrowRoom - 2049), ":g": ksS(2049)}, nil))},
		{"GrowOverGlobalKeyEmpty", isSeq(isGrown, isUpdate(k2, "SET m = :v, g = :g", ekItem{":v": ksS(isGrowRoom), ":g": ekS("")}, nil))},

		// what comes before: the key, the numbers and sets of the values, the update expression
		{"OverInvalidReturnValues", grow(isGrowRoom+1, func(in *dynamodb.UpdateItemInput) { in.ReturnValues = "BAD" })},
		{"OverInvalidKeyType", isUpdate(ekItem{"pk": voN("1"), "sk": ekS("zz")}, "SET n = :v", ekItem{":v": ksS(isAtLimit)}, nil)},
		{"OverKeyOverLimit", isUpdate(ekItem{"pk": ksS(2049), "sk": ekS("zz")}, "SET n = :v", ekItem{":v": ksS(isAtLimit)}, nil)},
		{"GrowOverInvalidNumberValue", isSeq(isGrown, isUpdate(k2, "SET m = :v, x = :x", ekItem{":v": ksS(isGrowRoom + 1), ":x": voN("abc")}, nil))},
		{"GrowOverUndefinedValue", isSeq(isGrown, isUpdate(k2, "SET m = :v, x = :u", ekItem{":v": ksS(isGrowRoom + 1)}, nil))},
		{"GrowOverUndeclaredUpdateName", isSeq(isGrown, isUpdate(k2, "SET m = :v, #a = :v", ekItem{":v": ksS(isGrowRoom + 1)}, nil))},
		{"GrowOverUnusedName", grow(isGrowRoom+1, func(in *dynamodb.UpdateItemInput) { in.ExpressionAttributeNames = map[string]string{"#a": "x"} })},
		{"GrowOverUnusedValue", isSeq(isGrown, isUpdate(k2, "SET m = :v", ekItem{":v": ksS(isGrowRoom + 1), ":w": ekS("")}, nil))},
		{"GrowOverSyntaxError", isSeq(isGrown, isUpdate(k2, "SET m = :v :v", ekItem{":v": ksS(isGrowRoom + 1)}, nil))},
		{"SyntaxError", isUpdate(k2, "SET m = :v :v", ekItem{":v": ekS("x")}, nil)},

		// A duplicate member of a set in an update value comes before the size in Local, but
		// minidyn reports it in another position among the update checks (#284); it is not
		// asserted here.
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, ekRun(tt.fn)) })
	}
}

func TestE2E_ItemSize_BatchWrite(t *testing.T) {
	tbl := emptyKeyTable
	put := func(extra ekItem) dynamodbtypes.WriteRequest { return ksBatchPut(ksItemOf(extra)) }
	over := func(extra ekItem) dynamodbtypes.WriteRequest {
		item := ksItemOf(extra)
		item["n"] = ksS(isAtLimit + 1)

		return ksBatchPut(item)
	}
	sk := func(v string) ekItem { return ekItem{"sk": ekS(v)} }
	withSK := func(v string, extra ekItem) ekItem {
		extra["sk"] = ekS(v)

		return extra
	}
	bad := ekItem{"x": voN("abc")}

	tests := []ikCase{
		{"AtLimit", ksBatch(tbl, put(ekItem{"n": ksS(isAtLimit)}))},
		{"OneOver", ksBatch(tbl, over(nil))},
		{"BinaryOver", ksBatch(tbl, put(ekItem{"n": ksB(isAtLimit + 1)}))},
		{"SecondOver", ksBatch(tbl, put(sk("1")), over(sk("3")))},
		{"ValidThenOver", ksBatch(tbl, put(sk("1")), put(sk("2")), over(sk("3")))},
		{"OverWithDelete", ksBatch(tbl, ksBatchDelete(ekItem{"pk": ekS("a"), "sk": ekS("9")}), over(nil))},
		{"DeleteOnlyIsNotSized", ksBatch(tbl, ksBatchDelete(ekItem{"pk": ekS("a"), "sk": ekS("9")}))},
		{"OverHashOverLimit", ksBatch(tbl, over(ekItem{"pk": ksS(2049)}))},
		{"OverHashMissing", ksBatch(tbl, over(ekItem{"pk": nil}))},
		{"OverThenHashOverLimit", ksBatch(tbl, over(nil), put(ekItem{"pk": ksS(2049)}))},
		{"HashOverLimitThenOver", ksBatch(tbl, put(ekItem{"pk": ksS(2049)}), over(sk("3")))},
		{"OverThenMissingKey", ksBatch(tbl, over(nil), put(ekItem{"pk": nil}))},
		{"MissingKeyThenOver", ksBatch(tbl, put(ekItem{"pk": nil}), over(sk("3")))},
		{"OverThenEmptyKey", ksBatch(tbl, over(nil), put(ekItem{"pk": ekS("")}))},
		{"EmptyKeyThenOver", ksBatch(tbl, put(ekItem{"pk": ekS("")}), over(sk("3")))},
		{"OverThenIndexKeyOverLimit", ksBatch(tbl, over(nil), put(withSK("3", ekItem{"g": ksS(2049)})))},
		{"IndexKeyOverLimitThenOver", ksBatch(tbl, put(ekItem{"g": ksS(2049)}), over(sk("3")))},
		{"OverThenDuplicate", ksBatch(tbl, over(nil), put(nil))},
		{"DuplicateThenOver", ksBatch(tbl, put(nil), put(nil), over(sk("3")))},
		{"OverThenInvalidNumber", ksBatch(tbl, over(nil), put(withSK("3", bad)))},
		{"InvalidNumberThenOver", ksBatch(tbl, put(withSK("3", bad)), over(nil))},
		{"TwoTables", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				tbl:              {put(nil)},
				emptyKeyBinTable: {ksBatchPut(ekItem{"pk": ekB(1), "sk": ekB(1), "n": ksB(isLimit)})},
			}})

			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, ekRun(tt.fn)) })
	}
}

func TestE2E_ItemSize_TransactWrite(t *testing.T) {
	tbl := emptyKeyTable
	k1 := ekItem{"pk": ekS("a"), "sk": ekS("1")}
	k2 := ekItem{"pk": ekS("a"), "sk": ekS("2")}
	put := func(extra ekItem) dynamodbtypes.TransactWriteItem { return isTxPut(ksItemOf(extra)) }
	over := func(extra ekItem) dynamodbtypes.TransactWriteItem {
		item := ksItemOf(extra)
		item["n"] = ksS(isAtLimit + 1)

		return isTxPut(item)
	}
	sk := func(v string) ekItem { return ekItem{"sk": ekS(v)} }
	check := dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
		TableName: aws.String(tbl), Key: ekItem{"pk": ekS("q"), "sk": ekS("q")}, ConditionExpression: aws.String("attribute_exists(pk)"),
	}}
	growVals := ekItem{":v": ksS(isGrowRoom + 1)}

	tests := []ikCase{
		// a put over the limit fails the request, as in a PutItem
		{"PutAtLimit", ksTransact(put(ekItem{"n": ksS(isAtLimit)}))},
		{"PutOneOver", ksTransact(over(nil))},
		{"PutBinaryOver", ksTransact(put(ekItem{"n": ksB(isAtLimit + 1)}))},
		{"SecondPutOver", ksTransact(put(sk("1")), over(sk("3")))},
		{"PutOverAfterFailingCheck", ksTransact(check, over(sk("3")))},
		{"PutOverFailingCondition", ksTransact(dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
			TableName: aws.String(tbl), Item: ksItemOf(ekItem{"n": ksS(isAtLimit + 1)}), ConditionExpression: aws.String("attribute_exists(zzz)"),
		}})},
		{"PutOverHashOverLimit", ksTransact(over(ekItem{"pk": ksS(2049)}))},
		{"PutOverIndexKeyOverLimit", ksTransact(over(ekItem{"g": ksS(2049)}))},
		{"PutOverThenInvalidNumber", ksTransact(over(nil), put(ekItem{"sk": ekS("3"), "x": voN("abc")}))},
		{"InvalidNumberThenPutOver", ksTransact(put(ekItem{"sk": ekS("3"), "x": voN("abc")}), over(nil))},
		{"PutOverThenDuplicateKey", ksTransact(over(nil), put(nil))},
		{"DuplicateKeyThenPutOver", ksTransact(put(nil), over(nil))},
		{"PutOverThenNoOperation", ksTransact(over(nil), dynamodbtypes.TransactWriteItem{})},
		{"NoOperationThenPutOver", ksTransact(dynamodbtypes.TransactWriteItem{}, over(nil))},

		// an update that grows an item is the ValidationError reason of its item
		{"UpdateGrowAtLimit", isSeq(isGrown, ksTransact(isTxUpdate(k2, "SET m = :v", ekItem{":v": ksS(isGrowRoom)})))},
		{"UpdateGrowOneOver", isSeq(isGrown, ksTransact(isTxUpdate(k2, "SET m = :v", growVals)))},
		{"UpdateExistingAtLimit", ksTransact(isTxUpdate(k1, "SET n = :v", ekItem{":v": ksS(isLimit - 15)}))},
		{"UpdateExistingOneOver", ksTransact(isTxUpdate(k1, "SET n = :v", ekItem{":v": ksS(isLimit - 14)}))},
		{"UpdateNewItemOneOver", ksTransact(isTxUpdate(ekItem{"pk": ekS("a"), "sk": ekS("zz")}, "SET n = :v", ekItem{":v": ksS(isLimit - 7)}))},
		{"UpdateGrowAfterPut", isSeq(isGrown, ksTransact(put(sk("5")), isTxUpdate(k2, "SET m = :v", growVals)))},
		{"UpdateGrowBeforePut", isSeq(isGrown, ksTransact(isTxUpdate(k2, "SET m = :v", growVals), put(sk("5"))))},
		{"UpdateGrowOverFailingCondition", isSeq(isGrown, ksTransact(dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
			TableName: aws.String(tbl), Key: k2, UpdateExpression: aws.String("SET m = :v"), ConditionExpression: aws.String("attribute_exists(zzz)"),
			ExpressionAttributeValues: growVals,
		}}))},
		{"UpdateGrowThenPutOver", isSeq(isGrown, ksTransact(isTxUpdate(k2, "SET m = :v", growVals), over(sk("5"))))},
		{"PutOverThenUpdateGrow", isSeq(isGrown, ksTransact(over(sk("5")), isTxUpdate(k2, "SET m = :v", growVals)))},
		{"UpdateGrowOverGlobalKeyOverLimit", isSeq(isGrown, ksTransact(isTxUpdate(k2, "SET m = :v, g = :g", ekItem{":v": ksS(isGrowRoom - 2049), ":g": ksS(2049)})))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, ekRun(tt.fn)) })
	}
}

// DynamoDB Local sizes the values of an UpdateItem before it looks at the item, and fails an update
// whose SET and ADD operands (the names of their targets and the values) are over 409600 bytes by
// themselves, ahead of the condition, the unused names and values and the
// ReturnValuesOnConditionCheckFailure; in a TransactWriteItems it fails the whole request. minidyn
// sizes the item the update would store, after the condition, so a failing condition is
// reported as such and a transaction cancels the item with the ValidationError reason. See
// "Intentional divergences" in e2e/README.md.
func TestE2E_ItemSize_UpdateValuesDivergence(t *testing.T) {
	const (
		minidyn = "minidyn"
		local   = "dynamodb-local"
		text    = "Item size to update has exceeded the maximum allowed size"
	)

	for engine, endpoint := range map[string]func(*testing.T) string{
		minidyn: setupMinidynEndpoint,
		local:   setupDynamoDBLocalEndpoint,
	} {
		t.Run(engine, func(t *testing.T) {
			client := newSDKClient(t, endpoint(t))
			ctx := context.Background()

			ekCreateTables(ctx, t, client)

			// the name and the value are 409601 bytes
			big := ekItem{":v": ksS(isLimit)}
			key := ekItem{"pk": ekS("a"), "sk": ekS("1")}
			failing := func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("attribute_exists(zzz)") }

			err := isUpdate(key, "SET n = :v", big, failing)(ctx, client)
			if engine == local {
				require.ErrorContains(t, err, text)
			} else {
				require.ErrorContains(t, err, "The conditional request failed")
			}

			err = isUpdate(key, "SET n = :v", big, func(in *dynamodb.UpdateItemInput) { in.ExpressionAttributeNames = map[string]string{"#a": "x"} })(ctx, client)
			if engine == local {
				require.ErrorContains(t, err, text)
			} else {
				require.ErrorContains(t, err, "unused in expressions")
			}

			err = ksTransact(isTxUpdate(key, "SET n = :v", big))(ctx, client)
			if engine == local {
				require.ErrorContains(t, err, "ValidationException")
				require.ErrorContains(t, err, text)
			} else {
				require.ErrorContains(t, err, "TransactionCanceledException")
				require.ErrorContains(t, err, "[ValidationError]")
			}
		})
	}
}

// DynamoDB Local answers an InternalFailure (500) for an item with an attribute name of over 50000
// bytes, whatever the size of the item: a limit of its JSON parser (Jackson's default maximum field
// name length), not DynamoDB's documented one (#344). DynamoDB answers a ValidationException for an
// item over 400 KB, and minidyn gives the size error, so they differ for a name of about 400 KB. An
// item over the size limit is reported as that, ahead of a name that is too long. See
// TestE2E_AttributeName_LongItemNameDivergence and "Intentional divergences" in e2e/README.md.
func TestE2E_ItemSize_LongAttributeNameDivergence(t *testing.T) {
	const (
		minidyn = "minidyn"
		local   = "dynamodb-local"
	)

	for engine, endpoint := range map[string]func(*testing.T) string{
		minidyn: setupMinidynEndpoint,
		local:   setupDynamoDBLocalEndpoint,
	} {
		t.Run(engine, func(t *testing.T) {
			client := newSDKClient(t, endpoint(t))
			ctx := context.Background()

			ekCreateTables(ctx, t, client)

			// the name is 409601 bytes, so the item is over the limit
			item := ksItemOf(ekItem{strings.Repeat("a", isLimit+1): ekS("")})
			err := isPut(item, nil)(ctx, client)

			if engine == local {
				require.ErrorContains(t, err, "InternalFailure")
			} else {
				require.ErrorContains(t, err, "ValidationException")
				require.ErrorContains(t, err, "Item size has exceeded the maximum allowed size")
			}
		})
	}
}

// The value bound to an expression placeholder is size-checked by DynamoDB Local only when it is a
// list or a map, sized as an item (a list is the sum of its elements, a map the names and values, no
// overhead of their own), and over 409600 bytes it is "ExpressionAttributeValues contains invalid
// value: Item size has exceeded the maximum allowed size for key :v". A string, a binary and a set
// are not checked. Local has no stable order between the size and the numbers and empty sets
// when one request has both (#341), so minidyn's order (the numbers and sets first, the size
// second) is not asserted. A Scan reports the size before the syntax of its expression, its undefined
// values and its unused values, on both engines. A PutItem and an UpdateItem differ: Local reports the
// size first, but minidyn's front-end unused-value pre-check runs before core's size check, until #243
// moves it into core, so the unused-value, syntax and undefined-value cases are Scan only (the
// ScanOver* cases show the Scan order). Which of several invalid values is reported is not stable in Local (#341): the same request with a bad number in one
// value and an oversized list in another got either error from run to run, so no case has two.
func TestE2E_ItemSize_ExpressionValues(t *testing.T) {
	list := func(elems ...dynamodbtypes.AttributeValue) dynamodbtypes.AttributeValue {
		return &dynamodbtypes.AttributeValueMemberL{Value: elems}
	}
	mp := func(m ekItem) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberM{Value: m} }
	tbl := aws.String(emptyKeyTable)
	key := ekItem{"pk": ekS("a"), "sk": ekS("1")}

	scan := func(vals ekItem, cond string) func(ctx context.Context, c *dynamodb.Client) error {
		return func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: tbl, FilterExpression: aws.String(cond), ExpressionAttributeValues: vals})

			return err
		}
	}
	put := func(vals ekItem, cond string) func(ctx context.Context, c *dynamodb.Client) error {
		return isPut(ksItemOf(nil), func(in *dynamodb.PutItemInput) {
			in.ConditionExpression, in.ExpressionAttributeValues = aws.String(cond), vals
		})
	}
	update := func(vals ekItem, cond string) func(ctx context.Context, c *dynamodb.Client) error {
		return isUpdate(key, "SET z = :a", vals, func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String(cond) })
	}

	type valueCase struct {
		name string
		vals ekItem
		cond string
	}

	cases := []valueCase{
		{"ListAtLimit", ekItem{":b": list(ksS(isLimit))}, "x = :b"},
		{"ListOver", ekItem{":b": list(ksS(isLimit + 1))}, "x = :b"},
		{"ListOfBinaryAtLimit", ekItem{":b": list(ksB(isLimit))}, "x = :b"},
		{"ListOfBinaryOver", ekItem{":b": list(ksB(isLimit + 1))}, "x = :b"},
		{"MapAtLimit", ekItem{":b": mp(ekItem{"k": ksS(isLimit - 1)})}, "x = :b"},
		{"MapOver", ekItem{":b": mp(ekItem{"k": ksS(isLimit)})}, "x = :b"},
		{"MapLongNameAtLimit", ekItem{":b": mp(ekItem{"kkkkk": ksS(isLimit - 5)})}, "x = :b"},
		{"MapLongNameOver", ekItem{":b": mp(ekItem{"kkkkk": ksS(isLimit - 4)})}, "x = :b"},
		{"NestedListAtLimit", ekItem{":b": list(list(ksS(isLimit - 4)))}, "x = :b"},
		{"NestedListOver", ekItem{":b": list(list(ksS(isLimit - 3)))}, "x = :b"},
		{"ListWithNumberAtLimit", ekItem{":b": list(voN("12"), ksS(isLimit-2))}, "x = :b"},
		{"ListWithNumberOver", ekItem{":b": list(voN("12"), ksS(isLimit-1))}, "x = :b"},
		{"LongKeyName", ekItem{":bbbbbbbbbb": list(ksS(isLimit + 1))}, "x = :bbbbbbbbbb"},

		// a string, a binary and a set are not checked
		{"StringOver", ekItem{":b": ksS(isLimit + 1)}, "x = :b"},
		{"BinaryOver", ekItem{":b": ksB(isLimit + 1)}, "x = :b"},
		{"StringSetOver", ekItem{":b": &dynamodbtypes.AttributeValueMemberSS{Value: []string{strings.Repeat("a", isLimit+1)}}}, "x = :b"},
		{"BinarySetOver", ekItem{":b": &dynamodbtypes.AttributeValueMemberBS{Value: [][]byte{make([]byte, isLimit+1)}}}, "x = :b"},

		// BadNumberInsideOver (one map with an entry at the limit and a bad number) is not asserted:
		// Local answers the size or the number from run to run (#341); minidyn gives the number.

		// a Scan reports the size before the syntax of the expression, an undefined value and an unused value
		{"OverUnusedValue", ekItem{":b": ksS(1), ":z": list(ksS(isLimit + 1))}, "x = :b"},
		{"OverSyntaxError", ekItem{":b": list(ksS(isLimit + 1))}, "x = "},
		{"OverUndefinedValue", ekItem{":b": list(ksS(isLimit + 1))}, "x = :b AND y = :u"},
	}

	scanOnly := map[string]bool{"OverUnusedValue": true, "OverSyntaxError": true, "OverUndefinedValue": true}

	var tests []ikCase

	for _, c := range cases {
		tests = append(tests, ikCase{"Scan" + c.name, scan(c.vals, c.cond)})

		if scanOnly[c.name] {
			continue
		}

		tests = append(tests, ikCase{"Put" + c.name, put(c.vals, c.cond)})

		if _, ok := c.vals[":a"]; !ok {
			vals := ekItem{":a": ekS("x")}
			for k, v := range c.vals {
				vals[k] = v
			}

			tests = append(tests, ikCase{"Update" + c.name, update(vals, c.cond)})
		}
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, ekRun(tt.fn)) })
	}
}
