package e2e

import (
	"context"
	"sort"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// Key size limits (#274): a partition key value is at most 2048 bytes and a sort key value at most
// 1024, for the table and for every index. S counts UTF-8 bytes, B raw bytes. A table key over the
// limit is "Hash primary key values must be under 2048 bytes, ...", an index key "Size limit
// exceeded", a Query range key operand "Aggregated size of all range keys ...". The cases use
// the tables of parity_empty_key_values_test.go.

func ksS(n int) dynamodbtypes.AttributeValue { return ekS(strings.Repeat("a", n)) }

func ksRunes(r string, n int) dynamodbtypes.AttributeValue { return ekS(strings.Repeat(r, n)) }

func ksB(n int) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberB{Value: make([]byte, n)}
}

// ksItemOf is an item of the S table with the key a/2 and the attributes in extra, a nil value
// leaving the attribute out.
func ksItemOf(extra ekItem) ekItem {
	item := ekItem{"pk": ekS("a"), "sk": ekS("2")}

	for k, v := range extra {
		if v == nil {
			delete(item, k)

			continue
		}

		item[k] = v
	}

	return item
}

func ksPut(table string, item ekItem, mod func(*dynamodb.PutItemInput)) func(ctx context.Context, c *dynamodb.Client) error {
	return func(ctx context.Context, c *dynamodb.Client) error {
		in := &dynamodb.PutItemInput{TableName: aws.String(table), Item: item}
		if mod != nil {
			mod(in)
		}

		_, err := c.PutItem(ctx, in)

		return err
	}
}

func ksBatch(table string, reqs ...dynamodbtypes.WriteRequest) func(ctx context.Context, c *dynamodb.Client) error {
	return func(ctx context.Context, c *dynamodb.Client) error {
		_, err := c.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{table: reqs}})

		return err
	}
}

func ksBatchPut(item ekItem) dynamodbtypes.WriteRequest {
	return dynamodbtypes.WriteRequest{PutRequest: &dynamodbtypes.PutRequest{Item: item}}
}

func ksBatchDelete(key ekItem) dynamodbtypes.WriteRequest {
	return dynamodbtypes.WriteRequest{DeleteRequest: &dynamodbtypes.DeleteRequest{Key: key}}
}

func ksTransact(items ...dynamodbtypes.TransactWriteItem) func(ctx context.Context, c *dynamodb.Client) error {
	return func(ctx context.Context, c *dynamodb.Client) error {
		_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})

		return err
	}
}

func ksQuery(table, index, cond string, vals ekItem, mod func(*dynamodb.QueryInput)) func(ctx context.Context, c *dynamodb.Client) error {
	return func(ctx context.Context, c *dynamodb.Client) error {
		in := &dynamodb.QueryInput{TableName: aws.String(table), KeyConditionExpression: aws.String(cond), ExpressionAttributeValues: vals}
		if index != "" {
			in.IndexName = aws.String(index)
		}

		if mod != nil {
			mod(in)
		}

		_, err := c.Query(ctx, in)

		return err
	}
}

func ksSetIndexKey(attr string, v dynamodbtypes.AttributeValue, mod func(*dynamodb.UpdateItemInput)) func(ctx context.Context, c *dynamodb.Client) error {
	return func(ctx context.Context, c *dynamodb.Client) error {
		in := &dynamodb.UpdateItemInput{
			TableName: aws.String(emptyKeyTable), Key: ekItem{"pk": ekS("a"), "sk": ekS("1")},
			UpdateExpression: aws.String("SET " + attr + " = :v"), ExpressionAttributeValues: ekItem{":v": v},
		}
		if mod != nil {
			mod(in)
		}

		_, err := c.UpdateItem(ctx, in)

		return err
	}
}

func ksPutCases() []ikCase {
	over, binary := emptyKeyTable, emptyKeyBinTable
	e := ekS("")
	num := voN("1")
	binItem := func(extra ekItem) ekItem {
		item := ekItem{"pk": ekB(1), "sk": ekB(1)}
		for k, v := range extra {
			item[k] = v
		}

		return item
	}

	return []ikCase{
		{"HashAtLimit", ksPut(over, ksItemOf(ekItem{"pk": ksS(2048)}), nil)},
		{"HashOver", ksPut(over, ksItemOf(ekItem{"pk": ksS(2049)}), nil)},
		{"RangeAtLimit", ksPut(over, ksItemOf(ekItem{"sk": ksS(1024)}), nil)},
		{"RangeOver", ksPut(over, ksItemOf(ekItem{"sk": ksS(1025)}), nil)},
		{"BothOver", ksPut(over, ksItemOf(ekItem{"pk": ksS(2049), "sk": ksS(1025)}), nil)},
		{"HashTwoByteRunesAtLimit", ksPut(over, ksItemOf(ekItem{"pk": ksRunes("é", 1024)}), nil)},
		{"HashTwoByteRunesOver", ksPut(over, ksItemOf(ekItem{"pk": ksRunes("é", 1025)}), nil)},
		{"HashThreeByteRunesAtLimit", ksPut(over, ksItemOf(ekItem{"pk": ksRunes("€", 682)}), nil)},
		{"HashThreeByteRunesOver", ksPut(over, ksItemOf(ekItem{"pk": ksRunes("€", 683)}), nil)},
		{"HashFourByteRunesAtLimit", ksPut(over, ksItemOf(ekItem{"pk": ksRunes("😀", 512)}), nil)},
		{"HashFourByteRunesOver", ksPut(over, ksItemOf(ekItem{"pk": ksRunes("😀", 513)}), nil)},
		{"RangeTwoByteRunesAtLimit", ksPut(over, ksItemOf(ekItem{"sk": ksRunes("é", 512)}), nil)},
		{"RangeTwoByteRunesOver", ksPut(over, ksItemOf(ekItem{"sk": ksRunes("é", 513)}), nil)},
		{"GlobalHashAtLimit", ksPut(over, ksItemOf(ekItem{"g": ksS(2048)}), nil)},
		{"GlobalHashOver", ksPut(over, ksItemOf(ekItem{"g": ksS(2049)}), nil)},
		{"GlobalRangeAtLimit", ksPut(over, ksItemOf(ekItem{"g": ekS("g"), "gs": ksS(1024)}), nil)},
		{"GlobalRangeOver", ksPut(over, ksItemOf(ekItem{"g": ekS("g"), "gs": ksS(1025)}), nil)},
		{"GlobalRangeOverWithoutHash", ksPut(over, ksItemOf(ekItem{"gs": ksS(1025)}), nil)},
		{"LocalRangeAtLimit", ksPut(over, ksItemOf(ekItem{"l": ksS(1024)}), nil)},
		{"LocalRangeOver", ksPut(over, ksItemOf(ekItem{"l": ksS(1025)}), nil)},
		{"NonKeyAttributeIsNotLimited", ksPut(over, ksItemOf(ekItem{"n": ksS(5000)}), nil)},

		{"BinaryHashAtLimit", ksPut(binary, binItem(ekItem{"pk": ksB(2048)}), nil)},
		{"BinaryHashOver", ksPut(binary, binItem(ekItem{"pk": ksB(2049)}), nil)},
		{"BinaryRangeAtLimit", ksPut(binary, binItem(ekItem{"sk": ksB(1024)}), nil)},
		{"BinaryRangeOver", ksPut(binary, binItem(ekItem{"sk": ksB(1025)}), nil)},
		{"BinaryGlobalHashOver", ksPut(binary, binItem(ekItem{"gb": ksB(2049)}), nil)},
		{"BinaryGlobalRangeAtLimit", ksPut(binary, binItem(ekItem{"gb": ksB(1), "gbs": ksB(1024)}), nil)},
		{"BinaryGlobalRangeOver", ksPut(binary, binItem(ekItem{"gb": ksB(1), "gbs": ksB(1025)}), nil)},

		// the attributes of the primary key are checked one by one, hash first, each as missing,
		// of the wrong type, empty, then oversized; a missing attribute ends the walk
		{"HashOverRangeMissing", ksPut(over, ksItemOf(ekItem{"pk": ksS(2049), "sk": nil}), nil)},
		{"HashMissingRangeOver", ksPut(over, ksItemOf(ekItem{"pk": nil, "sk": ksS(1025)}), nil)},
		{"HashOverRangeEmpty", ksPut(over, ksItemOf(ekItem{"pk": ksS(2049), "sk": e}), nil)},
		{"HashEmptyRangeOver", ksPut(over, ksItemOf(ekItem{"pk": e, "sk": ksS(1025)}), nil)},
		{"HashOverRangeWrongType", ksPut(over, ksItemOf(ekItem{"pk": ksS(2049), "sk": num}), nil)},
		{"HashWrongTypeRangeOver", ksPut(over, ksItemOf(ekItem{"pk": num, "sk": ksS(1025)}), nil)},
		{"HashBinaryOverUnderS", ksPut(over, ksItemOf(ekItem{"pk": ksB(2049)}), nil)},
		{"RangeBinaryOverUnderS", ksPut(over, ksItemOf(ekItem{"sk": ksB(1025)}), nil)},
		{"HashWrongTypeRangeEmpty", ksPut(over, ksItemOf(ekItem{"pk": num, "sk": e}), nil)},
		{"HashMissingRangeEmpty", ksPut(over, ksItemOf(ekItem{"pk": nil, "sk": e}), nil)},
		{"HashMissingRangeWrongType", ksPut(over, ksItemOf(ekItem{"pk": nil, "sk": num}), nil)},
		{"HashEmptyRangeWrongType", ksPut(over, ksItemOf(ekItem{"pk": e, "sk": num}), nil)},
		{"HashEmptyBinaryRangeOver", ksPut(over, ksItemOf(ekItem{"pk": ekB(), "sk": ksS(1025)}), nil)},

		// then the indexes, local before global, the hash key before the range key
		{"RangeOverGlobalEmpty", ksPut(over, ksItemOf(ekItem{"sk": ksS(1025), "g": e}), nil)},
		{"RangeOverGlobalWrongType", ksPut(over, ksItemOf(ekItem{"sk": ksS(1025), "g": num}), nil)},
		{"RangeEmptyGlobalOver", ksPut(over, ksItemOf(ekItem{"sk": e, "g": ksS(2049)}), nil)},
		{"RangeWrongTypeGlobalOver", ksPut(over, ksItemOf(ekItem{"sk": num, "g": ksS(2049)}), nil)},
		{"RangeMissingGlobalOver", ksPut(over, ksItemOf(ekItem{"sk": nil, "g": ksS(2049)}), nil)},
		{"RangeMissingGlobalEmpty", ksPut(over, ksItemOf(ekItem{"sk": nil, "g": e}), nil)},
		{"HashMissingGlobalWrongType", ksPut(over, ksItemOf(ekItem{"pk": nil, "g": num}), nil)},
		{"LocalOverGlobalEmpty", ksPut(over, ksItemOf(ekItem{"l": ksS(1025), "g": e}), nil)},
		{"LocalEmptyGlobalOver", ksPut(over, ksItemOf(ekItem{"l": e, "g": ksS(2049)}), nil)},
		{"LocalWrongTypeGlobalOver", ksPut(over, ksItemOf(ekItem{"l": num, "g": ksS(2049)}), nil)},
		{"LocalOverGlobalWrongType", ksPut(over, ksItemOf(ekItem{"l": ksS(1025), "g": num}), nil)},
		{"GlobalHashOverRangeWrongType", ksPut(over, ksItemOf(ekItem{"g": ksS(2049), "gs": num}), nil)},
		{"GlobalHashWrongTypeRangeOver", ksPut(over, ksItemOf(ekItem{"g": num, "gs": ksS(1025)}), nil)},
		{"GlobalHashOverRangeEmpty", ksPut(over, ksItemOf(ekItem{"g": ksS(2049), "gs": e}), nil)},
		{"GlobalHashEmptyRangeOver", ksPut(over, ksItemOf(ekItem{"g": e, "gs": ksS(1025)}), nil)},
		{"GlobalHashAndRangeOver", ksPut(over, ksItemOf(ekItem{"g": ksS(2049), "gs": ksS(1025)}), nil)},
		{"GlobalWrongTypeLocalOver", ksPut(over, ksItemOf(ekItem{"g": num, "l": ksS(1025)}), nil)},

		// the numbers and sets of the item come first, the key before the condition
		{"HashOverInvalidNumber", ksPut(over, ksItemOf(ekItem{"pk": ksS(2049), "n": voN("abc")}), nil)},
		{"GlobalOverInvalidNumber", ksPut(over, ksItemOf(ekItem{"g": ksS(2049), "n": voN("abc")}), nil)},
		{"HashOverEmptySet", ksPut(over, ksItemOf(ekItem{"pk": ksS(2049), "n": &dynamodbtypes.AttributeValueMemberSS{Value: []string{}}}), nil)},
		{"HashOverUndeclaredConditionName", ksPut(over, ksItemOf(ekItem{"pk": ksS(2049)}), func(in *dynamodb.PutItemInput) {
			in.ConditionExpression = aws.String("#a = :v")
		})},
		{"RangeOverUndeclaredConditionName", ksPut(over, ksItemOf(ekItem{"sk": ksS(1025)}), func(in *dynamodb.PutItemInput) {
			in.ConditionExpression = aws.String("#a = :v")
		})},
		{"GlobalOverUndeclaredConditionName", ksPut(over, ksItemOf(ekItem{"g": ksS(2049)}), func(in *dynamodb.PutItemInput) {
			in.ConditionExpression = aws.String("#a = :v")
		})},
		{"HashOverFailingCondition", ksPut(over, ksItemOf(ekItem{"pk": ksS(2049)}), func(in *dynamodb.PutItemInput) {
			in.ConditionExpression = aws.String("attribute_exists(zzz)")
		})},
		{"GlobalOverFailingCondition", ksPut(over, ksItemOf(ekItem{"g": ksS(2049)}), func(in *dynamodb.PutItemInput) {
			in.ConditionExpression = aws.String("attribute_exists(zzz)")
		})},
	}
}

func TestE2E_KeySize_Put(t *testing.T) {
	for _, tt := range ksPutCases() {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, recordedTexts(ekRun(tt.fn))) })
	}
}

func TestE2E_KeySize_KeyMaps(t *testing.T) {
	tbl := aws.String(emptyKeyTable)
	e, num := ekS(""), voN("1")

	keys := []struct {
		name string
		key  ekItem
	}{
		{"HashAtLimit", ekItem{"pk": ksS(2048), "sk": ekS("1")}},
		{"RangeAtLimit", ekItem{"pk": ekS("a"), "sk": ksS(1024)}},
		{"HashOver", ekItem{"pk": ksS(2049), "sk": ekS("1")}},
		{"RangeOver", ekItem{"pk": ekS("a"), "sk": ksS(1025)}},
		{"HashOverRangeEmpty", ekItem{"pk": ksS(2049), "sk": e}},
		{"HashEmptyRangeOver", ekItem{"pk": e, "sk": ksS(1025)}},
		{"HashOverRangeWrongType", ekItem{"pk": ksS(2049), "sk": num}},
		{"HashWrongTypeRangeOver", ekItem{"pk": num, "sk": ksS(1025)}},
		{"HashWrongTypeRangeEmpty", ekItem{"pk": num, "sk": e}},
		{"HashEmptyBinary", ekItem{"pk": ekB(), "sk": ekS("1")}},
		{"RangeBinaryOver", ekItem{"pk": ekS("a"), "sk": ksB(1025)}},
		{"HashOverWrongRangeName", ekItem{"pk": ksS(2049), "zz": ekS("1")}},
		{"RangeOverWrongHashName", ekItem{"zz": ekS("a"), "sk": ksS(1025)}},
		{"HashOverExtraAttribute", ekItem{"pk": ksS(2049), "sk": ekS("1"), "x": ekS("1")}},
		{"HashOverNoRange", ekItem{"pk": ksS(2049)}},
	}

	for _, k := range keys {
		ops := map[string]func(ctx context.Context, c *dynamodb.Client) error{
			"Get": func(ctx context.Context, c *dynamodb.Client) error {
				_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: tbl, Key: k.key})

				return err
			},
			"Delete": func(ctx context.Context, c *dynamodb.Client) error {
				_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: tbl, Key: k.key})

				return err
			},
			"Update": func(ctx context.Context, c *dynamodb.Client) error {
				_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName: tbl, Key: k.key, UpdateExpression: aws.String("SET x = :v"), ExpressionAttributeValues: ekItem{":v": ekS("1")},
				})

				return err
			},
			"BatchGet": func(ctx context.Context, c *dynamodb.Client) error {
				_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
					emptyKeyTable: {Keys: []ekItem{k.key}},
				}})

				return err
			},
			"BatchDelete": ksBatch(emptyKeyTable, ksBatchDelete(k.key)),
		}

		for op, fn := range ops {
			t.Run(op+k.name, func(t *testing.T) { RunE2E(t, ekRun(fn)) })
		}
	}

	// the key comes before the placeholders and the numbers of the expressions
	over := ekItem{"pk": ksS(2049), "sk": ekS("1")}
	more := []ikCase{
		{"UpdateHashOverUndeclaredName", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: tbl, Key: over, UpdateExpression: aws.String("SET #a = :v"), ExpressionAttributeValues: ekItem{":v": ekS("1")}})

			return err
		}},
		{"UpdateHashOverInvalidNumber", ksSetNumberOnKey(over)},
		{"DeleteHashOverUndeclaredName", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: tbl, Key: over, ConditionExpression: aws.String("attribute_exists(#a)")})

			return err
		}},
		{"GetHashOverProjectionSyntaxError", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: tbl, Key: over, ProjectionExpression: aws.String("a b")})

			return err
		}},
	}

	for _, tt := range more {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, ekRun(tt.fn)) })
	}
}

func ksSetNumberOnKey(key ekItem) func(ctx context.Context, c *dynamodb.Client) error {
	return func(ctx context.Context, c *dynamodb.Client) error {
		_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: aws.String(emptyKeyTable), Key: key, UpdateExpression: aws.String("SET x = :v"), ExpressionAttributeValues: ekItem{":v": voN("abc")},
		})

		return err
	}
}

// UpdateItem of an index key, on an item that exists. A local index key over its limit is the
// intentional divergence of TestE2E_KeySize_LocalUpdateDivergence.
func TestE2E_KeySize_UpdateIndexKeys(t *testing.T) {
	e, num := ekS(""), voN("1")
	failing := func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("attribute_exists(zzz)") }
	undeclared := func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String("#a = :v") }

	tests := []ikCase{
		{"GlobalHashAtLimit", ksSetIndexKey("g", ksS(2048), nil)},
		{"GlobalHashOver", ksSetIndexKey("g", ksS(2049), nil)},
		{"GlobalRangeAtLimit", ksSetIndexKey("gs", ksS(1024), nil)},
		{"GlobalRangeOver", ksSetIndexKey("gs", ksS(1025), nil)},
		{"LocalRangeAtLimit", ksSetIndexKey("l", ksS(1024), nil)},
		{"NonKeyAttributeIsNotLimited", ksSetIndexKey("n", ksS(5000), nil)},
		{"GlobalHashOverFailingCondition", ksSetIndexKey("g", ksS(2049), failing)},
		{"GlobalHashOverUndeclaredConditionName", ksSetIndexKey("g", ksS(2049), undeclared)},
		{"GlobalRangeOverReturnValues", ksSetIndexKey("gs", ksS(1025), func(in *dynamodb.UpdateItemInput) { in.ReturnValues = dynamodbtypes.ReturnValueUpdatedNew })},
		{"GlobalHashOverRangeEmpty", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String(emptyKeyTable), Key: ekItem{"pk": ekS("a"), "sk": ekS("1")},
				UpdateExpression: aws.String("SET g = :a, gs = :e"), ExpressionAttributeValues: ekItem{":a": ksS(2049), ":e": e},
			})

			return err
		}},
		{"GlobalRangeOverHashEmpty", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String(emptyKeyTable), Key: ekItem{"pk": ekS("a"), "sk": ekS("1")},
				UpdateExpression: aws.String("SET gs = :a, g = :e"), ExpressionAttributeValues: ekItem{":a": ksS(1025), ":e": e},
			})

			return err
		}},
		{"GlobalRangeOverHashWrongType", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String(emptyKeyTable), Key: ekItem{"pk": ekS("a"), "sk": ekS("1")},
				UpdateExpression: aws.String("SET gs = :a, g = :e"), ExpressionAttributeValues: ekItem{":a": ksS(1025), ":e": num},
			})

			return err
		}},
		{"MissingItemGlobalHashOver", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String(emptyKeyTable), Key: ekItem{"pk": ekS("zz"), "sk": ekS("zz")},
				UpdateExpression: aws.String("SET g = :a"), ExpressionAttributeValues: ekItem{":a": ksS(2049)},
			})

			return err
		}},
		{"BinaryGlobalHashOver", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String(emptyKeyBinTable), Key: ekItem{"pk": ekB(1), "sk": ekB(1)},
				UpdateExpression: aws.String("SET gb = :a"), ExpressionAttributeValues: ekItem{":a": ksB(2049)},
			})

			return err
		}},
		{"BinaryGlobalRangeOver", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String(emptyKeyBinTable), Key: ekItem{"pk": ekB(1), "sk": ekB(1)},
				UpdateExpression: aws.String("SET gbs = :a"), ExpressionAttributeValues: ekItem{":a": ksB(1025)},
			})

			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, recordedTexts(ekRun(func(ctx context.Context, c *dynamodb.Client) error {
				return tt.fn(ctx, c)
			})))
		})
	}
}

func TestE2E_KeySize_Query(t *testing.T) {
	a := ekS("a")
	e, num := ekS(""), voN("1")
	ks, kb := emptyKeyTable, emptyKeyBinTable

	cond := "pk = :p AND sk = :s"
	between := "pk = :p AND sk BETWEEN :a AND :b"
	gcond := "g = :p AND gs = :s"
	lcond := "pk = :p AND l = :s"

	tests := []ikCase{
		{"RangeEqualsAtLimit", ksQuery(ks, "", cond, ekItem{":p": a, ":s": ksS(1024)}, nil)},
		{"RangeEqualsOver", ksQuery(ks, "", cond, ekItem{":p": a, ":s": ksS(1025)}, nil)},
		{"RangeLessOver", ksQuery(ks, "", "pk = :p AND sk < :s", ekItem{":p": a, ":s": ksS(1025)}, nil)},
		{"RangeLessEqualOver", ksQuery(ks, "", "pk = :p AND sk <= :s", ekItem{":p": a, ":s": ksS(1025)}, nil)},
		{"RangeGreaterOver", ksQuery(ks, "", "pk = :p AND sk > :s", ekItem{":p": a, ":s": ksS(5000)}, nil)},
		{"RangeGreaterEqualOver", ksQuery(ks, "", "pk = :p AND sk >= :s", ekItem{":p": a, ":s": ksS(1025)}, nil)},
		{"ReversedOperandsOver", ksQuery(ks, "", ":p = pk AND :s < sk", ekItem{":p": a, ":s": ksS(1025)}, nil)},
		{"BeginsWithAtLimit", ksQuery(ks, "", "pk = :p AND begins_with(sk, :s)", ekItem{":p": a, ":s": ksS(1024)}, nil)},
		{"BeginsWithOver", ksQuery(ks, "", "pk = :p AND begins_with(sk, :s)", ekItem{":p": a, ":s": ksS(1025)}, nil)},
		{"TwoByteRunesAtLimit", ksQuery(ks, "", cond, ekItem{":p": a, ":s": ksRunes("é", 512)}, nil)},
		{"TwoByteRunesOver", ksQuery(ks, "", cond, ekItem{":p": a, ":s": ksRunes("é", 513)}, nil)},
		{"BetweenAtLimit", ksQuery(ks, "", between, ekItem{":p": a, ":a": ksS(1000), ":b": ksS(1024)}, nil)},
		{"BetweenHighOver", ksQuery(ks, "", between, ekItem{":p": a, ":a": a, ":b": ksS(1025)}, nil)},
		{"BetweenBothOver", ksQuery(ks, "", between, ekItem{":p": a, ":a": ksS(1025), ":b": ksS(1026)}, nil)},
		{"BetweenBoundsSumOverLimit", ksQuery(ks, "", between, ekItem{":p": a, ":a": ksS(513), ":b": ksS(514)}, nil)},
		{"PartitionKeyIsNotLimited", ksQuery(ks, "", "pk = :p", ekItem{":p": ksS(3000)}, nil)},
		{"PartitionKeyOverRangeOk", ksQuery(ks, "", cond, ekItem{":p": ksS(3000), ":s": a}, nil)},
		{"PartitionKeyOverRangeOver", ksQuery(ks, "", cond, ekItem{":p": ksS(3000), ":s": ksS(1025)}, nil)},
		{"GlobalHashIsNotLimited", ksQuery(ks, "by-g", "g = :p", ekItem{":p": ksS(3000)}, nil)},
		{"GlobalRangeAtLimit", ksQuery(ks, "by-g", gcond, ekItem{":p": a, ":s": ksS(1024)}, nil)},
		{"GlobalRangeOver", ksQuery(ks, "by-g", gcond, ekItem{":p": a, ":s": ksS(1025)}, nil)},
		{"GlobalBeginsWithOver", ksQuery(ks, "by-g", "g = :p AND begins_with(gs, :s)", ekItem{":p": a, ":s": ksS(1025)}, nil)},
		{"LocalRangeAtLimit", ksQuery(ks, "by-l", lcond, ekItem{":p": a, ":s": ksS(1024)}, nil)},
		{"LocalRangeOver", ksQuery(ks, "by-l", lcond, ekItem{":p": a, ":s": ksS(1025)}, nil)},
		{"BinaryRangeAtLimit", ksQuery(kb, "", cond, ekItem{":p": ekB(1), ":s": ksB(1024)}, nil)},
		{"BinaryRangeOver", ksQuery(kb, "", cond, ekItem{":p": ekB(1), ":s": ksB(1025)}, nil)},
		{"BinaryPartitionKeyIsNotLimited", ksQuery(kb, "", "pk = :p", ekItem{":p": ksB(3000)}, nil)},
		{"BinaryGlobalRangeOver", ksQuery(kb, "by-b", "gb = :p AND gbs = :s", ekItem{":p": ekB(1), ":s": ksB(1025)}, nil)},

		// the size of a range key operand is read before its type
		{"BinaryOperandOverUnderS", ksQuery(ks, "", cond, ekItem{":p": a, ":s": ksB(1025)}, nil)},
		{"BinaryOperandOverUnderGlobalS", ksQuery(ks, "by-g", gcond, ekItem{":p": a, ":s": ksB(1025)}, nil)},
		{"BinaryOperandAtLimitUnderS", ksQuery(ks, "", cond, ekItem{":p": a, ":s": ksB(1024)}, nil)},
		// the partition key's own checks come first, its empty value and its type
		{"HashEmptyRangeOver", ksQuery(ks, "", cond, ekItem{":p": e, ":s": ksS(1025)}, nil)},
		{"HashWrongTypeRangeOver", ksQuery(ks, "", cond, ekItem{":p": num, ":s": ksS(1025)}, nil)},
		{"GlobalHashWrongTypeRangeOver", ksQuery(ks, "by-g", gcond, ekItem{":p": ksB(1), ":s": ksS(1025)}, nil)},
		{"GlobalHashEmptyRangeOver", ksQuery(ks, "by-g", gcond, ekItem{":p": e, ":s": ksS(1025)}, nil)},
		{"HashOverRangeEmpty", ksQuery(ks, "", cond, ekItem{":p": ksS(3000), ":s": e}, nil)},
		// the range key operand's size comes before its empty value, after the BETWEEN bounds' own
		{"BetweenLowEmptyHighOver", ksQuery(ks, "", between, ekItem{":p": a, ":a": e, ":b": ksS(1025)}, nil)},
		{"BetweenLowOverHighEmpty", ksQuery(ks, "", between, ekItem{":p": a, ":a": ksS(1025), ":b": e}, nil)},
		{"BetweenReversedOver", ksQuery(ks, "", between, ekItem{":p": a, ":a": ksS(1025), ":b": ekS("A")}, nil)},
		{"BetweenTwoTypesOver", ksQuery(ks, "", between, ekItem{":p": a, ":a": num, ":b": ksS(1025)}, nil)},
		{"OverBadSelect", ksQuery(ks, "", cond, ekItem{":p": a, ":s": ksS(1025)}, func(in *dynamodb.QueryInput) {
			in.Select = dynamodbtypes.SelectAllProjectedAttributes
		})},
		{"OverUnknownIndex", ksQuery(ks, "zz", cond, ekItem{":p": a, ":s": ksS(1025)}, nil)},
		{"OverFilterUndeclaredName", ksQuery(ks, "", cond, ekItem{":p": a, ":s": ksS(1025)}, func(in *dynamodb.QueryInput) {
			in.FilterExpression = aws.String("#z = :p")
		})},

		// an ExclusiveStartKey is not measured, nor is a Scan filter
		{"StartKeyHashOver", ksQuery(ks, "", "pk = :p", ekItem{":p": ksS(2049)}, func(in *dynamodb.QueryInput) {
			in.ExclusiveStartKey = ekItem{"pk": ksS(2049), "sk": ekS("1")}
		})},
		{"StartKeyRangeOver", ksQuery(ks, "", "pk = :p", ekItem{":p": a}, func(in *dynamodb.QueryInput) {
			in.ExclusiveStartKey = ekItem{"pk": a, "sk": ksS(1025)}
		})},
		{"StartKeyGlobalRangeOver", ksQuery(ks, "by-g", "g = :p", ekItem{":p": ekS("g1")}, func(in *dynamodb.QueryInput) {
			in.ExclusiveStartKey = ekItem{"pk": a, "sk": ekS("1"), "g": ekS("g1"), "gs": ksS(1025)}
		})},
		{"StartKeyLocalRangeOver", ksQuery(ks, "by-l", "pk = :p", ekItem{":p": a}, func(in *dynamodb.QueryInput) {
			in.ExclusiveStartKey = ekItem{"pk": a, "sk": ekS("1"), "l": ksS(1025)}
		})},
		{"BinaryStartKeyRangeOver", ksQuery(kb, "", "pk = :p", ekItem{":p": ekB(1)}, func(in *dynamodb.QueryInput) {
			in.ExclusiveStartKey = ekItem{"pk": ekB(1), "sk": ksB(1025)}
		})},
		{"ScanStartKeyHashOver", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(ks), ExclusiveStartKey: ekItem{"pk": ksS(2049), "sk": ekS("1")}})

			return err
		}},
		{"ScanStartKeyRangeOver", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(ks), ExclusiveStartKey: ekItem{"pk": a, "sk": ksS(1025)}})

			return err
		}},
		{"ScanFilterWithOverOperand", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{
				TableName: aws.String(ks), FilterExpression: aws.String("sk = :s"), ExpressionAttributeValues: ekItem{":s": ksS(1025)},
			})

			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, ekRun(tt.fn)) })
	}
}

func TestE2E_KeySize_Batches(t *testing.T) {
	ks := emptyKeyTable
	e := ekS("")
	over := ksItemOf(ekItem{"pk": ksS(2049)})
	good := ksItemOf(nil)
	overKey := ekItem{"pk": ksS(2049), "sk": ekS("2")}
	goodKey := ekItem{"pk": ekS("a"), "sk": ekS("2")}

	tests := []ikCase{
		{"PutAtLimits", ksBatch(ks, ksBatchPut(ksItemOf(ekItem{"pk": ksS(2048), "sk": ksS(1024)})))},
		{"PutHashOver", ksBatch(ks, ksBatchPut(over))},
		{"PutRangeOver", ksBatch(ks, ksBatchPut(ksItemOf(ekItem{"sk": ksS(1025)})))},
		{"PutGlobalOver", ksBatch(ks, ksBatchPut(ksItemOf(ekItem{"g": ksS(2049)})))},
		{"PutLocalOver", ksBatch(ks, ksBatchPut(ksItemOf(ekItem{"l": ksS(1025)})))},
		{"DeleteHashOver", ksBatch(ks, ksBatchDelete(overKey))},
		{"DeleteRangeOver", ksBatch(ks, ksBatchDelete(ekItem{"pk": ekS("a"), "sk": ksS(1025)}))},
		{"SecondRequestOver", ksBatch(ks, ksBatchPut(good), ksBatchPut(over))},
		// the requests are checked in order, the numbers of all of them first
		{"OverThenEmpty", ksBatch(ks, ksBatchPut(over), ksBatchPut(ksItemOf(ekItem{"pk": e})))},
		{"EmptyThenOver", ksBatch(ks, ksBatchPut(ksItemOf(ekItem{"pk": e})), ksBatchPut(over))},
		{"OverThenDuplicate", ksBatch(ks, ksBatchPut(over), ksBatchPut(good), ksBatchDelete(goodKey))},
		{"DuplicateThenOver", ksBatch(ks, ksBatchPut(good), ksBatchDelete(goodKey), ksBatchPut(over))},
		{"OverThenInvalidNumber", ksBatch(ks, ksBatchPut(over), ksBatchPut(ksItemOf(ekItem{"n": voN("abc")})))},
		{"OverTwice", ksBatch(ks, ksBatchPut(over), ksBatchPut(over))},
		{"BinaryPutHashOver", ksBatch(emptyKeyBinTable, ksBatchPut(ekItem{"pk": ksB(2049), "sk": ekB(1)}))},
		{"BinaryDeleteRangeOver", ksBatch(emptyKeyBinTable, ksBatchDelete(ekItem{"pk": ekB(1), "sk": ksB(1025)}))},
		{"GetAtLimits", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				ks: {Keys: []ekItem{{"pk": ksS(2048), "sk": ksS(1024)}}},
			}})

			return err
		}},
		{"GetSecondKeyOver", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				ks: {Keys: []ekItem{goodKey, overKey}},
			}})

			return err
		}},
		{"GetOverProjectionSyntaxError", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				ks: {Keys: []ekItem{overKey}, ProjectionExpression: aws.String("a b")},
			}})

			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, recordedTexts(ekRun(tt.fn))) })
	}
}

// Inside a transaction an oversized primary key is the ValidationError cancellation reason of its
// item, whatever the operation, and an oversized index key an error of the whole request.
func TestE2E_KeySize_Transactions(t *testing.T) {
	tbl := aws.String(emptyKeyTable)
	over := ekItem{"pk": ksS(2049), "sk": ekS("2")}
	overRange := ekItem{"pk": ekS("a"), "sk": ksS(1025)}
	num := voN("1")

	put := func(item ekItem) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: tbl, Item: item}}
	}
	del := func(key ekItem) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: tbl, Key: key}}
	}
	upd := func(key ekItem, expr string, v dynamodbtypes.AttributeValue) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
			TableName: tbl, Key: key, UpdateExpression: aws.String(expr), ExpressionAttributeValues: ekItem{":v": v},
		}}
	}

	existing := ekItem{"pk": ekS("a"), "sk": ekS("1")}

	check := func(key ekItem) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
			TableName: tbl, Key: key, ConditionExpression: aws.String("attribute_exists(pk)"),
		}}
	}

	tests := []ikCase{
		{"CheckHashOver", ksTransact(check(over))},
		{"CheckRangeOver", ksTransact(check(overRange))},
		{"CheckWrongType", ksTransact(check(ekItem{"pk": num, "sk": ekS("1")}))},
		{"PutAtLimits", ksTransact(put(ksItemOf(ekItem{"pk": ksS(2048), "sk": ksS(1024)})))},
		{"PutHashOver", ksTransact(put(over))},
		{"PutRangeOver", ksTransact(put(ksItemOf(ekItem{"sk": ksS(1025)})))},
		{"PutHashOverRangeMissing", ksTransact(put(ksItemOf(ekItem{"pk": ksS(2049), "sk": nil})))},
		{"PutHashMissingRangeOver", ksTransact(put(ksItemOf(ekItem{"pk": nil, "sk": ksS(1025)})))},
		{"PutGlobalHashOver", ksTransact(put(ksItemOf(ekItem{"g": ksS(2049)})))},
		{"PutGlobalRangeOver", ksTransact(put(ksItemOf(ekItem{"g": ekS("g"), "gs": ksS(1025)})))},
		{"PutLocalRangeOver", ksTransact(put(ksItemOf(ekItem{"l": ksS(1025)})))},
		{"DeleteHashOver", ksTransact(del(over))},
		{"DeleteRangeOver", ksTransact(del(overRange))},
		{"DeleteWrongType", ksTransact(del(ekItem{"pk": num, "sk": ekS("1")}))},
		{"UpdateHashOver", ksTransact(upd(over, "SET x = :v", ekS("1")))},
		{"UpdateRangeOver", ksTransact(upd(overRange, "SET x = :v", ekS("1")))},
		{"UpdateWrongType", ksTransact(upd(ekItem{"pk": num, "sk": ekS("1")}, "SET x = :v", ekS("1")))},
		{"UpdateGlobalHashOver", ksTransact(upd(existing, "SET g = :v", ksS(2049)))},
		{"UpdateGlobalRangeOver", ksTransact(upd(existing, "SET gs = :v", ksS(1025)))},
		{"UpdateNonKeyIsNotLimited", ksTransact(upd(existing, "SET x = :v", ksS(5000)))},
		{"DeleteKeyExtraAttribute", ksTransact(del(ekItem{"pk": ekS("a"), "sk": ekS("1"), "x": ekS("1")}))},
		{"DeleteOverExtraAttribute", ksTransact(del(ekItem{"pk": ksS(2049), "sk": ekS("1"), "x": ekS("1")}))},
		{"GetHashOver", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{
				{Get: &dynamodbtypes.Get{TableName: tbl, Key: over}},
			}})

			return err
		}},
		{"GetRangeOver", func(ctx context.Context, c *dynamodb.Client) error {
			_, err := c.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{
				{Get: &dynamodbtypes.Get{TableName: tbl, Key: overRange}},
			}})

			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, recordedTexts(ekRun(tt.fn))) })
	}
}

// Intentional divergence (#274): DynamoDB Local takes an UpdateItem, and a TransactWriteItems
// Update, that sets a local secondary index range key to more than 1024 bytes, stores the item
// and finds it in the index, while it rejects the same value in a PutItem, a BatchWriteItem, and a
// global index key, with "Size limit exceeded". minidyn rejects it like those, as DynamoDB
// documents: the same limits apply to the key attributes of an index. The transaction is an error
// of the whole request, as an oversized index key is for any operation. See "Intentional
// divergences" in e2e/README.md.
func TestE2E_KeySize_LocalUpdateDivergence(t *testing.T) {
	const rejected = "One or more parameter values were invalid: Size limit exceeded"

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

			key := ekItem{"pk": ekS("a"), "sk": ekS("1")}
			big := ksS(1025)

			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String(emptyKeyTable), Key: key,
				UpdateExpression: aws.String("SET l = :v"), ExpressionAttributeValues: ekItem{":v": big},
			})

			if engine == local {
				require.NoError(t, err)

				found, qErr := client.Query(ctx, &dynamodb.QueryInput{
					TableName: aws.String(emptyKeyTable), IndexName: aws.String("by-l"),
					KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: ekItem{":p": ekS("a")},
				})
				require.NoError(t, qErr)
				require.Len(t, found.Items, 1)
			} else {
				require.ErrorContains(t, err, rejected)
			}

			_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{
				Update: &dynamodbtypes.Update{
					TableName: aws.String(emptyKeyTable), Key: key,
					UpdateExpression: aws.String("SET l = :v"), ExpressionAttributeValues: ekItem{":v": ksS(1026)},
				},
			}}})

			if engine == local {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, rejected)
		})
	}
}

// Intentional divergence (#274): when UpdateTable creates an index on a table that holds items,
// DynamoDB Local indexes an item whose new index key is over the size limit, while the developer
// guide ("Phases of index creation") lists a key size over the limit among the index key
// violations that leave an item out of the index once it is ACTIVE. minidyn leaves it out. The item
// stays in the table; a write that would put it in the index is rejected on both engines (minidyn
// with real DynamoDB's text), and deleting it is fine. See "Intentional divergences" in e2e/README.md.
func TestE2E_KeySize_BackfillDivergence(t *testing.T) {
	const (
		minidyn = "minidyn"
		local   = "dynamodb-local"
	)

	cases := []struct {
		name     string
		attr     dynamodbtypes.ScalarAttributeType
		rangeKey bool
		ok       dynamodbtypes.AttributeValue
		limit    dynamodbtypes.AttributeValue
		over     dynamodbtypes.AttributeValue
	}{
		{"HashS", dynamodbtypes.ScalarAttributeTypeS, false, ekS("x"), ksS(2048), ksS(2049)},
		{"HashB", dynamodbtypes.ScalarAttributeTypeB, false, ekB(1), ksB(2048), ksB(2049)},
		{"RangeS", dynamodbtypes.ScalarAttributeTypeS, true, ekS("x"), ksS(1024), ksS(1025)},
		{"RangeB", dynamodbtypes.ScalarAttributeTypeB, true, ekB(1), ksB(1024), ksB(1025)},
		{"HashSMultibyte", dynamodbtypes.ScalarAttributeTypeS, false, ekS("x"), ksRunes("é", 1024), ksRunes("é", 1025)},
	}

	for _, tt := range cases {
		for engine, endpoint := range map[string]func(*testing.T) string{
			minidyn: setupMinidynEndpoint,
			local:   setupDynamoDBLocalEndpoint,
		} {
			t.Run(tt.name+"/"+engine, func(t *testing.T) {
				client := newSDKClient(t, endpoint(t))
				ctx := context.Background()

				got := ksBackfill(ctx, t, client, tt.attr, tt.rangeKey, tt.ok, tt.limit, tt.over)

				indexed := []string{"limit", "ok"}
				if engine == local {
					indexed = []string{"limit", "ok", "over"}
				}

				require.Equal(t, indexed, got.indexed)
				require.Equal(t, 4, got.tableCount, "the items stay in the table")
				// an update of an item the index left out has a text of its own on real DynamoDB (#472)
				update := "One or more parameter values were invalid: Size limit exceeded"
				put := update

				if engine == minidyn {
					update = "The update expression attempted to update the secondary index key beyond allowed size limits"
					put += " for Index Key "
				}

				require.Contains(t, got.updateOfOver, update)
				require.Contains(t, got.putOfOver, put)
				require.Equal(t, "ok", got.deleteOfOver)
				require.Equal(t, []string{"limit", "ok"}, got.indexedAfter)
			})
		}
	}
}

type ksBackfillResult struct {
	indexed, indexedAfter                 []string
	tableCount                            int
	updateOfOver, putOfOver, deleteOfOver string
}

// ksBackfill puts items ok, limit, over and none (without the attribute), creates a global index
// on "big" (with the table's id as hash key when range is true), and reports what the index holds,
// the outcome of writes to the item over, and the index after they ran.
func ksBackfill(ctx context.Context, t *testing.T, client *dynamodb.Client, attr dynamodbtypes.ScalarAttributeType, rangeKey bool, ok, limit, over dynamodbtypes.AttributeValue) ksBackfillResult {
	t.Helper()

	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("bfsize"),
		BillingMode:          dynamodbtypes.BillingModePayPerRequest,
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{ekAttr("id", dynamodbtypes.ScalarAttributeTypeS)},
		KeySchema:            []dynamodbtypes.KeySchemaElement{ekKey("id", dynamodbtypes.KeyTypeHash)},
	})
	require.NoError(t, err)

	for id, v := range map[string]dynamodbtypes.AttributeValue{"ok": ok, "limit": limit, "over": over, "none": nil} {
		item := ekItem{"id": ekS(id)}
		if v != nil {
			item["big"] = v
		}

		_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("bfsize"), Item: item})
		require.NoError(t, err)
	}

	schema := []dynamodbtypes.KeySchemaElement{ekKey("big", dynamodbtypes.KeyTypeHash)}
	if rangeKey {
		schema = []dynamodbtypes.KeySchemaElement{ekKey("id", dynamodbtypes.KeyTypeHash), ekKey("big", dynamodbtypes.KeyTypeRange)}
	}

	_, err = client.UpdateTable(ctx, &dynamodb.UpdateTableInput{
		TableName:            aws.String("bfsize"),
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{ekAttr("big", attr)},
		GlobalSecondaryIndexUpdates: []dynamodbtypes.GlobalSecondaryIndexUpdate{{Create: &dynamodbtypes.CreateGlobalSecondaryIndexAction{
			IndexName: aws.String("by-big"), KeySchema: schema, Projection: &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll},
		}}},
	})
	require.NoError(t, err)
	parityWaitUntilGSIActive(ctx, t, client, "bfsize", "by-big")

	scan := func() []string {
		out, scanErr := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("bfsize"), IndexName: aws.String("by-big")})
		require.NoError(t, scanErr)

		ids := make([]string, 0, len(out.Items))
		for _, it := range out.Items {
			ids = append(ids, parityAttrValueString(it["id"])[len("S:"):])
		}

		sort.Strings(ids)

		return ids
	}

	res := ksBackfillResult{indexed: scan()}

	all, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("bfsize")})
	require.NoError(t, err)

	res.tableCount = len(all.Items)

	key := ekItem{"id": ekS("over")}

	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String("bfsize"), Key: key, UpdateExpression: aws.String("SET x = :v"), ExpressionAttributeValues: ekItem{":v": ekS("1")},
	})
	res.updateOfOver = fuzzErrString(err)

	_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("bfsize"), Item: ekItem{"id": ekS("over"), "big": over}})
	res.putOfOver = fuzzErrString(err)

	_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String("bfsize"), Key: key})
	res.deleteOfOver = fuzzErrString(err)
	res.indexedAfter = scan()

	return res
}
