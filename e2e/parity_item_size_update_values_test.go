package e2e

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// The early size check of UpdateItem (#343, #320). Before it looks at the item, DynamoDB Local adds
// up, for the SET and ADD actions of an update, the UTF-8 bytes of the names of their target paths
// and the size of the values of their operands, and rejects the update with "Item size to update
// has exceeded the maximum allowed size" when the sum is over 409600 bytes by itself. It does so
// whatever the item, ahead of the condition, the unused names and values and
// ReturnValuesOnConditionCheckFailure, and in a TransactWriteItems as an error of the whole request.
//
// What it adds up, as probed:
//   - the names of a target path, once for each name: "a.b.c" is 3, a list index is nothing;
//   - the size of every value placeholder of the operand, as many times as it appears, by the size
//     rules of the developer guide (a list or a map is 3 bytes plus 1 per element and its content,
//     a set the size of its members, a number 1 byte per 2 digits plus 1);
//   - the operands of if_not_exists and list_append; a path in an operand is nothing;
//   - not the targets of REMOVE and DELETE, not the values of DELETE, not the condition's values.
//
// Every case runs against a failing condition, so the size error shows apart from the
// ConditionalCheckFailedException the update would give. The cases use the tables of
// parity_empty_key_values_test.go; the target "n" is 1 byte.

func iuUpdate(expr string, vals ekItem, mod func(*dynamodb.UpdateItemInput)) anFn {
	return anUpdate(expr, vals, nil, func(in *dynamodb.UpdateItemInput) {
		in.ConditionExpression = aws.String("attribute_exists(zzz)")

		if mod != nil {
			mod(in)
		}
	})
}

func iuNames(names map[string]string) func(*dynamodb.UpdateItemInput) {
	return func(in *dynamodb.UpdateItemInput) { in.ExpressionAttributeNames = names }
}

// iuSevenNames are six aliases of 65535 bytes and a seventh of last bytes.
func iuSevenNames(last int) map[string]string {
	name := func(prefix string, n int) string { return prefix + strings.Repeat("a", n-1) }

	return map[string]string{
		"#a": name("a", 65535), "#b": name("b", 65535), "#c": name("c", 65535), "#d": name("d", 65535),
		"#e": name("e", 65535), "#f": name("f", 65535), "#g": name("g", last),
	}
}

func iuList(elems ...dynamodbtypes.AttributeValue) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberL{Value: elems}
}

func iuMap(name string, n int) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberM{Value: ekItem{name: ksS(n)}}
}

func iuSS(members ...string) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberSS{Value: members}
}

func TestE2E_ItemSize_UpdateOperands(t *testing.T) {
	v := func(n int) ekItem { return ekItem{":v": ksS(n)} }
	two := func(a, b dynamodbtypes.AttributeValue) ekItem { return ekItem{":v": a, ":w": b} }
	big := func(n int) string { return strings.Repeat("a", n) }
	num := voN("12345678901234567890123456789012345678")

	tests := []ikCase{
		// a value and its target: 409600 bytes is accepted, one more is not
		{"StringAtLimit", iuUpdate("SET n = :v", v(isLimit-1), nil)},
		{"StringOverLimit", iuUpdate("SET n = :v", v(isLimit), nil)},
		{"BinaryAtLimit", iuUpdate("SET n = :v", ekItem{":v": ksB(isLimit - 1)}, nil)},
		{"BinaryOverLimit", iuUpdate("SET n = :v", ekItem{":v": ksB(isLimit)}, nil)},
		{"StringSetAtLimit", iuUpdate("SET n = :v", ekItem{":v": iuSS(big(isLimit - 1))}, nil)},
		{"StringSetOverLimit", iuUpdate("SET n = :v", ekItem{":v": iuSS(big(isLimit))}, nil)},
		{"ListAtLimit", iuUpdate("SET n = :v", ekItem{":v": iuList(ksS(isLimit - 5))}, nil)},
		{"ListOverLimit", iuUpdate("SET n = :v", ekItem{":v": iuList(ksS(isLimit - 4))}, nil)},
		{"AddSetAtLimit", iuUpdate("ADD n :v", ekItem{":v": iuSS(big(isLimit - 1))}, nil)},
		{"AddSetOverLimit", iuUpdate("ADD n :v", ekItem{":v": iuSS(big(isLimit))}, nil)},
		{"NullAndBooleanAreOneByte", iuUpdate("SET n = :v, m = :w", two(&dynamodbtypes.AttributeValueMemberNULL{Value: true}, &dynamodbtypes.AttributeValueMemberBOOL{Value: true}), nil)},

		// the target names: a multi-byte name counts its bytes, an alias its value, a path each name
		{"MultibyteNameAtLimit", iuUpdate("SET #n = :v", v(isLimit-6), iuNames(map[string]string{"#n": "€€"}))},
		{"MultibyteNameOverLimit", iuUpdate("SET #n = :v", v(isLimit-5), iuNames(map[string]string{"#n": "€€"}))},
		{"LongAliasAtLimit", iuUpdate("SET #n = :v", v(isLimit-60000), iuNames(map[string]string{"#n": big(60000)}))},
		{"LongAliasOverLimit", iuUpdate("SET #n = :v", v(isLimit-59999), iuNames(map[string]string{"#n": big(60000)}))},
		{"PathNamesAtLimit", iuUpdate("SET a.b.c = :v", v(isLimit-3), nil)},
		{"PathNamesOverLimit", iuUpdate("SET a.b.c = :v", v(isLimit-2), nil)},
		{"ListIndexCountsNothingAtLimit", iuUpdate("SET x[10].y = :v", v(isLimit-2), nil)},
		{"ListIndexCountsNothingOverLimit", iuUpdate("SET x[10].y = :v", v(isLimit-1), nil)},
		{"LongAliasesOnly", iuUpdate("SET #a=:v,#b=:v,#c=:v,#d=:v,#e=:v,#f=:v,#g=:v", v(1), iuNames(map[string]string{
			"#a": "a" + big(65000), "#b": "b" + big(65000), "#c": "c" + big(65000), "#d": "d" + big(65000),
			"#e": "e" + big(65000), "#f": "f" + big(65000), "#g": "g" + big(65000),
		}))},

		// several actions add up, and a placeholder counts each time it is used
		{"TwoSetsAtLimit", iuUpdate("SET a = :v, b = :w", two(ksS(204799), ksS(204799)), nil)},
		{"TwoSetsOverLimit", iuUpdate("SET a = :v, b = :w", two(ksS(204799), ksS(204800)), nil)},
		{"SamePlaceholderTwiceAtLimit", iuUpdate("SET a = :v, b = :v", v(204799), nil)},
		{"SamePlaceholderTwiceOverLimit", iuUpdate("SET a = :v, b = :v", v(204800), nil)},
		{"SetAndAddAtLimit", iuUpdate("SET a = :v ADD b :w", two(ksS(204798), iuSS(big(204800))), nil)},
		{"SetAndAddOverLimit", iuUpdate("SET a = :v ADD b :w", two(ksS(204799), iuSS(big(204800))), nil)},
		{"TwoListsAtLimit", iuUpdate("SET n = :v, m = :w", two(iuList(ksS(204795)), iuList(ksS(204795))), nil)},
		{"TwoListsOverLimit", iuUpdate("SET n = :v, m = :w", two(iuList(ksS(204796)), iuList(ksS(204796))), nil)},
		{"TwoMapsOverLimit", iuUpdate("SET n = :v, m = :w", two(iuMap("k", 204795), iuMap("k", 204795)), nil)},
		{"TwoMapsAtLimit", iuUpdate("SET n = :v, m = :w", two(iuMap("k", 204794), iuMap("k", 204794)), nil)},

		// operands of functions count; a path does not; the targets of REMOVE and DELETE do not
		{"IfNotExistsAtLimit", iuUpdate("SET a = if_not_exists(b, :v)", v(isLimit-1), nil)},
		{"IfNotExistsOverLimit", iuUpdate("SET a = if_not_exists(b, :v)", v(isLimit), nil)},
		{"IfNotExistsSamePathOverLimit", iuUpdate("SET a = if_not_exists(a, :v)", v(isLimit), nil)},
		{"ListAppendAtLimit", iuUpdate("SET a = list_append(b, :v)", ekItem{":v": iuList(ksS(isLimit - 6))}, nil)},
		{"ListAppendOverLimit", iuUpdate("SET a = list_append(b, :v)", ekItem{":v": iuList(ksS(isLimit - 5))}, nil)},
		{"ListAppendTwoValues", iuUpdate("SET a = list_append(:v, :w)", two(iuList(ksS(204795)), iuList(ksS(204795))), nil)},
		{"RemoveCountsNothing", iuUpdate("REMOVE #a,#b,#c,#d,#e,#f,#g,#h", nil, iuNames(map[string]string{
			"#a": "a" + big(65000), "#b": "b" + big(65000), "#c": "c" + big(65000), "#d": "d" + big(65000),
			"#e": "e" + big(65000), "#f": "f" + big(65000), "#g": "g" + big(65000), "#h": "h" + big(65000),
		}))},
		{"RemoveWithSetAtLimit", iuUpdate("SET a = :v REMOVE b", v(isLimit-1), nil)},
		{"DeleteCountsNothing", iuUpdate("SET a = :v DELETE b :w", two(ksS(isLimit-1), iuSS(big(250000))), nil)},
		{"DeleteValueCountsNothing", iuUpdate("DELETE n :v", ekItem{":v": iuSS(big(isLimit))}, nil)},
		{"ConditionValueCountsNothing", iuUpdate("SET a = :v", two(ksS(1), ksS(isLimit)), func(in *dynamodb.UpdateItemInput) {
			in.ConditionExpression = aws.String("attribute_exists(zzz) OR a = :w")
		})},
		{"NumberOperand", iuUpdate("SET n = :v", ekItem{":v": num}, nil)},
		{"NumberOperandInLongName", iuUpdate("SET #a=:v,#b=:v,#c=:v,#d=:v,#e=:v,#f=:v,#g=:v", ekItem{":v": num}, iuNames(map[string]string{
			"#a": "a" + big(65000), "#b": "b" + big(65000), "#c": "c" + big(65000), "#d": "d" + big(65000),
			"#e": "e" + big(65000), "#f": "f" + big(65000), "#g": "g" + big(65000),
		}))},

		// the operands of + and - count too: six targets of 65535 bytes with a value of 1 byte each, and
		// a seventh target of 16344 bytes (the number of 38 digits is 20 bytes, and it is used twice)
		{"PlusOperandsAtLimit", iuUpdate("SET #a=:z,#b=:z,#c=:z,#d=:z,#e=:z,#f=:z,#g=:n + :n", ekItem{":z": ekS("x"), ":n": num}, iuNames(iuSevenNames(16344)))},
		{"PlusOperandsOverLimit", iuUpdate("SET #a=:z,#b=:z,#c=:z,#d=:z,#e=:z,#f=:z,#g=:n + :n", ekItem{":z": ekS("x"), ":n": num}, iuNames(iuSevenNames(16345)))},
		{"MinusOperandsAtLimit", iuUpdate("SET #a=:z,#b=:z,#c=:z,#d=:z,#e=:z,#f=:z,#g=:n - :n", ekItem{":z": ekS("x"), ":n": num}, iuNames(iuSevenNames(16344)))},
		{"MinusOperandsOverLimit", iuUpdate("SET #a=:z,#b=:z,#c=:z,#d=:z,#e=:z,#f=:z,#g=:n - :n", ekItem{":z": ekS("x"), ":n": num}, iuNames(iuSevenNames(16345)))},
		{"PlusPathOperandCountsNothing", iuUpdate("SET #a=:z,#b=:z,#c=:z,#d=:z,#e=:z,#f=:z,#g=x + :n", ekItem{":z": ekS("x"), ":n": num}, iuNames(iuSevenNames(16364)))},
		{"PlusPathOperandOverLimit", iuUpdate("SET #a=:z,#b=:z,#c=:z,#d=:z,#e=:z,#f=:z,#g=x + :n", ekItem{":z": ekS("x"), ":n": num}, iuNames(iuSevenNames(16365)))},

		// the placeholder rule of #320 comes first: a map over the limit by itself
		{"MapPlaceholderOver", iuUpdate("SET n = :v", ekItem{":v": iuMap("k", isLimit)}, nil)},
		{"MapPlaceholderAtLimit", iuUpdate("SET n = :v", ekItem{":v": iuMap("k", isLimit-1)}, nil)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, ekRun(tt.fn)) })
	}
}

// Where the early size check comes: after ReturnValues, the key, the numbers and sets of the values
// and the update expression itself (its syntax, its names and values, its operators), and ahead of
// everything else the request has: the unused names and values, every check of the condition,
// ReturnValuesOnConditionCheckFailure, the key attributes an update may not target, and the
// condition itself.
func TestE2E_ItemSize_UpdateOperandsOrder(t *testing.T) {
	ahead := map[string]enumAhead{
		"ReturnValuesOnConditionCheckFailure": {enumBare(enumOnConditionFailure("X", "returnValuesOnConditionCheckFailure")), "api error ValidationException: Item size to update has exceeded the maximum allowed size"},
	}

	big := ekItem{":v": ksS(isLimit)}
	with := func(extra ekItem) ekItem {
		m := ekItem{":v": ksS(isLimit)}
		for k, x := range extra {
			m[k] = x
		}

		return m
	}
	cond := func(c string) func(*dynamodb.UpdateItemInput) {
		return func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = aws.String(c) }
	}
	key := func(k ekItem) func(*dynamodb.UpdateItemInput) {
		return func(in *dynamodb.UpdateItemInput) { in.Key = k }
	}

	tests := []ikCase{
		{"Base", iuUpdate("SET n = :v", big, nil)},
		{"NoCondition", iuUpdate("SET n = :v", big, func(in *dynamodb.UpdateItemInput) { in.ConditionExpression = nil })},
		{"PassingCondition", iuUpdate("SET n = :v", big, cond("attribute_exists(pk)"))},
		{"NewItem", iuUpdate("SET n = :v", big, key(ekItem{"pk": ekS("a"), "sk": ekS("zz")}))},

		// before it
		{"ReturnValues", iuUpdate("SET n = :v", big, func(in *dynamodb.UpdateItemInput) { in.ReturnValues = "BAD" })},
		{"KeyType", iuUpdate("SET n = :v", big, key(ekItem{"pk": voN("1"), "sk": ekS("1")}))},
		{"KeyMissing", iuUpdate("SET n = :v", big, key(ekItem{"pk": ekS("a")}))},
		{"KeyTooLong", iuUpdate("SET n = :v", big, key(ekItem{"pk": ksS(2049), "sk": ekS("1")}))},
		{"BadNumber", iuUpdate("SET n = :v, x = :x", with(ekItem{":x": voN("abc")}), nil)},
		{"EmptySet", iuUpdate("SET n = :v, x = :x", with(ekItem{":x": &dynamodbtypes.AttributeValueMemberSS{}}), nil)},
		{"DuplicateSetMember", iuUpdate("SET n = :v, x = :x", with(ekItem{":x": iuSS("a", "a")}), nil)},
		{"UndefinedValue", iuUpdate("SET n = :v, x = :u", big, nil)},
		{"UndeclaredName", iuUpdate("SET n = :v, #a = :v", big, nil)},
		{"SyntaxError", iuUpdate("SET n = :v :v", big, nil)},
		{"TwoSetSections", iuUpdate("SET n = :v SET m = :v", big, nil)},
		{"FunctionOperandCount", iuUpdate("SET n = :v, x = if_not_exists(a)", big, nil)},

		// after it
		{"UnusedName", iuUpdate("SET n = :v", big, iuNames(map[string]string{"#a": "x"}))},
		{"UnusedValue", iuUpdate("SET n = :v", with(ekItem{":w": ekS("")}), nil)},
		{"ConditionSyntax", iuUpdate("SET n = :v", big, cond("a b"))},
		{"ConditionUndeclaredName", iuUpdate("SET n = :v", big, cond("#z = :v"))},
		{"ConditionUndefinedValue", iuUpdate("SET n = :v", big, cond("n = :u"))},
		{"ConditionNestedKeyPath", iuUpdate("SET n = :v", big, cond("pk.x = :v"))},
		{"ReturnValuesOnConditionCheckFailure", iuUpdate("SET n = :v", big, func(in *dynamodb.UpdateItemInput) { in.ReturnValuesOnConditionCheckFailure = "X" })},
		{"ReturnValuesOnConditionCheckFailureAllOld", iuUpdate("SET n = :v", big, func(in *dynamodb.UpdateItemInput) { in.ReturnValuesOnConditionCheckFailure = "ALL_OLD" })},
		{"TargetKey", iuUpdate("SET pk = :v", big, nil)},
		{"TargetKeyAmongOthers", iuUpdate("SET n = :v, pk = :v", big, nil)},
		{"TargetNestedKeyPath", iuUpdate("SET n = :v, pk.x = :v", big, nil)},
		{"GrowsTheItemToo", func(ctx context.Context, c *dynamodb.Client) error {
			if err := isGrown(ctx, c); err != nil {
				return err
			}

			return anUpdate("SET m = :v", ekItem{":v": ksS(isLimit)}, nil, func(in *dynamodb.UpdateItemInput) {
				in.Key = ekItem{"pk": ekS("a"), "sk": ekS("2")}
				in.ConditionExpression = aws.String("attribute_exists(zzz)")
			})(ctx, c)
		}},
		{"EmptyAliasValue", iuUpdate("SET #n = :v", big, iuNames(map[string]string{"#n": ""}))},
		{"LongAliasValue", iuUpdate("SET #n = :v", big, iuNames(map[string]string{"#n": strings.Repeat("a", anNameLimit)}))},
		{"PlaceholderMapOverFirst", iuUpdate("SET n = :v, x = :x", with(ekItem{":x": iuMap("k", isLimit)}), nil)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { runMaskedEnumOrder(t, ahead, tt.name, "", ekRun(tt.fn)) })
	}
}

// In a TransactWriteItems the early check fails the whole request, as a ValidationException, not a
// cancellation reason, and in the order of the items: each item's numbers, names and operands before
// the next item, and ahead of the keys, the duplicates and the conditions of every item.
func TestE2E_ItemSize_UpdateOperandsTransact(t *testing.T) {
	ahead := map[string]enumAhead{
		"ReturnValuesOnConditionCheckFailure": {enumOne(enumOnConditionFailure("X", "transactItems.1.member.update.returnValuesOnConditionCheckFailure")), "api error ValidationException: Item size to update has exceeded the maximum allowed size"},
	}

	big := ekItem{":v": ksS(isLimit)}
	small := ekItem{":v": ekS("x")}
	update := func(expr string, vals ekItem, names map[string]string, cond string) dynamodbtypes.TransactWriteItem {
		item := anTxUpdate(expr, vals, names)
		if cond != "" {
			item.Update.ConditionExpression = aws.String(cond)
		}

		return item
	}
	failing := "attribute_exists(zzz)"

	tests := []ikCase{
		{"AtLimit", ksTransact(update("SET n = :v", ekItem{":v": ksS(isLimit - 1)}, nil, failing))},
		{"OverLimit", ksTransact(update("SET n = :v", big, nil, failing))},
		{"OverLimitNoCondition", ksTransact(update("SET n = :v", big, nil, ""))},
		{"OverLimitPassingCondition", ksTransact(update("SET n = :v", big, nil, "attribute_exists(pk)"))},
		{"TwoValues", ksTransact(update("SET n = :v, m = :w", ekItem{":v": ksS(204799), ":w": ksS(204800)}, nil, failing))},
		{"AfterFailingCheck", ksTransact(anTxCheck("attribute_exists(zzz)", nil), update("SET n = :v", big, nil, ""))},
		{"AfterOtherItemFailingCondition", ksTransact(update("SET m = :v", small, nil, failing), dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
			TableName: aws.String(emptyKeyTable), Key: ekItem{"pk": ekS("a"), "sk": ekS("9")}, UpdateExpression: aws.String("SET n = :v"), ExpressionAttributeValues: big,
		}})},
		{"SameKeyTwice", ksTransact(update("SET n = :v", big, nil, ""), update("SET m = :v", small, nil, ""))},
		{"SameKeyTwiceReversed", ksTransact(update("SET m = :v", small, nil, ""), update("SET n = :v", big, nil, ""))},

		{"BeforeBadNumberItem", ksTransact(update("SET n = :v", big, nil, ""), isTxPut(ksItemOf(ekItem{"x": voN("abc")})))},
		{"AfterBadNumberItem", ksTransact(isTxPut(ksItemOf(ekItem{"x": voN("abc")})), update("SET n = :v", big, nil, ""))},
		{"BeforeNoOperation", ksTransact(update("SET n = :v", big, nil, ""), dynamodbtypes.TransactWriteItem{})},
		{"AfterNoOperation", ksTransact(dynamodbtypes.TransactWriteItem{}, update("SET n = :v", big, nil, ""))},
		{"BeforePutOverLimit", ksTransact(update("SET n = :v", big, nil, ""), isTxPut(ksItemOf(ekItem{"n": ksS(isLimit)})))},
		{"AfterPutOverLimit", ksTransact(isTxPut(ksItemOf(ekItem{"n": ksS(isLimit)})), update("SET n = :v", big, nil, ""))},

		{"SyntaxError", ksTransact(update("SET n = :v :v", big, nil, ""))},
		{"UndefinedValue", ksTransact(update("SET n = :v, x = :u", big, nil, ""))},
		{"UnusedValue", ksTransact(update("SET n = :v", ekItem{":v": ksS(isLimit), ":w": ekS("")}, nil, ""))},
		{"UnusedName", ksTransact(update("SET n = :v", big, map[string]string{"#a": "x"}, ""))},
		{"ConditionSyntax", ksTransact(update("SET n = :v", big, nil, "a b"))},
		{"TargetKey", ksTransact(update("SET pk = :v", big, nil, ""))},
		{"ReturnValuesOnConditionCheckFailure", ksTransact(dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
			TableName: aws.String(emptyKeyTable), Key: anKey1, UpdateExpression: aws.String("SET n = :v"), ExpressionAttributeValues: big, ReturnValuesOnConditionCheckFailure: "X",
		}})},
		{"AliasLongAndOverLimit", ksTransact(update("SET #n = :v", big, map[string]string{"#n": strings.Repeat("a", anNameLimit)}, ""))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { runMaskedEnumOrder(t, ahead, tt.name, "", ekRun(tt.fn)) })
	}
}
