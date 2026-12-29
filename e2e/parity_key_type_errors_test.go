package e2e

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Two key type errors (#367), on the table of parity_set_keys_test.go (pk S, sk N) and the tables
// of parity_empty_key_values_test.go.
//
// A key condition operand of a type its operator does not take is an operand type error of the
// KeyConditionExpression, not a type mismatch with the key schema: a comparison and BETWEEN take a
// String, a Number or a Binary and begins_with a String or a Binary, whatever the attribute is. The
// error names the first such operand, in the order of the text, and it comes while DynamoDB reads
// the condition: after the values themselves and the placeholders with no value, before the shape
// of the condition, the key schema, the types of the key and the placeholders nothing uses.
// An equality takes any type.

func keyOperandValues() []struct {
	name string
	av   dynamodbtypes.AttributeValue
} {
	return []struct {
		name string
		av   dynamodbtypes.AttributeValue
	}{
		{"SS", esSS("a")},
		{"NS", numValNS("1")},
		{"BS", setDupBS("a")},
		{"L", numValList()},
		{"M", numValMap("k", fzS("v"))},
		{"BOOL", &dynamodbtypes.AttributeValueMemberBOOL{Value: true}},
		{"NULL", &dynamodbtypes.AttributeValueMemberNULL{Value: true}},
	}
}

func TestE2E_KeyConditionOperandType(t *testing.T) {
	RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		env := emptySetSetup(t, client)

		var out []string

		query := func(name string, in *dynamodb.QueryInput) {
			in.TableName = aws.String(fuzzTable)
			_, err := env.client.Query(env.ctx, in)
			out = append(out, name+" => "+fuzzErrString(err))
		}
		cond := func(expr string, values numAV) *dynamodb.QueryInput {
			return &dynamodb.QueryInput{KeyConditionExpression: aws.String(expr), ExpressionAttributeValues: values}
		}

		// every type, every operator, on the sort key and on the partition key
		for _, v := range keyOperandValues() {
			for _, op := range []string{">", "<", ">=", "<="} {
				query(v.name+"/sk"+op, cond("pk = :p AND sk "+op+" :v", numAV{":p": fzS("a"), ":v": v.av}))
				query(v.name+"/pk"+op, cond("pk "+op+" :v AND sk = :s", numAV{":v": v.av, ":s": fzN("1")}))
			}

			query(v.name+"/sk=", cond("pk = :p AND sk = :v", numAV{":p": fzS("a"), ":v": v.av}))
			query(v.name+"/pk=", cond("pk = :v AND sk = :s", numAV{":v": v.av, ":s": fzN("1")}))
			query(v.name+"/skBETWEENlow", cond("pk = :p AND sk BETWEEN :v AND :h", numAV{":p": fzS("a"), ":v": v.av, ":h": fzN("5")}))
			query(v.name+"/skBETWEENhigh", cond("pk = :p AND sk BETWEEN :l AND :v", numAV{":p": fzS("a"), ":l": fzN("1"), ":v": v.av}))
			query(v.name+"/skBETWEENboth", cond("pk = :p AND sk BETWEEN :v AND :v", numAV{":p": fzS("a"), ":v": v.av}))
			query(v.name+"/skbegins", cond("pk = :p AND begins_with(sk, :v)", numAV{":p": fzS("a"), ":v": v.av}))
			query(v.name+"/pkbegins", cond("begins_with(pk, :v) AND sk = :s", numAV{":v": v.av, ":s": fzN("1")}))
			query(v.name+"/pkbeginsOnly", cond("begins_with(pk, :v)", numAV{":v": v.av}))
			query(v.name+"/leftPlaceholder", cond("pk = :p AND :v > sk", numAV{":p": fzS("a"), ":v": v.av}))
			query(v.name+"/inFilterAndKey", &dynamodb.QueryInput{
				KeyConditionExpression: aws.String("pk = :p AND sk > :v"), FilterExpression: aws.String("x = :v"),
				ExpressionAttributeValues: numAV{":p": fzS("a"), ":v": v.av},
			})
		}

		// the scalars the operators take, and a number for begins_with
		query("S/sk>", cond("pk = :p AND sk > :v", numAV{":p": fzS("a"), ":v": fzS("x")}))
		query("B/sk>", cond("pk = :p AND sk > :v", numAV{":p": fzS("a"), ":v": &dynamodbtypes.AttributeValueMemberB{Value: []byte{1}}}))
		query("N/sk>", cond("pk = :p AND sk > :v", numAV{":p": fzS("a"), ":v": fzN("1")}))
		query("N/skbegins", cond("pk = :p AND begins_with(sk, :v)", numAV{":p": fzS("a"), ":v": fzN("1")}))
		query("B/skbegins", cond("pk = :p AND begins_with(sk, :v)", numAV{":p": fzS("a"), ":v": &dynamodbtypes.AttributeValueMemberB{Value: []byte{1}}}))
		query("N/pkbegins", cond("begins_with(pk, :v)", numAV{":v": fzN("1")}))
		query("S/pkbegins", cond("begins_with(pk, :v)", numAV{":v": fzS("1")}))

		ss, ns := esSS("a"), numValNS("1")
		p := fzS("a")

		// which operand, and the order against the other checks of the key condition
		query("firstOfTheText/pkThenSk", cond("pk > :a AND sk > :b", numAV{":a": ss, ":b": ns}))
		query("firstOfTheText/skThenPk", cond("sk > :b AND pk > :a", numAV{":a": ss, ":b": ns}))
		query("firstOfTheText/skFirstEqHash", cond("sk > :b AND pk = :a", numAV{":a": ss, ":b": ns}))
		query("firstOfTheText/betweenLowFirst", cond("pk = :p AND sk BETWEEN :a AND :b", numAV{":p": p, ":a": ss, ":b": ns}))
		query("firstOfTheText/betweenHighFirst", cond("pk = :p AND sk BETWEEN :a AND :b", numAV{":p": p, ":a": ns, ":b": ss}))
		query("beforeEqualityTypeMismatch", cond("pk = :a AND sk BETWEEN :b AND :b", numAV{":a": ss, ":b": ns}))
		query("beforeBetweenTypes", cond("pk = :p AND sk BETWEEN :a AND :b", numAV{":p": p, ":a": ss, ":b": fzS("x")}))
		query("beforeBetweenTypes2", cond("pk = :p AND sk BETWEEN :a AND :b", numAV{":p": p, ":a": fzS("x"), ":b": ss}))
		query("beforeHashType", cond("pk = :p AND sk > :v", numAV{":p": fzN("1"), ":v": ss}))
		query("beforeEmptyHash", cond("pk = :p AND sk > :v", numAV{":p": fzS(""), ":v": ss}))
		query("beforeRangeKeySize", cond("pk = :p AND sk > :v", numAV{":p": p, ":v": esSS(string(make([]byte, 2000)))}))
		query("beforeNotSupportedOnHash", cond("pk > :v", numAV{":v": ss}))
		query("beforeOnePerKey", cond("pk = :p AND sk > :v AND sk < :v", numAV{":p": p, ":v": ss}))
		query("beforeOnePerKey2", cond("sk > :v AND sk < :v AND pk = :p", numAV{":p": p, ":v": ss}))
		query("beforeLengthOfTwo", cond("pk = :p AND sk > :v AND foo = :p", numAV{":p": p, ":v": ss}))
		query("beforeInvalidOperator", cond("pk = :p AND sk <> :w AND foo > :v", numAV{":p": p, ":v": ss, ":w": fzN("1")}))
		query("beforeInvalidOperatorLater", cond("foo > :v AND sk <> :w", numAV{":p": p, ":v": ss, ":w": fzN("1")}))
		query("beforeNestedPath", cond("pk = :p AND a.b > :v", numAV{":p": p, ":v": ss}))
		query("beforeNestedPathLater", cond("pk.b > :n AND sk > :v", numAV{":n": fzN("1"), ":v": ss}))
		query("beforeNotAKeyAttribute", cond("pk = :p AND foo > :v", numAV{":p": p, ":v": ss}))
		query("beforeNotAKeyAttributeBegins", cond("pk = :p AND begins_with(foo, :v)", numAV{":p": p, ":v": ss}))
		query("notAKeyAttributeNumber", cond("pk = :p AND foo > :v", numAV{":p": p, ":v": fzN("1")}))
		query("beforeOrOperator", cond("pk = :p OR sk > :v", numAV{":p": p, ":v": ss}))
		query("beforeNot", cond("pk = :p AND NOT sk > :v", numAV{":p": p, ":v": ss}))
		query("beforeAFunction", cond("attribute_exists(foo) AND sk > :v", numAV{":p": p, ":v": ss}))
		query("sizeOperand", cond("pk = :p AND size(sk) > :v", numAV{":p": p, ":v": ss}))
		query("sizeOperandNumber", cond("pk = :p AND size(sk) > :v", numAV{":p": p, ":v": fzN("1")}))
		query("group", cond("(pk = :p) AND (sk > :v)", numAV{":p": p, ":v": ss}))
		query("lowercaseBetween", cond("pk = :p AND sk between :v and :v", numAV{":p": p, ":v": ss}))
		query("uppercaseFunction", cond("pk = :p AND BEGINS_WITH(sk, :v)", numAV{":p": p, ":v": ss}))
		query("notEqualIsNotChecked", cond("pk = :p AND sk <> :v", numAV{":p": p, ":v": ss}))
		query("inIsNotChecked", cond("pk = :p AND sk IN (:v)", numAV{":p": p, ":v": ss}))
		query("containsIsNotChecked", cond("pk = :p AND contains(sk, :v)", numAV{":p": p, ":v": ss}))

		// the placeholders nothing uses, the names, the values, the other expressions
		query("beforeUnusedValue", cond("pk = :p AND sk > :v", numAV{":p": p, ":v": ss, ":z": fzN("1")}))
		query("beforeUnusedValueOnHash", cond("pk > :v", numAV{":v": ss, ":z": fzN("1")}))
		query("beforeUnusedName", &dynamodb.QueryInput{
			KeyConditionExpression: aws.String("pk = :p AND sk > :v"), ExpressionAttributeNames: map[string]string{"#z": "sk"},
			ExpressionAttributeValues: numAV{":p": p, ":v": ss},
		})
		query("definedName", &dynamodb.QueryInput{
			KeyConditionExpression: aws.String("pk = :p AND #s > :v"), ExpressionAttributeNames: map[string]string{"#s": "sk"},
			ExpressionAttributeValues: numAV{":p": p, ":v": ss},
		})
		query("afterMissingPlaceholder", cond("pk = :p AND sk BETWEEN :v AND :m", numAV{":p": p, ":v": ss}))
		query("afterMissingHashPlaceholder", cond("pk = :p AND sk > :v", numAV{":v": ss}))
		query("afterUndefinedName", cond("pk = :p AND #u > :v", numAV{":p": p, ":v": ss}))
		query("afterSyntaxError", cond("pk = :p AND sk > ", numAV{":p": p, ":v": ss}))
		query("afterFilterSyntaxError", &dynamodb.QueryInput{
			KeyConditionExpression: aws.String("pk = :p AND sk > :v"), FilterExpression: aws.String("x >"), ExpressionAttributeValues: numAV{":p": p, ":v": ss},
		})
		query("afterFilterUndefinedName", &dynamodb.QueryInput{
			KeyConditionExpression: aws.String("pk = :p AND sk > :v"), FilterExpression: aws.String("#u = :p"), ExpressionAttributeValues: numAV{":p": p, ":v": ss},
		})
		query("afterProjectionUndefinedName", &dynamodb.QueryInput{
			KeyConditionExpression: aws.String("pk = :p AND sk > :v"), ProjectionExpression: aws.String("#u"), ExpressionAttributeValues: numAV{":p": p, ":v": ss},
		})
		query("afterDuplicateMembers", cond("pk = :p AND sk > :v", numAV{":p": p, ":v": esSS("a", "a")}))
		query("afterEmptySet", cond("pk = :p AND sk > :v", numAV{":p": p, ":v": esSS()}))
		query("afterBadNumberInList", cond("pk = :p AND sk > :v", numAV{":p": p, ":v": numValList(fzN("abc"))}))
		query("emptyStringInMap", cond("pk = :p AND sk > :v", numAV{":p": p, ":v": numValMap("k", fzS(""))}))
		query("beforeStartKey", &dynamodb.QueryInput{
			KeyConditionExpression: aws.String("pk = :p AND sk > :v"), ExclusiveStartKey: numAV{"pk": p}, ExpressionAttributeValues: numAV{":p": p, ":v": ss},
		})
		query("beforeSelect", &dynamodb.QueryInput{
			KeyConditionExpression: aws.String("pk = :p AND sk > :v"), Select: "SPECIFIC_ATTRIBUTES", ExpressionAttributeValues: numAV{":p": p, ":v": ss},
		})
		query("beforeConsistentRead", &dynamodb.QueryInput{
			KeyConditionExpression: aws.String("pk = :p AND sk > :v"), ConsistentRead: aws.Bool(true), ExpressionAttributeValues: numAV{":p": p, ":v": ss},
		})
		query("afterLimit", &dynamodb.QueryInput{
			KeyConditionExpression: aws.String("pk = :p AND sk > :v"), Limit: aws.Int32(0), ExpressionAttributeValues: numAV{":p": p, ":v": ss},
		})
		query("afterIndexName", &dynamodb.QueryInput{
			IndexName: aws.String("nope"), KeyConditionExpression: aws.String("pk = :p AND sk > :v"), ExpressionAttributeValues: numAV{":p": p, ":v": ss},
		})

		// begins_with of a size() is the same error, ahead of the placeholders nothing uses
		query("beginsSize", cond("pk = :p AND begins_with(sk, size(sk))", numAV{":p": p}))
		query("beginsSizeBeforeUnusedValue", cond("pk = :p AND begins_with(sk, size(sk))", numAV{":p": p, ":z": ss}))
		query("beginsSizeBeforeUnusedName", &dynamodb.QueryInput{
			KeyConditionExpression: aws.String("pk = :p AND begins_with(sk, size(sk))"), ExpressionAttributeNames: map[string]string{"#z": "sk"},
			ExpressionAttributeValues: numAV{":p": p},
		})
		query("beginsSizeAfterSet", cond("pk = :p AND sk > :v AND begins_with(foo, size(sk))", numAV{":p": p, ":v": ss}))
		query("beginsSizeBeforeSet", cond("begins_with(foo, size(sk)) AND sk > :v", numAV{":p": p, ":v": ss}))
		query("beginsSizeAfterOr", cond("pk = :p OR begins_with(sk, size(sk))", numAV{":p": p}))
		query("setBeforeBeginsSizeInTheText", cond("begins_with(foo, :v) AND begins_with(sk, size(sk))", numAV{":p": p, ":v": ss}))

		if testing.Verbose() {
			for _, l := range out {
				t.Log(l)
			}
		}

		return out
	}))
}

// The same on a global and a local index, whose key attributes are Strings, and on a Binary one.
func TestE2E_KeyConditionOperandTypeIndexes(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		ctx := t.Context()
		ekCreateTables(ctx, t, client)

		var out []string

		query := func(name, table, index, expr string, values ekItem) {
			_, err := client.Query(ctx, &dynamodb.QueryInput{
				TableName: aws.String(table), IndexName: aws.String(index),
				KeyConditionExpression: aws.String(expr), ExpressionAttributeValues: values,
			})
			out = append(out, name+" => "+fuzzErrString(err))
		}

		ss := esSS("a")
		b := ekB(1)
		g := ekS("g1")

		query("gsi/rangeGT", emptyKeyTable, "by-g", "g = :p AND gs > :v", ekItem{":p": g, ":v": ss})
		query("gsi/hashGT", emptyKeyTable, "by-g", "g > :v", ekItem{":v": ss})
		query("gsi/rangeBeginsList", emptyKeyTable, "by-g", "g = :p AND begins_with(gs, :v)", ekItem{":p": g, ":v": numValList()})
		query("gsi/rangeBetweenMap", emptyKeyTable, "by-g", "g = :p AND gs BETWEEN :v AND :v", ekItem{":p": g, ":v": numValMap("k", fzS("v"))})
		query("gsi/beforeHashType", emptyKeyTable, "by-g", "g = :p AND gs > :v", ekItem{":p": fzN("1"), ":v": ss})
		query("gsi/tableKeyAttribute", emptyKeyTable, "by-g", "g = :p AND pk > :v", ekItem{":p": g, ":v": ss})
		query("gsi/rangeGTNumberIsATypeMismatch", emptyKeyTable, "by-g", "g = :p AND gs > :v", ekItem{":p": g, ":v": fzN("1")})
		query("gsi/rangeBetweenNumbersIsATypeMismatch", emptyKeyTable, "by-g", "g = :p AND gs BETWEEN :v AND :v", ekItem{":p": g, ":v": fzN("1")})
		query("gsi/beginsNumber", emptyKeyTable, "by-g", "g = :p AND begins_with(gs, :v)", ekItem{":p": g, ":v": fzN("1")})
		query("gsi/beginsBinaryIsATypeMismatch", emptyKeyTable, "by-g", "g = :p AND begins_with(gs, :v)", ekItem{":p": g, ":v": b})
		query("gsi/beginsString", emptyKeyTable, "by-g", "g = :p AND begins_with(gs, :v)", ekItem{":p": g, ":v": ekS("x")})
		query("gsi/hashBeginsNumber", emptyKeyTable, "by-g", "begins_with(g, :v)", ekItem{":v": fzN("1")})
		query("gsi/hashBeginsString", emptyKeyTable, "by-g", "begins_with(g, :v)", ekItem{":v": ekS("1")})
		query("gsi/notAKeyAttributeNumber", emptyKeyTable, "by-g", "g = :p AND zz > :v", ekItem{":p": g, ":v": fzN("1")})
		query("gsi/notAKeyAttributeBool", emptyKeyTable, "by-g", "g = :p AND zz > :v", ekItem{":p": g, ":v": &dynamodbtypes.AttributeValueMemberBOOL{Value: true}})
		query("gsi/notAKeyAttributeBeginsNumber", emptyKeyTable, "by-g", "g = :p AND begins_with(zz, :v)", ekItem{":p": g, ":v": fzN("1")})
		query("lsi/rangeBetween", emptyKeyTable, "by-l", "pk = :p AND l BETWEEN :v AND :v", ekItem{":p": ekS("a"), ":v": ss})
		query("lsi/rangeLE", emptyKeyTable, "by-l", "pk = :p AND l <= :v", ekItem{":p": ekS("a"), ":v": ss})
		query("binary/rangeGT", emptyKeyBinTable, "by-b", "gb = :p AND gbs > :v", ekItem{":p": b, ":v": ss})
		query("binary/rangeBeginsNumber", emptyKeyBinTable, "by-b", "gb = :p AND begins_with(gbs, :v)", ekItem{":p": b, ":v": fzN("1")})
		query("binary/rangeBeginsString", emptyKeyBinTable, "by-b", "gb = :p AND begins_with(gbs, :v)", ekItem{":p": b, ":v": ekS("1")})
		query("binary/rangeBeginsBinary", emptyKeyBinTable, "by-b", "gb = :p AND begins_with(gbs, :v)", ekItem{":p": b, ":v": b})

		if testing.Verbose() {
			for _, l := range out {
				t.Log(l)
			}
		}

		return out
	})
}

// A TransactGetItems whose key has a String, a Number or a Binary of another type than the key
// attribute's is cancelled: the exception has the type mismatch as its message and no reasons,
// and no ValidationException. It comes before ReturnConsumedCapacity and before the items after it,
// but after the items before it; a set, an empty value or a number that does not parse keep
// their own ValidationException. In a TransactWriteItems the same key is the ValidationError
// reason of its member.

// cancellationString is err as the exception message and the cancellation reasons of a cancelled
// transaction, or the normalized error.
func cancellationString(err error) string {
	var canceled *dynamodbtypes.TransactionCanceledException
	if !errors.As(err, &canceled) {
		return fuzzErrString(err)
	}

	s := "TransactionCanceledException: " + normalizeSDKErrorString(aws.ToString(canceled.Message)) + " ["

	for i, r := range canceled.CancellationReasons {
		if i > 0 {
			s += ", "
		}

		s += aws.ToString(r.Code) + ": " + normalizeSDKErrorString(aws.ToString(r.Message))
	}

	return s + "]"
}

func TestE2E_TransactGetKeyTypeMismatch(t *testing.T) {
	RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		env := emptySetSetup(t, client)
		table := aws.String(fuzzTable)

		get := func(key numAV) dynamodbtypes.TransactGetItem {
			return dynamodbtypes.TransactGetItem{Get: &dynamodbtypes.Get{TableName: table, Key: key}}
		}
		ok := numAV{"pk": fzS("a"), "sk": fzN("1")}
		wrongRange := numAV{"pk": fzS("a"), "sk": fzS("x")}
		wrongHash := numAV{"pk": fzN("1"), "sk": fzN("1")}
		binaryHash := numAV{"pk": &dynamodbtypes.AttributeValueMemberB{Value: []byte{1}}, "sk": fzN("1")}
		binaryRange := numAV{"pk": fzS("a"), "sk": &dynamodbtypes.AttributeValueMemberB{Value: []byte{1}}}
		wrongBoth := numAV{"pk": fzN("1"), "sk": fzS("x")}
		set := numAV{"pk": fzS("a"), "sk": esSS("a")}
		badNumber := numAV{"pk": fzS("a"), "sk": fzN("abc")}
		emptyHash := numAV{"pk": fzS(""), "sk": fzN("1")}
		unknown := dynamodbtypes.TransactGetItem{Get: &dynamodbtypes.Get{TableName: aws.String("zz_unknown"), Key: ok}}

		var out []string

		for _, c := range []struct {
			name  string
			items []dynamodbtypes.TransactGetItem
		}{
			{"wrongRange", []dynamodbtypes.TransactGetItem{get(wrongRange)}},
			{"wrongHash", []dynamodbtypes.TransactGetItem{get(wrongHash)}},
			{"binaryHash", []dynamodbtypes.TransactGetItem{get(binaryHash)}},
			{"binaryRange", []dynamodbtypes.TransactGetItem{get(binaryRange)}},
			{"wrongBoth", []dynamodbtypes.TransactGetItem{get(wrongBoth)}},
			{"afterAValidItem", []dynamodbtypes.TransactGetItem{get(ok), get(wrongRange)}},
			{"beforeAValidItem", []dynamodbtypes.TransactGetItem{get(wrongRange), get(ok)}},
			{"twoWrongItems", []dynamodbtypes.TransactGetItem{get(wrongRange), get(wrongHash)}},
			{"theSameWrongItemTwice", []dynamodbtypes.TransactGetItem{get(wrongRange), get(wrongRange)}},
			{"beforeDuplicateItems", []dynamodbtypes.TransactGetItem{get(wrongRange), get(ok), get(ok)}},
			{"afterDuplicateItems", []dynamodbtypes.TransactGetItem{get(ok), get(ok), get(wrongRange)}},
			{"beforeASet", []dynamodbtypes.TransactGetItem{get(wrongRange), get(set)}},
			{"afterASet", []dynamodbtypes.TransactGetItem{get(set), get(wrongRange)}},
			{"beforeABadNumber", []dynamodbtypes.TransactGetItem{get(wrongRange), get(badNumber)}},
			{"afterABadNumber", []dynamodbtypes.TransactGetItem{get(badNumber), get(wrongRange)}},
			{"beforeAnEmptyKey", []dynamodbtypes.TransactGetItem{get(wrongRange), get(emptyHash)}},
			{"afterAnEmptyKey", []dynamodbtypes.TransactGetItem{get(emptyHash), get(wrongRange)}},
			{"beforeAMissingTable", []dynamodbtypes.TransactGetItem{get(wrongRange), unknown}},
			{"afterAMissingTable", []dynamodbtypes.TransactGetItem{unknown, get(wrongRange)}},
			{"emptyHashAndWrongRange", []dynamodbtypes.TransactGetItem{get(numAV{"pk": fzS(""), "sk": fzS("x")})}},
			{"wrongHashAndEmptyRange", []dynamodbtypes.TransactGetItem{get(numAV{"pk": fzN("1"), "sk": fzS("")})}},
			{"wrongHashAndSetRange", []dynamodbtypes.TransactGetItem{get(numAV{"pk": fzN("1"), "sk": esSS("a")})}},
			{"setHashAndWrongRange", []dynamodbtypes.TransactGetItem{get(numAV{"pk": esSS("a"), "sk": fzS("x")})}},
		} {
			_, err := env.client.TransactGetItems(env.ctx, &dynamodb.TransactGetItemsInput{TransactItems: c.items})
			out = append(out, "TransactGetItems "+c.name+" => "+cancellationString(err))
		}

		// the same key in the members of a TransactWriteItems
		write := func(name string, item dynamodbtypes.TransactWriteItem) {
			_, err := env.client.TransactWriteItems(env.ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{item}})
			out = append(out, "TransactWriteItems "+name+" => "+cancellationString(err))
		}
		update := func(key numAV) dynamodbtypes.TransactWriteItem {
			return dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
				TableName: table, Key: key, UpdateExpression: aws.String("SET y = :o"), ExpressionAttributeValues: numAV{":o": fzN("1")},
			}}
		}

		for _, k := range []struct {
			name string
			key  numAV
		}{{"wrongRange", wrongRange}, {"wrongHash", wrongHash}, {"binaryHash", binaryHash}, {"wrongBoth", wrongBoth}} {
			write("Put/"+k.name, dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: table, Item: k.key}})
			write("Delete/"+k.name, dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: table, Key: k.key}})
			write("Update/"+k.name, update(k.key))
			write("ConditionCheck/"+k.name, dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName: table, Key: k.key, ConditionExpression: aws.String("attribute_exists(pk)"),
			}})
		}

		write("Delete/withCondition", dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{
			TableName: table, Key: wrongRange, ConditionExpression: aws.String("attribute_exists(pk)"),
		}})
		write("Delete/set", dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: table, Key: set}})

		del := func(key numAV) dynamodbtypes.TransactWriteItem {
			return dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: table, Key: key}}
		}
		writeTwo := func(name string, a, b dynamodbtypes.TransactWriteItem) {
			_, err := env.client.TransactWriteItems(env.ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{a, b}})
			out = append(out, "TransactWriteItems "+name+" => "+cancellationString(err))
		}

		writeTwo("validThenWrongDelete", del(ok), del(wrongRange))
		writeTwo("wrongDeleteThenValid", del(wrongRange), del(ok))

		if testing.Verbose() {
			for _, l := range out {
				t.Log(l)
			}
		}

		return out
	}))
}
