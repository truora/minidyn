package e2e

import (
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// A set as the value of a key attribute (#315). A non-empty String, Number or Binary Set is an
// invalid attribute value ("Invalid attribute value type"), not a type mismatch, on every
// operation that takes a key; as the ExclusiveStartKey of a Query it is the start key error, and
// as the value a key condition compares to it is a condition type error. A List, a Map, a Boolean
// and a null get the same text as a set in a table key. The cases also pin where it sits among the
// other checks of a key: the hash key is checked before the range key, a number or a set problem
// in a value comes before the type of the key, and the type before an empty value of the range
// key. Every case has one attribute with a value problem at most, because Local reads two of them
// in the order of the request, which the SDK picks at random (see TestE2E_EmptySetBatchGetKeyWireOrder).

type setKeyOp struct {
	name string
	run  func(env emptySetEnv, key numAV) error
}

func setKeyOps() []setKeyOp {
	table := aws.String(fuzzTable)

	return []setKeyOp{
		{"GetItem", func(env emptySetEnv, key numAV) error {
			_, err := env.client.GetItem(env.ctx, &dynamodb.GetItemInput{TableName: table, Key: key})

			return err
		}},
		{"DeleteItem", func(env emptySetEnv, key numAV) error {
			_, err := env.client.DeleteItem(env.ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key})

			return err
		}},
		{"UpdateItem", func(env emptySetEnv, key numAV) error {
			_, err := env.client.UpdateItem(env.ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: key, UpdateExpression: aws.String("SET y = :one"), ExpressionAttributeValues: numAV{":one": fzN("1")},
			})

			return err
		}},
		{"PutItem", func(env emptySetEnv, key numAV) error {
			_, err := env.client.PutItem(env.ctx, &dynamodb.PutItemInput{TableName: table, Item: key})

			return err
		}},
		{"BatchGetItem", func(env emptySetEnv, key numAV) error {
			_, err := env.client.BatchGetItem(env.ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				fuzzTable: {Keys: []numAV{key}},
			}})

			return err
		}},
		{"BatchWriteItem/put", func(env emptySetEnv, key numAV) error {
			_, err := env.client.BatchWriteItem(env.ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				fuzzTable: {{PutRequest: &dynamodbtypes.PutRequest{Item: key}}},
			}})

			return err
		}},
		{"BatchWriteItem/delete", func(env emptySetEnv, key numAV) error {
			_, err := env.client.BatchWriteItem(env.ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				fuzzTable: {{DeleteRequest: &dynamodbtypes.DeleteRequest{Key: key}}},
			}})

			return err
		}},
		{"TransactWriteItems/put", func(env emptySetEnv, key numAV) error {
			_, err := env.client.TransactWriteItems(env.ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
				{Put: &dynamodbtypes.Put{TableName: table, Item: key}},
			}})

			return err
		}},
		{"TransactWriteItems/delete", func(env emptySetEnv, key numAV) error {
			_, err := env.client.TransactWriteItems(env.ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
				{Delete: &dynamodbtypes.Delete{TableName: table, Key: key}},
			}})

			return err
		}},
		{"TransactWriteItems/update", func(env emptySetEnv, key numAV) error {
			_, err := env.client.TransactWriteItems(env.ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
				{Update: &dynamodbtypes.Update{
					TableName: table, Key: key, UpdateExpression: aws.String("SET y = :one"), ExpressionAttributeValues: numAV{":one": fzN("1")},
				}},
			}})

			return err
		}},
		{"TransactWriteItems/conditionCheck", func(env emptySetEnv, key numAV) error {
			_, err := env.client.TransactWriteItems(env.ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
				{ConditionCheck: &dynamodbtypes.ConditionCheck{
					TableName: table, Key: key, ConditionExpression: aws.String("attribute_exists(pk)"),
				}},
			}})

			return err
		}},
		{"TransactGetItems", func(env emptySetEnv, key numAV) error {
			_, err := env.client.TransactGetItems(env.ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{
				{Get: &dynamodbtypes.Get{TableName: table, Key: key}},
			}})

			return err
		}},
		{"Query/exclusiveStartKey", func(env emptySetEnv, key numAV) error {
			_, err := env.client.Query(env.ctx, &dynamodb.QueryInput{
				TableName: table, KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: numAV{":p": fzS("a")},
				ExclusiveStartKey: key,
			})

			return err
		}},
		{"Scan/exclusiveStartKey", func(env emptySetEnv, key numAV) error {
			_, err := env.client.Scan(env.ctx, &dynamodb.ScanInput{TableName: table, ExclusiveStartKey: key})

			return err
		}},
	}
}

type setKeyCase struct {
	name string
	key  numAV
	// scalarMismatch is set when a scalar of the wrong type is in the key
	scalarMismatch bool
}

func setKeyCases() []setKeyCase {
	var out []setKeyCase

	add := func(name string, key numAV) {
		// the names that spell a scalar of the wrong type in the key
		mismatch := strings.Contains(name, "WrongScalar") || strings.Contains(name, "wrongScalar") || strings.HasPrefix(name, "scalar/")

		out = append(out, setKeyCase{name, key, mismatch})
	}

	sets := map[string]dynamodbtypes.AttributeValue{
		"SS": esSS("a"), "NS": numValNS("1"), "BS": setDupBS("a"),
	}

	for _, kind := range []string{"SS", "NS", "BS"} {
		set := sets[kind]

		add(kind+"/rangeKey", numAV{"pk": fzS("a"), "sk": set})
		add(kind+"/hashKey", numAV{"pk": set, "sk": fzN("1")})
		add(kind+"/bothKeys", numAV{"pk": set, "sk": set})
		add(kind+"/hashKeyThenWrongScalarRange", numAV{"pk": set, "sk": fzS("x")})
		add(kind+"/wrongScalarHashThenSetRange", numAV{"pk": fzN("1"), "sk": set})
		add(kind+"/hashKeyThenEmptyStringRange", numAV{"pk": set, "sk": fzS("")})
		add(kind+"/emptyStringHashThenSetRange", numAV{"pk": fzS(""), "sk": set})
		add(kind+"/hashKeyThenBadNumberRange", numAV{"pk": set, "sk": fzN("abc")})
		add(kind+"/setRangeThenBadNumberHash", numAV{"pk": fzN("abc"), "sk": set})
	}

	add("SS/rangeKeyAndDuplicateHash", numAV{"pk": esSS("a", "a"), "sk": esSS("a")})
	add("SS/duplicateRangeAndSetHash", numAV{"pk": esSS("a"), "sk": esSS("a", "a")})
	add("NS/duplicateByValueRange", numAV{"pk": fzS("a"), "sk": numValNS("1", "1.0")})
	add("BS/duplicateRange", numAV{"pk": fzS("a"), "sk": setDupBS("a", "a")})
	add("SS/rangeKeyAndListHash", numAV{"pk": numValList(esSS("a", "a")), "sk": fzN("1")})
	add("SS/rangeKeyAndMapHash", numAV{"pk": numValMap("k", esSS("a", "a")), "sk": fzN("1")})
	add("L/emptyRange", numAV{"pk": fzS("a"), "sk": numValList()})
	add("M/emptyRange", numAV{"pk": fzS("a"), "sk": numValMap("k", fzS("v"))})
	add("BOOL/range", numAV{"pk": fzS("a"), "sk": &dynamodbtypes.AttributeValueMemberBOOL{Value: true}})
	add("NULL/range", numAV{"pk": fzS("a"), "sk": &dynamodbtypes.AttributeValueMemberNULL{Value: true}})
	add("scalar/wrongTypeRange", numAV{"pk": fzS("a"), "sk": fzS("x")})
	add("scalar/wrongTypeHash", numAV{"pk": fzN("1"), "sk": fzN("1")})

	return out
}

func TestE2E_SetKeyValues(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		env := emptySetSetup(t, client)

		var out []string

		for _, op := range setKeyOps() {
			for _, c := range setKeyCases() {
				// Local cancels a TransactGetItems whose key has a scalar of the wrong type, and
				// minidyn fails the request: a divergence of its own, not about sets.
				if op.name == "TransactGetItems" && c.scalarMismatch {
					continue
				}

				out = append(out, fmt.Sprintf("%s %s => %s", op.name, c.name, fuzzErrString(op.run(env, c.key))))

				resetEmptySetTable(t, env)
			}
		}

		if testing.Verbose() {
			for _, l := range out {
				t.Log(l)
			}
		}

		return out
	})
}

// A key condition that compares the key to a set with = is a condition type error, on the table
// and on the sort key, next to the values it is checked with. Local words another operator
// (>, BETWEEN, begins_with) as an operand type error of the KeyConditionExpression: not covered.
func TestE2E_SetKeyConditionValues(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		env := emptySetSetup(t, client)
		table := aws.String(fuzzTable)

		var out []string

		for _, c := range []struct {
			name string
			cond string
			vals numAV
		}{
			{"SS/hash", "pk = :p", numAV{":p": esSS("a")}},
			{"NS/hash", "pk = :p", numAV{":p": numValNS("1")}},
			{"BS/hash", "pk = :p", numAV{":p": setDupBS("a")}},
			{"SS/range", "pk = :p AND sk = :s", numAV{":p": fzS("a"), ":s": esSS("a")}},
			{"NS/range", "pk = :p AND sk = :s", numAV{":p": fzS("a"), ":s": numValNS("1")}},
			{"BS/range", "pk = :p AND sk = :s", numAV{":p": fzS("a"), ":s": setDupBS("a")}},
			{"SS/duplicate", "pk = :p AND sk = :s", numAV{":p": fzS("a"), ":s": esSS("a", "a")}},
			{"NS/duplicateByValue", "pk = :p AND sk = :s", numAV{":p": fzS("a"), ":s": numValNS("1", "1.0")}},
		} {
			_, err := env.client.Query(env.ctx, &dynamodb.QueryInput{
				TableName: table, KeyConditionExpression: aws.String(c.cond), ExpressionAttributeValues: c.vals,
			})
			out = append(out, c.name+" => "+fuzzErrString(err))
		}

		if testing.Verbose() {
			for _, l := range out {
				t.Log(l)
			}
		}

		return out
	})
}

// BatchGetItem checks the values of each key, a number or a set problem included, against the
// keys before it and before the 100 key limit; the type of a key (a set, a List, a type mismatch)
// is checked later, per table, in the order of the table names (#246, #315).
func setKeyBatchGetCases() []struct {
	name string
	req  map[string]dynamodbtypes.KeysAndAttributes
} {
	set := func() numAV { return numAV{"pk": fzS("a"), "sk": esSS("x")} }
	dup := func() numAV { return numAV{"pk": fzS("a"), "sk": esSS("x", "x")} }
	nested := func() numAV { return numAV{"pk": fzS("a"), "sk": numValList(esSS("x", "x"))} }
	emptyList := func() numAV { return numAV{"pk": fzS("a"), "sk": numValList()} }
	bad := func() numAV { return numAV{"pk": fzS("a"), "sk": fzN("abc")} }
	ok := func(n string) numAV { return numAV{"pk": fzS("a"), "sk": fzN(n)} }
	keys := func(k ...numAV) dynamodbtypes.KeysAndAttributes { return dynamodbtypes.KeysAndAttributes{Keys: k} }
	many := func() []numAV {
		out := make([]numAV, 0, 101)
		for i := range 100 {
			out = append(out, ok(fmt.Sprint(i+10)))
		}

		return out
	}

	t := func(k ...numAV) map[string]dynamodbtypes.KeysAndAttributes {
		return map[string]dynamodbtypes.KeysAndAttributes{fuzzTable: keys(k...)}
	}

	return []struct {
		name string
		req  map[string]dynamodbtypes.KeysAndAttributes
	}{
		{"setKey", t(set())},
		{"setKeyTwice", t(set(), set())},
		{"validKeysThenSetKey", t(ok("1"), ok("1"), set())},
		{"setKeyThenValidDuplicates", t(set(), ok("1"), ok("1"))},
		{"setKeyThenBadNumber", t(set(), bad())},
		{"badNumberThenSetKey", t(bad(), set())},
		{"duplicateMembersKey", t(dup())},
		{"duplicateMembersKeyThenDuplicateKeys", t(dup(), ok("1"), ok("1"))},
		{"duplicateKeysThenDuplicateMembersKey", t(ok("1"), ok("1"), dup())},
		{"duplicateMembersInNestedKey", t(nested())},
		{"duplicateKeysThenNestedDuplicateMembers", t(ok("1"), ok("1"), nested())},
		{"nestedDuplicateMembersThenDuplicateKeys", t(nested(), ok("1"), ok("1"))},
		{"emptyListKey", t(emptyList())},
		{"duplicateKeysThenEmptyListKey", t(ok("1"), ok("1"), emptyList())},
		{"emptyListKeyThenDuplicateKeys", t(emptyList(), ok("1"), ok("1"))},
		{"setKeyAt101st", t(append(many(), set())...)},
		{"duplicateMembersKeyAt101st", t(append(many(), dup())...)},
		{"emptyListKeyAt101st", t(append(many(), emptyList())...)},
		{"unknownTable", map[string]dynamodbtypes.KeysAndAttributes{"zz_unknown": keys(set())}},
		{"unknownTableBeforeSetKey", map[string]dynamodbtypes.KeysAndAttributes{"aa_unknown": keys(ok("1")), fuzzTable: keys(set())}},
		{"setKeyInUnknownTableAfter", map[string]dynamodbtypes.KeysAndAttributes{"zz_unknown": keys(set()), fuzzTable: keys(ok("1"))}},
		{"setKeyInUnknownTableBefore", map[string]dynamodbtypes.KeysAndAttributes{"aa_unknown": keys(set()), fuzzTable: keys(ok("1"))}},
		// the same order for a scalar of the wrong type, which is not about sets. A key of a table
		// that exists next to another table that does not is not pinned: Local goes through the
		// tables in the order of its own map, not by name, and minidyn by name.
		{"scalarMismatchKey", t(numAV{"pk": fzS("a"), "sk": fzS("x")})},
		{"duplicateMembersKeyInUnknownTable", map[string]dynamodbtypes.KeysAndAttributes{"aa_unknown": keys(dup()), fuzzTable: keys(ok("1"))}},
	}
}

func TestE2E_SetKeyBatchGetOrder(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		env := emptySetSetup(t, client)

		var out []string

		for _, c := range setKeyBatchGetCases() {
			_, err := env.client.BatchGetItem(env.ctx, &dynamodb.BatchGetItemInput{RequestItems: c.req})
			out = append(out, c.name+" => "+fuzzErrString(err))
		}

		// the projection (an undeclared name here) comes after the keys of the table
		_, err := env.client.BatchGetItem(env.ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
			fuzzTable: {Keys: []numAV{{"pk": fzS("a"), "sk": esSS("x")}}, ProjectionExpression: aws.String("#a")},
		}})
		out = append(out, "setKeyWithUndeclaredProjectionName => "+fuzzErrString(err))

		if testing.Verbose() {
			for _, l := range out {
				t.Log(l)
			}
		}

		return out
	})
}
