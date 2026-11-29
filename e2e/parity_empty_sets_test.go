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

// DynamoDB rejects an empty String, Number or Binary Set, as an attribute of a written item
// (top level or nested in L and M) and as the value of an expression placeholder (#294). The
// text keeps Local's wording, double space included ("An string set  may not be empty"). The
// cases below also pin where the empty set sits among the other value checks.

type emptySetEnv = numValEnv

func emptySetSetup(t *testing.T, client *dynamodb.Client) emptySetEnv {
	t.Helper()

	return numValSetup(t, client)
}

func esSS(v ...string) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberSS{Value: v}
}

func esBS(v ...[]byte) dynamodbtypes.AttributeValue {
	return &dynamodbtypes.AttributeValueMemberBS{Value: v}
}

// esValues are the attribute values every placement is run with: the empty sets alone, nested,
// and next to each other kind of problem, in both orders.
func esValues() []struct {
	name string
	av   dynamodbtypes.AttributeValue
} {
	empty := map[string]dynamodbtypes.AttributeValue{"SS": esSS(), "NS": numValNS(), "BS": esBS()}
	nul := &dynamodbtypes.AttributeValueMemberNULL{Value: true}

	var out []struct {
		name string
		av   dynamodbtypes.AttributeValue
	}

	add := func(name string, av dynamodbtypes.AttributeValue) {
		out = append(out, struct {
			name string
			av   dynamodbtypes.AttributeValue
		}{name, av})
	}

	for _, k := range []string{"SS", "NS", "BS"} {
		add(k+"/empty", empty[k])
		add(k+"/inList", numValList(fzN("1"), empty[k]))
		add(k+"/inMap", numValMap("a", empty[k]))
		add(k+"/deep", numValList(numValMap("a", numValList(empty[k]))))
	}

	add("SS/nonEmpty", esSS("a"))
	add("NS/nonEmpty", numValNS("1"))
	add("BS/nonEmpty", esBS([]byte("a")))
	add("SS/emptyMember", esSS(""))
	add("BS/emptyMember", esBS([]byte{}))

	// the order against the other value checks, in both orders, in one list
	add("list/emptySSThenBadNumber", numValList(esSS(), fzN("abc")))
	add("list/badNumberThenEmptySS", numValList(fzN("abc"), esSS()))
	add("list/emptySSThenDupSS", numValList(esSS(), esSS("a", "a")))
	add("list/dupSSThenEmptySS", numValList(esSS("a", "a"), esSS()))
	add("list/emptyNSThenDupNS", numValList(numValNS(), numValNS("1", "1")))
	add("list/dupNSThenEmptyNS", numValList(numValNS("1", "1"), numValNS()))
	add("list/emptyBSThenDupBS", numValList(esBS(), esBS([]byte("a"), []byte("a"))))
	add("list/dupBSThenEmptyBS", numValList(esBS([]byte("a"), []byte("a")), esBS()))
	add("list/emptyNSThenBadNumberSet", numValList(numValNS(), numValNS("abc")))
	add("list/badNumberSetThenEmptyNS", numValList(numValNS("abc"), numValNS()))
	// The SDK drops a nil list element, so [emptySS, nil] is not sent as such here: it is covered
	// by TestValidateItemAttributeValue_emptySetOrder in types. #281 covers null set members now:
	// see TestE2E_NullSetElements for the wire and the types unit test
	// TestValidateItemAttributeValue_nullSetMembers.
	add("list/emptySSThenNULL", numValList(esSS(), nul))
	add("list/emptySSThenEmptyNS", numValList(esSS(), numValNS()))
	add("list/emptyNSThenEmptySS", numValList(numValNS(), esSS()))
	add("list/emptyBSThenEmptySS", numValList(esBS(), esSS()))

	return out
}

func esItemOps() []struct {
	name string
	run  func(env emptySetEnv, av dynamodbtypes.AttributeValue) error
} {
	type op = struct {
		name string
		run  func(env emptySetEnv, av dynamodbtypes.AttributeValue) error
	}

	table := aws.String(fuzzTable)

	return []op{
		{"PutItem", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.PutItem(env.ctx, &dynamodb.PutItemInput{TableName: table, Item: numValItem(av)})

			return err
		}},
		{"BatchWriteItem", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.BatchWriteItem(env.ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				fuzzTable: {{PutRequest: &dynamodbtypes.PutRequest{Item: numValItem(av)}}},
			}})

			return err
		}},
		{"TransactWriteItems/put", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.TransactWriteItems(env.ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
				{Put: &dynamodbtypes.Put{TableName: table, Item: numValItem(av)}},
			}})

			return err
		}},
		{"UpdateItem/set", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.UpdateItem(env.ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: numValKey("1"), UpdateExpression: aws.String("SET x = :v"), ExpressionAttributeValues: numAV{":v": av},
			})

			return err
		}},
		{"UpdateItem/add", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.UpdateItem(env.ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: numValKey("1"), UpdateExpression: aws.String("ADD x :v"), ExpressionAttributeValues: numAV{":v": av},
			})

			return err
		}},
		{"UpdateItem/delete", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.UpdateItem(env.ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: numValKey("1"), UpdateExpression: aws.String("DELETE x :v"), ExpressionAttributeValues: numAV{":v": av},
			})

			return err
		}},
		{"UpdateItem/condition", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.UpdateItem(env.ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: numValKey("1"), UpdateExpression: aws.String("SET y = :one"),
				ConditionExpression:       aws.String("attribute_not_exists(x) OR x = :v"),
				ExpressionAttributeValues: numAV{":v": av, ":one": fzN("1")},
			})

			return err
		}},
		{"PutItem/condition", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.PutItem(env.ctx, &dynamodb.PutItemInput{
				TableName: table, Item: numValItem(fzS("c")),
				ConditionExpression: aws.String("attribute_not_exists(x) OR x = :v"), ExpressionAttributeValues: numAV{":v": av},
			})

			return err
		}},
		{"DeleteItem/condition", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.DeleteItem(env.ctx, &dynamodb.DeleteItemInput{
				TableName: table, Key: numValKey("3"),
				ConditionExpression: aws.String("attribute_not_exists(x) OR x = :v"), ExpressionAttributeValues: numAV{":v": av},
			})

			return err
		}},
		{"Query/filter", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.Query(env.ctx, &dynamodb.QueryInput{
				TableName: table, KeyConditionExpression: aws.String("pk = :p"), FilterExpression: aws.String("x = :v"),
				ExpressionAttributeValues: numAV{":p": fzS("a"), ":v": av},
			})

			return err
		}},
		{"Scan/filter", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.Scan(env.ctx, &dynamodb.ScanInput{
				TableName: table, FilterExpression: aws.String("x = :v"), ExpressionAttributeValues: numAV{":v": av},
			})

			return err
		}},
		{"Scan/contains", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.Scan(env.ctx, &dynamodb.ScanInput{
				TableName: table, FilterExpression: aws.String("contains(x, :v)"), ExpressionAttributeValues: numAV{":v": av},
			})

			return err
		}},
		{"TransactWriteItems/update", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.TransactWriteItems(env.ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
				{Update: &dynamodbtypes.Update{
					TableName: table, Key: numValKey("1"), UpdateExpression: aws.String("SET x = :v"), ExpressionAttributeValues: numAV{":v": av},
				}},
			}})

			return err
		}},
		{"TransactWriteItems/conditionCheck", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.TransactWriteItems(env.ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
				{ConditionCheck: &dynamodbtypes.ConditionCheck{
					TableName: table, Key: numValKey("1"), ConditionExpression: aws.String("attribute_not_exists(x) OR x = :v"),
					ExpressionAttributeValues: numAV{":v": av},
				}},
			}})

			return err
		}},
	}
}

func esKeyOps() []struct {
	name string
	run  func(env emptySetEnv, av dynamodbtypes.AttributeValue) error
} {
	type op = struct {
		name string
		run  func(env emptySetEnv, av dynamodbtypes.AttributeValue) error
	}

	table := aws.String(fuzzTable)
	key := func(av dynamodbtypes.AttributeValue) numAV { return numAV{"pk": fzS("a"), "sk": av} }

	return []op{
		{"GetItem/key", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.GetItem(env.ctx, &dynamodb.GetItemInput{TableName: table, Key: key(av)})

			return err
		}},
		{"DeleteItem/key", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.DeleteItem(env.ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key(av)})

			return err
		}},
		{"UpdateItem/key", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.UpdateItem(env.ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: key(av), UpdateExpression: aws.String("SET y = :one"), ExpressionAttributeValues: numAV{":one": fzN("1")},
			})

			return err
		}},
		{"PutItem/key", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.PutItem(env.ctx, &dynamodb.PutItemInput{TableName: table, Item: key(av)})

			return err
		}},
		{"BatchGetItem/key", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.BatchGetItem(env.ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				fuzzTable: {Keys: []numAV{key(av)}},
			}})

			return err
		}},
		{"Query/exclusiveStartKey", func(env emptySetEnv, av dynamodbtypes.AttributeValue) error {
			_, err := env.client.Query(env.ctx, &dynamodb.QueryInput{
				TableName: table, KeyConditionExpression: aws.String("pk = :p"), ExpressionAttributeValues: numAV{":p": fzS("a")},
				ExclusiveStartKey: key(av),
			})

			return err
		}},
	}
}

func emptySetName(name string) bool {
	for _, suffix := range []string{"/empty", "/inList", "/inMap", "/deep"} {
		if strings.HasSuffix(name, suffix) {
			return true
		}
	}

	return false
}

func esRun(t *testing.T, client *dynamodb.Client) []string {
	t.Helper()

	env := emptySetSetup(t, client)
	ctx := context.Background()

	var out []string

	ops := esItemOps()

	for _, op := range append(ops, esKeyOps()...) {
		isKeyOp := strings.Contains(op.name, "key") || strings.Contains(op.name, "Key")

		for _, v := range esValues() {
			// A set that is not empty in a key is a wrong key type, which minidyn words
			// differently from Local ("Type mismatch for key" vs "Invalid attribute value
			// type"): not what these cases are about.
			if isKeyOp && !strings.HasPrefix(v.name, "list/") && !emptySetName(v.name) {
				continue
			}

			line := fmt.Sprintf("%s %s => %s", op.name, v.name, numValResult(op.run(env, v.av)))
			out = append(out, line)

			// Leave the table as setup made it.
			_, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(fuzzTable), Key: numValKey("2")})
			require.NoError(t, err)

			_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(fuzzTable), Item: numValKey("1")})
			require.NoError(t, err)
		}
	}

	return out
}

func TestE2E_EmptySets(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		out := esRun(t, client)
		if testing.Verbose() {
			for _, l := range out {
				t.Log(l)
			}
		}

		return out
	})
}

// emptySetBatchGetCases pin where an empty set in a key of a BatchGetItem sits among the other
// checks of the request: the numbers of the keys, a duplicate key, the 100 key limit and a table
// that does not exist.
func emptySetBatchGetCases() []struct {
	name string
	req  map[string]dynamodbtypes.KeysAndAttributes
} {
	empty := func() numAV { return numAV{"pk": fzS("a"), "sk": esSS()} }
	bad := func() numAV { return numAV{"pk": fzS("a"), "sk": fzN("abc")} }
	ok := func(n string) numAV { return numAV{"pk": fzS("a"), "sk": fzN(n)} }
	keys := func(k ...numAV) dynamodbtypes.KeysAndAttributes { return dynamodbtypes.KeysAndAttributes{Keys: k} }

	// many returns a new slice of 100 distinct keys each time, so appending to it is safe.
	many := func() []numAV {
		out := make([]numAV, 0, 101)
		for i := range 100 {
			out = append(out, ok(fmt.Sprint(i+10)))
		}

		return out
	}

	return []struct {
		name string
		req  map[string]dynamodbtypes.KeysAndAttributes
	}{
		{"duplicateEmptySetKeys", map[string]dynamodbtypes.KeysAndAttributes{fuzzTable: keys(empty(), empty())}},
		{"emptySetKeyThenDuplicate", map[string]dynamodbtypes.KeysAndAttributes{fuzzTable: keys(empty(), ok("1"), ok("1"))}},
		{"duplicateThenEmptySetKey", map[string]dynamodbtypes.KeysAndAttributes{fuzzTable: keys(ok("1"), ok("1"), empty())}},
		{"unknownTable", map[string]dynamodbtypes.KeysAndAttributes{"zz_unknown": keys(empty())}},
		{"unknownTableThenKnown", map[string]dynamodbtypes.KeysAndAttributes{"zz_unknown": keys(ok("1")), fuzzTable: keys(empty())}},
		{"knownThenUnknownTable", map[string]dynamodbtypes.KeysAndAttributes{"aa_unknown": keys(ok("1")), fuzzTable: keys(empty())}},
		{"emptySetKeyInUnknownWithKnown", map[string]dynamodbtypes.KeysAndAttributes{"zz_unknown": keys(empty()), fuzzTable: keys(ok("1"))}},
		{"emptySetKeyInEarlierUnknown", map[string]dynamodbtypes.KeysAndAttributes{"aa_unknown": keys(empty()), fuzzTable: keys(ok("1"))}},
		{"101stKey", map[string]dynamodbtypes.KeysAndAttributes{fuzzTable: keys(append(many(), empty())...)}},
		{"101stKeyDuplicate", map[string]dynamodbtypes.KeysAndAttributes{fuzzTable: keys(append(many(), ok("10"))...)}},
		{"emptySetKeyThenBadNumberKey", map[string]dynamodbtypes.KeysAndAttributes{fuzzTable: keys(empty(), bad())}},
		{"badNumberKeyThenEmptySetKey", map[string]dynamodbtypes.KeysAndAttributes{fuzzTable: keys(bad(), empty())}},
		{"emptySetAndBadNumberInOneKey", map[string]dynamodbtypes.KeysAndAttributes{fuzzTable: keys(numAV{"pk": fzN("abc"), "sk": esSS()})}},
		{"emptySetInPkBadNumberInSk", map[string]dynamodbtypes.KeysAndAttributes{fuzzTable: keys(numAV{"pk": esSS(), "sk": fzN("abc")})}},
		{"emptySetKey", map[string]dynamodbtypes.KeysAndAttributes{fuzzTable: keys(empty())}},
	}
}

func TestE2E_EmptySetBatchGetOrder(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		env := emptySetSetup(t, client)

		var out []string

		for _, c := range emptySetBatchGetCases() {
			_, err := env.client.BatchGetItem(env.ctx, &dynamodb.BatchGetItemInput{RequestItems: c.req})
			out = append(out, c.name+" => "+numValResult(err))
		}

		if testing.Verbose() {
			for _, l := range out {
				t.Log(l)
			}
		}

		return out
	})
}
