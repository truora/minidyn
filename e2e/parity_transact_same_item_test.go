package e2e

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// A TransactWriteItems that names an item twice is judged item by item, in request order, and a
// repeated item against the state the earlier ones left inside the transaction: a Put or an Update
// has created it, a Delete has removed it (#425). The condition of the repeated item is evaluated
// first; the ValidationException "Transaction request cannot include multiple operations on one
// item" comes only when it passes. An earlier item that fails does not leave anything.

const (
	sameItemHashTable      = "tx_same_item_hash"
	sameItemHashRangeTable = "tx_same_item_hash_range"
)

type sameItemOp struct {
	kind string // put, update, delete, check
	cond string
	old  bool // ReturnValuesOnConditionCheckFailure ALL_OLD
}

func sameItemCreateTables(ctx context.Context, t *testing.T, client *dynamodb.Client) {
	t.Helper()

	hash, rng := dynamodbtypes.KeyTypeHash, dynamodbtypes.KeyTypeRange
	str := dynamodbtypes.ScalarAttributeTypeS

	parityCreateTable(ctx, t, client, &dynamodb.CreateTableInput{
		TableName:            aws.String(sameItemHashTable),
		BillingMode:          dynamodbtypes.BillingModePayPerRequest,
		KeySchema:            []dynamodbtypes.KeySchemaElement{ekKey("pk", hash)},
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{ekAttr("pk", str)},
	})
	parityCreateTable(ctx, t, client, &dynamodb.CreateTableInput{
		TableName:            aws.String(sameItemHashRangeTable),
		BillingMode:          dynamodbtypes.BillingModePayPerRequest,
		KeySchema:            []dynamodbtypes.KeySchemaElement{ekKey("pk", hash), ekKey("sk", rng)},
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{ekAttr("pk", str), ekAttr("sk", str)},
	})
}

func sameItemMember(table string, key ekItem, op sameItemOp) dynamodbtypes.TransactWriteItem {
	var cond *string
	if op.cond != "" {
		cond = aws.String(op.cond)
	}

	tbl := aws.String(table)

	var (
		vals ekItem
		rv   dynamodbtypes.ReturnValuesOnConditionCheckFailure
	)

	if strings.Contains(op.cond, ":b") {
		vals = ekItem{":b": ekS("before")}
	}

	if op.old {
		rv = dynamodbtypes.ReturnValuesOnConditionCheckFailureAllOld
	}

	switch op.kind {
	case "put":
		item := ekItem{"x": ekS("put")}
		for k, v := range key {
			item[k] = v
		}

		return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
			TableName: tbl, Item: item, ConditionExpression: cond,
			ExpressionAttributeValues: vals, ReturnValuesOnConditionCheckFailure: rv,
		}}
	case "update":
		uvals := ekItem{":v": ekS("update")}
		for k, v := range vals {
			uvals[k] = v
		}

		return dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
			TableName: tbl, Key: key, ConditionExpression: cond,
			UpdateExpression:          aws.String("SET x = :v"),
			ExpressionAttributeValues: uvals, ReturnValuesOnConditionCheckFailure: rv,
		}}
	case "delete":
		return dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{
			TableName: tbl, Key: key, ConditionExpression: cond,
			ExpressionAttributeValues: vals, ReturnValuesOnConditionCheckFailure: rv,
		}}
	default:
		return dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
			TableName: tbl, Key: key, ConditionExpression: cond,
			ExpressionAttributeValues: vals, ReturnValuesOnConditionCheckFailure: rv,
		}}
	}
}

type sameItemPair struct {
	name        string
	first, next sameItemOp
}

func sameItemPairs() []sameItemPair {
	exists, notExists := "attribute_exists(pk)", "attribute_not_exists(pk)"

	var pairs []sameItemPair

	// the six rows of the issue and every combination of a write with a ConditionCheck, in both orders
	for _, kind := range []string{"put", "update", "delete"} {
		for _, cond := range []string{exists, notExists} {
			pairs = append(pairs,
				sameItemPair{kind + "ThenCheck/" + cond, sameItemOp{kind: kind}, sameItemOp{kind: "check", cond: cond}},
				sameItemPair{"checkThen" + kind + "/" + cond, sameItemOp{kind: "check", cond: cond}, sameItemOp{kind: kind}},
			)
		}
	}

	// both items write: the second one has its own condition, and the first one may fail its own
	for _, first := range []string{"put", "update", "delete"} {
		for _, next := range []string{"put", "update", "delete"} {
			for _, cond := range []string{"", exists, notExists} {
				pairs = append(pairs,
					sameItemPair{first + "Then" + next + "/" + cond, sameItemOp{kind: first}, sameItemOp{kind: next, cond: cond}},
					sameItemPair{first + "FailsThen" + next + "/" + cond, sameItemOp{kind: first, cond: "attribute_exists(zz)"}, sameItemOp{kind: next, cond: cond}},
				)
			}
		}
	}

	// the first item fails its own condition, the second one checks the item
	for _, first := range []string{"put", "update", "delete"} {
		for _, cond := range []string{exists, notExists} {
			pairs = append(pairs, sameItemPair{first + "FailsThenCheck/" + cond, sameItemOp{kind: first, cond: "attribute_exists(zz)"}, sameItemOp{kind: "check", cond: cond}})
		}
	}

	// the later item asks for the item it was judged against back (ALL_OLD): the one the earlier
	// item left or the one before the transaction
	for _, first := range []string{"put", "update", "delete"} {
		for _, next := range []string{"check", "put", "update", "delete"} {
			for _, cond := range []string{notExists, "x = :b"} {
				pairs = append(pairs, sameItemPair{first + "Then" + next + "AllOld/" + cond, sameItemOp{kind: first}, sameItemOp{kind: next, cond: cond, old: true}})
			}
		}
	}

	return pairs
}

// sameItemReasonItems is the x attribute of the item each cancellation reason returns, "-" for a
// reason with no item.
func sameItemReasonItems(err error) string {
	var canceled *dynamodbtypes.TransactionCanceledException
	if !errors.As(err, &canceled) {
		return ""
	}

	out := " items="

	for _, r := range canceled.CancellationReasons {
		x := "-"
		if v, ok := r.Item["x"].(*dynamodbtypes.AttributeValueMemberS); ok {
			x = v.Value
		}

		out += x + ","
	}

	return out
}

// sameItemCase runs one transaction on a fresh key of the table and answers it with what the item
// holds afterwards: a cancelled or rejected transaction leaves it as it was.
func sameItemCase(ctx context.Context, t *testing.T, client *dynamodb.Client, table string, n int, p sameItemPair, existing bool) string {
	t.Helper()

	key := ekItem{"pk": ekS("k" + strconv.Itoa(n))}
	if table == sameItemHashRangeTable {
		key["sk"] = ekS("1")
	}

	if existing {
		item := ekItem{"x": ekS("before")}
		for k, v := range key {
			item[k] = v
		}

		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: item})
		require.NoError(t, err)
	}

	_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{
		sameItemMember(table, key, p.first), sameItemMember(table, key, p.next),
	}})

	got, getErr := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(table), Key: key})
	require.NoError(t, getErr)

	stored := "absent"
	if x, ok := got.Item["x"].(*dynamodbtypes.AttributeValueMemberS); ok {
		stored = x.Value
	}

	return table + "/" + p.name + "/existing=" + strconv.FormatBool(existing) + " => " + cancellationString(err) + sameItemReasonItems(err) + " stored=" + stored
}

func TestE2E_TransactWriteSameItemJudgment(t *testing.T) {
	pairs := sameItemPairs()

	RunE2E(t, func(t *testing.T, client *dynamodb.Client) []string {
		t.Helper()

		ctx := context.Background()
		sameItemCreateTables(ctx, t, client)

		var out []string

		n := 0

		for _, table := range []string{sameItemHashTable, sameItemHashRangeTable} {
			for _, p := range pairs {
				for _, existing := range []bool{false, true} {
					n++

					out = append(out, sameItemCase(ctx, t, client, table, n, p, existing))
				}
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
