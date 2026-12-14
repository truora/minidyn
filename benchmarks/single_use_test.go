package benchmarks

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/truora/minidyn/aws-v2/client"
)

// singleUseSize is the table size used by BenchmarkSingleUse. Single-use expression and
// per-operation overhead does not depend on table size (except ScanFilterFullTable), so a single
// 100-item table matches BenchmarkOps/.../items=100 for side-by-side comparison.
const singleUseSize = 100

// singleUseSeq gives every call a distinct placeholder suffix across iterations and -count runs,
// defeating the process-wide expression caches (placeholder, condition, update, projection) so
// every operation pays the full cold / single-use cost.
var singleUseSeq atomic.Int64

func nextTag() string {
	return strconv.FormatInt(singleUseSeq.Add(1), 10)
}

// singleUseOps mirrors the expression-bearing operations of benchOps (plus projection and
// conditional put/delete) with unique expressions on every call.
var singleUseOps = []benchOp{
	{"GetItemProjection", func(ctx context.Context, c *client.Client, size, i int) error {
		tag := nextTag()
		stName, nmName := "#gps"+tag, "#gpn"+tag

		_, err := c.GetItem(ctx, &dynamodb.GetItemInput{
			TableName:                aws.String(benchTable),
			Key:                      key(spread(i, size)),
			ProjectionExpression:     aws.String(stName + ", tags, info." + nmName),
			ExpressionAttributeNames: map[string]string{stName: "status", nmName: "name"},
		})

		return err
	}},
	{"PutItemConditional", func(ctx context.Context, c *client.Client, size, i int) error {
		tag := nextTag()
		pkName := "#pc" + tag

		_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
			TableName:                aws.String(benchTable),
			Item:                     item(spread(i, size)),
			ConditionExpression:      aws.String("attribute_exists(" + pkName + ")"),
			ExpressionAttributeNames: map[string]string{pkName: "pk"},
		})

		return err
	}},
	{"PutItemNewThenDeleteConditional", func(ctx context.Context, c *client.Client, size, i int) error {
		tag := nextTag()
		pkName := "#dc" + tag
		it := item(size + i%itemsPerPartition)

		if _, err := c.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: aws.String(benchTable),
			Item:      it,
		}); err != nil {
			return err
		}

		_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{
			TableName:                aws.String(benchTable),
			Key:                      map[string]types.AttributeValue{"pk": it["pk"], "sk": it["sk"]},
			ConditionExpression:      aws.String("attribute_exists(" + pkName + ")"),
			ExpressionAttributeNames: map[string]string{pkName: "pk"},
		})

		return err
	}},
	{"UpdateItemCounter", func(ctx context.Context, c *client.Client, size, i int) error {
		tag := nextTag()
		oneVal := ":uc" + tag
		pkName := "#uc" + tag

		_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                 aws.String(benchTable),
			Key:                       key(spread(i, size)),
			UpdateExpression:          aws.String("SET n = n + " + oneVal),
			ConditionExpression:       aws.String("attribute_exists(" + pkName + ")"),
			ExpressionAttributeNames:  map[string]string{pkName: "pk"},
			ExpressionAttributeValues: map[string]types.AttributeValue{oneVal: n(1)},
		})

		return err
	}},
	{"UpdateItemNamedCondition", func(ctx context.Context, c *client.Client, size, i int) error {
		tag := nextTag()
		nName, stName, pkName := "#un"+tag, "#ust"+tag, "#upk"+tag
		oneVal, stVal, zeroVal := ":uone"+tag, ":ust"+tag, ":uz"+tag

		_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                aws.String(benchTable),
			Key:                      key(spread(i, size)),
			UpdateExpression:         aws.String("SET " + nName + " = " + nName + " + " + oneVal + ", " + stName + " = " + stVal),
			ConditionExpression:      aws.String("attribute_exists(" + pkName + ") AND " + nName + " >= " + zeroVal),
			ExpressionAttributeNames: map[string]string{nName: "n", stName: "status", pkName: "pk"},
			ExpressionAttributeValues: map[string]types.AttributeValue{
				oneVal: n(1), stVal: s("active"), zeroVal: n(0),
			},
		})

		return err
	}},
	{"UpdateItemIndexKey", func(ctx context.Context, c *client.Client, size, i int) error {
		tag := nextTag()
		gVal := ":ug" + tag

		_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                 aws.String(benchTable),
			Key:                       key(spread(i, size)),
			UpdateExpression:          aws.String("SET g = " + gVal),
			ExpressionAttributeValues: map[string]types.AttributeValue{gVal: s(gOf(spread(i+1, size)))},
		})

		return err
	}},
	{"QueryPartition", func(ctx context.Context, c *client.Client, size, i int) error {
		tag := nextTag()
		pVal := ":qp" + tag

		_, err := c.Query(ctx, &dynamodb.QueryInput{
			TableName:                 aws.String(benchTable),
			KeyConditionExpression:    aws.String("pk = " + pVal),
			ExpressionAttributeValues: map[string]types.AttributeValue{pVal: s(pkOf(spread(i, size)))},
		})

		return err
	}},
	{"QueryRangeLimit", func(ctx context.Context, c *client.Client, size, i int) error {
		tag := nextTag()
		pVal, sVal := ":qrp"+tag, ":qrs"+tag

		_, err := c.Query(ctx, &dynamodb.QueryInput{
			TableName:              aws.String(benchTable),
			KeyConditionExpression: aws.String("pk = " + pVal + " AND sk > " + sVal),
			ExpressionAttributeValues: map[string]types.AttributeValue{
				pVal: s(pkOf(spread(i, size))), sVal: s(skOf(2)),
			},
			Limit: aws.Int32(3),
		})

		return err
	}},
	{"QueryWithFilter", func(ctx context.Context, c *client.Client, size, i int) error {
		tag := nextTag()
		pVal, stVal, zVal := ":qfp"+tag, ":qfs"+tag, ":qfz"+tag
		stName := "#qfs" + tag

		_, err := c.Query(ctx, &dynamodb.QueryInput{
			TableName:                 aws.String(benchTable),
			KeyConditionExpression:    aws.String("pk = " + pVal),
			FilterExpression:          aws.String(stName + " = " + stVal + " AND info.size > " + zVal),
			ExpressionAttributeNames:  map[string]string{stName: "status"},
			ExpressionAttributeValues: map[string]types.AttributeValue{pVal: s(pkOf(spread(i, size))), stVal: s("active"), zVal: n(2)},
		})

		return err
	}},
	{"QueryGSI", func(ctx context.Context, c *client.Client, size, i int) error {
		tag := nextTag()
		gVal := ":qg" + tag

		_, err := c.Query(ctx, &dynamodb.QueryInput{
			TableName:                 aws.String(benchTable),
			IndexName:                 aws.String(benchGSI),
			KeyConditionExpression:    aws.String("g = " + gVal),
			ExpressionAttributeValues: map[string]types.AttributeValue{gVal: s(gOf(spread(i, size)))},
		})

		return err
	}},
	{"QueryGSIAfterWrite", func(ctx context.Context, c *client.Client, size, i int) error {
		tag := nextTag()
		uVal, qVal := ":qwu"+tag, ":qwg"+tag

		if _, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                 aws.String(benchTable),
			Key:                       key(spread(i, size)),
			UpdateExpression:          aws.String("SET g = " + uVal),
			ExpressionAttributeValues: map[string]types.AttributeValue{uVal: s(gOf(spread(i+1, size)))},
		}); err != nil {
			return err
		}

		_, err := c.Query(ctx, &dynamodb.QueryInput{
			TableName:                 aws.String(benchTable),
			IndexName:                 aws.String(benchGSI),
			KeyConditionExpression:    aws.String("g = " + qVal),
			ExpressionAttributeValues: map[string]types.AttributeValue{qVal: s(gOf(spread(i, size)))},
		})

		return err
	}},
	{"TransactWritePutUpdate", func(ctx context.Context, c *client.Client, size, i int) error {
		tag := nextTag()
		oneVal := ":tx" + tag

		_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: aws.String(benchTable), Item: item(spread(i, size))}},
				{Update: &types.Update{
					TableName:                 aws.String(benchTable),
					Key:                       key(spread(i+1, size)),
					UpdateExpression:          aws.String("SET n = n + " + oneVal),
					ExpressionAttributeValues: map[string]types.AttributeValue{oneVal: n(1)},
				}},
			},
		})

		return err
	}},
	{"ScanFilterFullTable", func(ctx context.Context, c *client.Client, _, _ int) error {
		tag := nextTag()
		stName, stVal := "#sc"+tag, ":sc"+tag

		_, err := c.Scan(ctx, &dynamodb.ScanInput{
			TableName:                 aws.String(benchTable),
			FilterExpression:          aws.String(stName + " = " + stVal),
			ExpressionAttributeNames:  map[string]string{stName: "status"},
			ExpressionAttributeValues: map[string]types.AttributeValue{stVal: s("active")},
		})

		return err
	}},
}

// BenchmarkSingleUse measures every expression-bearing operation when no expression cache entry
// is reused (a unique expression text per call), matching single-use test workloads.
func BenchmarkSingleUse(b *testing.B) {
	for _, op := range singleUseOps {
		b.Run(op.name, func(b *testing.B) {
			runBench(b, op, singleUseSize)
		})
	}
}

// TestSingleUseOps ensures every single-use benchmark succeeds in the normal unit-test suite.
func TestSingleUseOps(t *testing.T) {
	c := newTable(t, singleUseSize)
	ctx := context.Background()

	for _, op := range singleUseOps {
		t.Run(op.name, func(t *testing.T) {
			if err := op.run(ctx, c, singleUseSize, 0); err != nil {
				t.Fatalf("%s failed: %v", op.name, err)
			}
		})
	}
}
