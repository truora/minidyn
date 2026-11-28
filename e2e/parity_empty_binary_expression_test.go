package e2e

import (
	"context"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// An empty B is a valid value for a non-key attribute: an expression can bind it, store it
// and read it back. For the key attribute of an index, an update that sets it is rejected
// with the empty-value error. Table "ebx" has pk S, GSI by-gb on gb B and GSI by-gs on gs S.

const emptyBinaryTable = "ebx"

func ebxCreate(ctx context.Context, t *testing.T, client *dynamodb.Client) {
	t.Helper()

	hash := dynamodbtypes.KeyTypeHash
	all := &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll}

	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(emptyBinaryTable),
		BillingMode: dynamodbtypes.BillingModePayPerRequest,
		KeySchema:   []dynamodbtypes.KeySchemaElement{ekKey("pk", hash)},
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{
			ekAttr("pk", dynamodbtypes.ScalarAttributeTypeS),
			ekAttr("gb", dynamodbtypes.ScalarAttributeTypeB),
			ekAttr("gs", dynamodbtypes.ScalarAttributeTypeS),
		},
		GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{
			{IndexName: aws.String("by-gb"), KeySchema: []dynamodbtypes.KeySchemaElement{ekKey("gb", hash)}, Projection: all},
			{IndexName: aws.String("by-gs"), KeySchema: []dynamodbtypes.KeySchemaElement{ekKey("gs", hash)}, Projection: all},
		},
	})
	require.NoError(t, err)
	parityWaitUntilGSIActive(ctx, t, client, emptyBinaryTable, "by-gb")
	parityWaitUntilGSIActive(ctx, t, client, emptyBinaryTable, "by-gs")
}

// ebxDescribe renders an attribute so a nil and an empty B differ.
func ebxDescribe(v dynamodbtypes.AttributeValue) string {
	if b, ok := v.(*dynamodbtypes.AttributeValueMemberB); ok {
		return fmt.Sprintf("B(nil=%t,len=%d)", b.Value == nil, len(b.Value))
	}

	return fmt.Sprintf("%T", v)
}

func ebxCase(fn func(ctx context.Context, t *testing.T, c *dynamodb.Client) any) func(t *testing.T, c *dynamodb.Client) any {
	return func(t *testing.T, c *dynamodb.Client) any {
		t.Helper()
		ctx := context.Background()

		ebxCreate(ctx, t, c)

		_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(emptyBinaryTable), Item: ekItem{
			"pk": ekS("a"), "x": ekB(), "y": ekB(1), "s": ekS("s"),
		}})
		require.NoError(t, err)

		return fn(ctx, t, c)
	}
}

func ebxUpdate(expr string, key string, v dynamodbtypes.AttributeValue) func(ctx context.Context, t *testing.T, c *dynamodb.Client) any {
	return func(ctx context.Context, t *testing.T, c *dynamodb.Client) any {
		t.Helper()

		_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: aws.String(emptyBinaryTable), Key: ekItem{"pk": ekS(key)},
			UpdateExpression: aws.String(expr), ExpressionAttributeValues: ekItem{":v": v},
		})
		if err != nil {
			return fuzzErrString(err)
		}

		out, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(emptyBinaryTable), Key: ekItem{"pk": ekS(key)}})
		require.NoError(t, err)

		return map[string]string{"x": ebxDescribe(out.Item["x"]), "g": ebxDescribe(out.Item["gb"]), "gs": ebxDescribe(out.Item["gs"])}
	}
}

func ebxCondition(cond string) func(ctx context.Context, t *testing.T, c *dynamodb.Client) any {
	return func(ctx context.Context, t *testing.T, c *dynamodb.Client) any {
		t.Helper()

		vals := ekItem{":e": ekB(), ":one": ekB(1), ":zero": &dynamodbtypes.AttributeValueMemberN{Value: "0"}, ":t": ekS("B")}
		for k := range vals {
			if !containsPlaceholder(cond, k) {
				delete(vals, k)
			}
		}

		if len(vals) == 0 {
			vals = nil
		}

		_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: aws.String(emptyBinaryTable), Item: ekItem{"pk": ekS("a"), "x": ekB(), "y": ekB(1)},
			ConditionExpression: aws.String(cond), ExpressionAttributeValues: vals,
		})
		cond1 := fuzzErrString(err)

		scan, err := c.Scan(ctx, &dynamodb.ScanInput{
			TableName: aws.String(emptyBinaryTable), FilterExpression: aws.String(cond), ExpressionAttributeValues: vals,
		})
		if err != nil {
			return []string{cond1, fuzzErrString(err)}
		}

		return []string{cond1, fmt.Sprintf("scan=%d", len(scan.Items))}
	}
}

func containsPlaceholder(expr, name string) bool {
	for i := 0; i+len(name) <= len(expr); i++ {
		if expr[i:i+len(name)] == name {
			end := i + len(name)
			if end == len(expr) || !(expr[end] >= 'a' && expr[end] <= 'z' || expr[end] >= '0' && expr[end] <= '9') {
				return true
			}
		}
	}

	return false
}

func TestE2E_EmptyBinaryExpression(t *testing.T) {
	e := ekB()

	tests := []struct {
		name string
		fn   func(ctx context.Context, t *testing.T, c *dynamodb.Client) any
	}{
		{"SetNonKeyAttribute", ebxUpdate("SET z = :v", "a", e)},
		{"SetNonKeyAttributeNewItem", ebxUpdate("SET x = :v", "new", e)},
		{"SetBinaryGSIKey", ebxUpdate("SET gb = :v", "a", e)},
		{"SetStringGSIKey", ebxUpdate("SET gs = :v", "a", e)},
		{"ConditionEquals", ebxCondition("x = :e")},
		{"ConditionNotEquals", ebxCondition("x <> :e")},
		{"ConditionLess", ebxCondition("x < :one")},
		{"ConditionGreaterEqual", ebxCondition("y >= :e")},
		{"ConditionBetween", ebxCondition("x BETWEEN :e AND :one")},
		{"ConditionIn", ebxCondition("x IN (:e, :one)")},
		{"ConditionSizeZero", ebxCondition("size(x) = :zero")},
		{"ConditionSizeGreater", ebxCondition("size(y) > :zero")},
		{"ConditionBeginsWithEmpty", ebxCondition("begins_with(y, :e)")},
		{"ConditionBeginsWithStoredEmpty", ebxCondition("begins_with(x, :e)")},
		{"ConditionContainsEmpty", ebxCondition("contains(y, :e)")},
		{"ConditionAttributeType", ebxCondition("attribute_type(x, :t)")},
		{"ConditionAttributeExists", ebxCondition("attribute_exists(x)")},
		{"ProjectionReturnsEmpty", func(ctx context.Context, t *testing.T, c *dynamodb.Client) any {
			t.Helper()

			out, err := c.GetItem(ctx, &dynamodb.GetItemInput{
				TableName: aws.String(emptyBinaryTable), Key: ekItem{"pk": ekS("a")}, ProjectionExpression: aws.String("x, s"),
			})
			require.NoError(t, err)

			scan, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(emptyBinaryTable), ProjectionExpression: aws.String("x")})
			require.NoError(t, err)
			require.Len(t, scan.Items, 1)

			return []string{ebxDescribe(out.Item["x"]), ebxDescribe(scan.Items[0]["x"])}
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { RunE2E(t, ebxCase(tt.fn)) })
	}
}
