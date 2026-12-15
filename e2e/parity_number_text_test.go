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

// The text a write stores for a number, compared as each engine returns it: the trace
// normalizer compares numbers by value, so only a test like this one sees their spelling.

// numTextItem is an item whose numbers are not in the form DynamoDB stores: a key of 1.0, a
// top-level 007, a number set, and numbers in a list and a map.
func numTextItem(sk string) map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{
		"pk": fzS("a"),
		"sk": fzN(sk),
		"n":  fzN("007"),
		"ns": &dynamodbtypes.AttributeValueMemberNS{Value: []string{"2.50", "1.0"}},
		"l":  &dynamodbtypes.AttributeValueMemberL{Value: []dynamodbtypes.AttributeValue{fzN("1.0")}},
		"m":  &dynamodbtypes.AttributeValueMemberM{Value: map[string]dynamodbtypes.AttributeValue{"x": fzN("2.50")}},
	}
}

func numTextKey(sk string) map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{"pk": fzS("a"), "sk": fzN(sk)}
}

// numTextRender writes an item's attributes in name order, numbers as they are spelled and the
// members of a set sorted.
func numTextRender(item map[string]dynamodbtypes.AttributeValue) string {
	var render func(av dynamodbtypes.AttributeValue) string

	render = func(av dynamodbtypes.AttributeValue) string {
		switch v := av.(type) {
		case *dynamodbtypes.AttributeValueMemberNS:
			members := append([]string(nil), v.Value...)
			sort.Strings(members)

			return "NS:" + strings.Join(members, "|")
		case *dynamodbtypes.AttributeValueMemberL:
			parts := make([]string, 0, len(v.Value))
			for _, e := range v.Value {
				parts = append(parts, render(e))
			}

			return "[" + strings.Join(parts, ",") + "]"
		case *dynamodbtypes.AttributeValueMemberM:
			return "{" + numTextRender(v.Value) + "}"
		default:
			return parityAttrValueString(av)
		}
	}

	names := make([]string, 0, len(item))
	for name := range item {
		names = append(names, name)
	}

	sort.Strings(names)

	parts := make([]string, 0, len(names))
	for _, name := range names {
		parts = append(parts, name+"="+render(item[name]))
	}

	return strings.Join(parts, " ")
}

func numTextGet(ctx context.Context, t *testing.T, client *dynamodb.Client, sk string) string {
	t.Helper()

	out, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(fuzzTable), Key: numTextKey(sk)})
	require.NoError(t, err)

	return numTextRender(out.Item)
}

func TestE2E_NumberText(t *testing.T) {
	tests := []struct {
		name string
		fn   func(t *testing.T, client *dynamodb.Client) any
	}{
		{
			name: "PutItem",
			fn: func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				ctx := context.Background()
				fuzzSetupFor(ctx, t, client, fuzzSchemaN, numTextItem("1.0"))

				return numTextGet(ctx, t, client, "1")
			},
		},
		{
			name: "BatchWriteAndTransactPut",
			fn: func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				ctx := context.Background()
				fuzzSetupFor(ctx, t, client, fuzzSchemaN)

				_, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
					RequestItems: map[string][]dynamodbtypes.WriteRequest{fuzzTable: {
						{PutRequest: &dynamodbtypes.PutRequest{Item: numTextItem("1.0")}},
					}},
				})
				require.NoError(t, err)

				_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
					TransactItems: []dynamodbtypes.TransactWriteItem{
						{Put: &dynamodbtypes.Put{TableName: aws.String(fuzzTable), Item: numTextItem("2.0")}},
					},
				})
				require.NoError(t, err)

				return []string{numTextGet(ctx, t, client, "1"), numTextGet(ctx, t, client, "2")}
			},
		},
		{
			name: "UpdateItemLeavesOtherAttributes",
			fn: func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				ctx := context.Background()
				fuzzSetupFor(ctx, t, client, fuzzSchemaN, numTextItem("1.0"))

				_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName:                 aws.String(fuzzTable),
					Key:                       numTextKey("1"),
					UpdateExpression:          aws.String("SET extra = :v"),
					ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": fzN("3")},
				})
				require.NoError(t, err)

				return numTextGet(ctx, t, client, "1")
			},
		},
		{
			name: "UpdateItemCreatesItem",
			fn: func(t *testing.T, client *dynamodb.Client) any {
				t.Helper()
				ctx := context.Background()
				fuzzSetupFor(ctx, t, client, fuzzSchemaN)

				out, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
					TableName:                 aws.String(fuzzTable),
					Key:                       numTextKey("2.0"),
					UpdateExpression:          aws.String("SET extra = :v"),
					ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": fzN("3")},
					ReturnValues:              dynamodbtypes.ReturnValueAllNew,
				})
				require.NoError(t, err)

				return []string{numTextRender(out.Attributes), numTextGet(ctx, t, client, "2")}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, tt.fn)
		})
	}
}
