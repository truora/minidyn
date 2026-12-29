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

// An expression sent as "" is present but empty (#336): DynamoDB Local answers
// `Invalid <X>: The expression can not be empty;` for it, where an expression that is not sent is
// no expression. A whitespace-only one is a syntax error. Every operation that takes an
// expression is sent each text, alone, on an empty table and on one that holds the item.
// ExpressionAttributeNames and ExpressionAttributeValues sent as empty maps are probed for every
// operation as well.

type emptyExpressionCase struct {
	name string
	send func(ctx context.Context, client *dynamodb.Client, text string) error
}

func emptyExpressionCases() []emptyExpressionCase {
	table, key := fuzzTable, fuzzKey("a", "1")
	opt := func(s string) *string { return &s }
	values := func() map[string]dynamodbtypes.AttributeValue {
		return map[string]dynamodbtypes.AttributeValue{":p": fzS("a")}
	}
	transactWrite := func(ctx context.Context, client *dynamodb.Client, item dynamodbtypes.TransactWriteItem) error {
		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{item}})

		return err
	}
	transactGet := func(ctx context.Context, client *dynamodb.Client, get *dynamodbtypes.Get) error {
		_, err := client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{{Get: get}}})

		return err
	}
	batchGet := func(ctx context.Context, client *dynamodb.Client, text string) error {
		_, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
			table: {Keys: []map[string]dynamodbtypes.AttributeValue{key}, ProjectionExpression: opt(text)},
		}})

		return err
	}

	return []emptyExpressionCase{
		{"GetItemProjection", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: key, ProjectionExpression: opt(text)})

			return err
		}},
		{"BatchGetItemProjection", batchGet},
		{"TransactGetProjection", func(ctx context.Context, c *dynamodb.Client, text string) error {
			return transactGet(ctx, c, &dynamodbtypes.Get{TableName: &table, Key: key, ProjectionExpression: opt(text)})
		}},
		{"PutItemCondition", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: key, ConditionExpression: opt(text)})

			return err
		}},
		{"DeleteItemCondition", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: &table, Key: key, ConditionExpression: opt(text)})

			return err
		}},
		{"UpdateItemUpdate", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: key, UpdateExpression: opt(text)})

			return err
		}},
		{"UpdateItemCondition", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: key, UpdateExpression: opt("REMOVE zz"), ConditionExpression: opt(text)})

			return err
		}},
		{"UpdateItemUpdateAndCondition", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: key, UpdateExpression: opt(text), ConditionExpression: opt(text)})

			return err
		}},
		{"UpdateItemEmptyUpdateValidCondition", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: key, UpdateExpression: opt(text), ConditionExpression: opt("attribute_exists(pk)")})

			return err
		}},
		{"QueryKeyCondition", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{TableName: &table, KeyConditionExpression: opt(text), ExpressionAttributeValues: values()})

			return err
		}},
		{"QueryKeyConditionNoValues", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{TableName: &table, KeyConditionExpression: opt(text)})

			return err
		}},
		{"QueryFilter", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{TableName: &table, KeyConditionExpression: opt("pk = :p"), FilterExpression: opt(text), ExpressionAttributeValues: values()})

			return err
		}},
		{"QueryProjection", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{TableName: &table, KeyConditionExpression: opt("pk = :p"), ProjectionExpression: opt(text), ExpressionAttributeValues: values()})

			return err
		}},
		{"QueryFilterAndProjection", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: opt("pk = :p"), FilterExpression: opt(text), ProjectionExpression: opt(text),
				ExpressionAttributeValues: values(),
			})

			return err
		}},
		{"QueryIndexKeyCondition", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{TableName: &table, IndexName: opt(fuzzGSI), KeyConditionExpression: opt(text), ExpressionAttributeValues: values()})

			return err
		}},
		{"ScanFilter", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: &table, FilterExpression: opt(text)})

			return err
		}},
		{"ScanProjection", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: &table, ProjectionExpression: opt(text)})

			return err
		}},
		{"ScanFilterAndProjection", func(ctx context.Context, c *dynamodb.Client, text string) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: &table, FilterExpression: opt(text), ProjectionExpression: opt(text)})

			return err
		}},
		{"TransactPutCondition", func(ctx context.Context, c *dynamodb.Client, text string) error {
			return transactWrite(ctx, c, dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: &table, Item: key, ConditionExpression: opt(text)}})
		}},
		{"TransactDeleteCondition", func(ctx context.Context, c *dynamodb.Client, text string) error {
			return transactWrite(ctx, c, dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: &table, Key: key, ConditionExpression: opt(text)}})
		}},
		{"TransactUpdateUpdate", func(ctx context.Context, c *dynamodb.Client, text string) error {
			return transactWrite(ctx, c, dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{TableName: &table, Key: key, UpdateExpression: opt(text)}})
		}},
		{"TransactUpdateCondition", func(ctx context.Context, c *dynamodb.Client, text string) error {
			return transactWrite(ctx, c, dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
				TableName: &table, Key: key, UpdateExpression: opt("REMOVE zz"), ConditionExpression: opt(text),
			}})
		}},
		{"TransactConditionCheck", func(ctx context.Context, c *dynamodb.Client, text string) error {
			return transactWrite(ctx, c, dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{TableName: &table, Key: key, ConditionExpression: opt(text)}})
		}},
		{"TransactConditionCheckNoExpression", func(ctx context.Context, c *dynamodb.Client, text string) error {
			return transactWrite(ctx, c, dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{TableName: &table, Key: key}})
		}},
	}
}

// emptyExpressionRun sends every text to each case, on an empty table and on one that holds the
// item, and lists what each answered.
func emptyExpressionRun(cases []emptyExpressionCase, texts []string) func(t *testing.T, client *dynamodb.Client) string {
	return func(t *testing.T, client *dynamodb.Client) string {
		t.Helper()
		ctx := context.Background()

		var out strings.Builder

		for _, withItem := range []bool{false, true} {
			var items []map[string]dynamodbtypes.AttributeValue

			if withItem {
				items = append(items, fuzzKey("a", "1"))
			}

			fuzzSetup(ctx, t, client, items...)

			for _, c := range cases {
				for _, text := range texts {
					fmt.Fprintf(&out, "%s %s %q: %s\n", c.name, itemSuffix(withItem), text, fuzzErrString(c.send(ctx, client, text)))
				}
			}

			dropFuzzTable(ctx, t, client)
		}

		return out.String()
	}
}

// TestE2E_BlankExpressions: whitespace is a syntax error, never an absent expression.
func TestE2E_BlankExpressions(t *testing.T) {
	RunE2E(t, emptyExpressionRun(emptyExpressionCases(), []string{" ", "   ", "\t", "\n"}))
}

// TestE2E_EmptyStringExpressions: "" is present but empty (#336).
func TestE2E_EmptyStringExpressions(t *testing.T) {
	RunE2E(t, emptyExpressionRun(emptyExpressionCases(), []string{""}))
}

// emptyMapCases send an empty ExpressionAttributeNames map (or values map), with and without an
// expression, to each operation. Local rejects an empty names map ahead of the other checks.
func emptyMapCases() []emptyExpressionCase {
	table, key := fuzzTable, fuzzKey("a", "1")
	opt := func(s string) *string { return &s }
	names := map[string]string{}
	vals := map[string]dynamodbtypes.AttributeValue{}

	tw := func(ctx context.Context, c *dynamodb.Client, item dynamodbtypes.TransactWriteItem) error {
		_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{item}})

		return err
	}

	return []emptyExpressionCase{
		{"GetItemNames", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: key, ProjectionExpression: opt("pk"), ExpressionAttributeNames: names})

			return err
		}},
		{"GetItemNamesNoExpressionAccepted", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: key, ExpressionAttributeNames: names})

			return err
		}},
		{"BatchGetNamesAccepted", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				table: {Keys: []map[string]dynamodbtypes.AttributeValue{key}, ExpressionAttributeNames: names},
			}})

			return err
		}},
		{"TransactGetNamesAccepted", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{{
				Get: &dynamodbtypes.Get{TableName: &table, Key: key, ExpressionAttributeNames: names},
			}}})

			return err
		}},
		{"PutItemNamesAccepted", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: key, ExpressionAttributeNames: names})

			return err
		}},
		{"PutItemNamesAndCondition", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: key, ConditionExpression: opt("attribute_not_exists(pk)"), ExpressionAttributeNames: names})

			return err
		}},
		{"PutItemValuesAccepted", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: key, ExpressionAttributeValues: vals})

			return err
		}},
		{"DeleteItemNamesAccepted", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: &table, Key: key, ExpressionAttributeNames: names})

			return err
		}},
		{"UpdateItemNames", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: key, UpdateExpression: opt("REMOVE zz"), ExpressionAttributeNames: names})

			return err
		}},
		{"UpdateItemValues", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: key, UpdateExpression: opt("REMOVE zz"), ExpressionAttributeValues: vals})

			return err
		}},
		{"QueryNames", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: opt("pk = :p"), ExpressionAttributeNames: names,
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":p": fzS("a")},
			})

			return err
		}},
		{"QueryValues", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{TableName: &table, KeyConditionExpression: opt("pk = a"), ExpressionAttributeValues: vals})

			return err
		}},
		{"ScanNamesAccepted", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: &table, ExpressionAttributeNames: names})

			return err
		}},
		{"ScanValuesAccepted", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: &table, ExpressionAttributeValues: vals})

			return err
		}},
		{"TransactPutNamesAccepted", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			return tw(ctx, c, dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: &table, Item: key, ExpressionAttributeNames: names}})
		}},
		{"TransactDeleteNamesAccepted", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			return tw(ctx, c, dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: &table, Key: key, ExpressionAttributeNames: names}})
		}},
		{"TransactUpdateNames", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			return tw(ctx, c, dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{TableName: &table, Key: key, UpdateExpression: opt("REMOVE zz"), ExpressionAttributeNames: names}})
		}},
		{"TransactConditionCheckNames", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			return tw(ctx, c, dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName: &table, Key: key, ConditionExpression: opt("attribute_exists(pk)"), ExpressionAttributeNames: names,
			}})
		}},
		{"TransactConditionCheckNamesBadCondition", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			return tw(ctx, c, dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName: &table, Key: key, ConditionExpression: opt("= ="), ExpressionAttributeNames: names,
			}})
		}},
		{"TransactConditionCheckValues", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			return tw(ctx, c, dynamodbtypes.TransactWriteItem{ConditionCheck: &dynamodbtypes.ConditionCheck{
				TableName: &table, Key: key, ConditionExpression: opt("attribute_exists(pk)"), ExpressionAttributeValues: vals,
			}})
		}},
	}
}

// The empty names or values map is rejected when an expression is sent with it, and is
// accepted when no expression is sent.
func TestE2E_EmptyExpressionAttributeMaps(t *testing.T) {
	var accepted, rejected []emptyExpressionCase

	for _, c := range emptyMapCases() {
		if strings.HasSuffix(c.name, "Accepted") {
			accepted = append(accepted, c)
		} else {
			rejected = append(rejected, c)
		}
	}

	t.Run("WithoutExpression", func(t *testing.T) { RunE2E(t, emptyExpressionRun(accepted, []string{""})) })
	t.Run("WithExpression", func(t *testing.T) { RunE2E(t, emptyExpressionRun(rejected, []string{""})) })
}

// emptyExpressionOrder are requests with an empty expression and another problem: the check that
// comes first in Local is the one to match.
func emptyExpressionOrder() []emptyExpressionCase {
	table, key := fuzzTable, fuzzKey("a", "1")
	opt := func(s string) *string { return &s }
	bad := fuzzKey("a", "1")
	delete(bad, "sk")
	unusedNames := map[string]string{"#u": "x"}
	unusedValues := map[string]dynamodbtypes.AttributeValue{":u": fzS("x")}
	emptyNames := map[string]string{}
	tw := func(ctx context.Context, c *dynamodb.Client, items ...dynamodbtypes.TransactWriteItem) error {
		_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})

		return err
	}

	return []emptyExpressionCase{
		{"GetItemProjectionAndUnusedName", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: key, ProjectionExpression: opt(""), ExpressionAttributeNames: unusedNames})

			return err
		}},
		{"GetItemProjectionAndEmptyNames", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: key, ProjectionExpression: opt(""), ExpressionAttributeNames: emptyNames})

			return err
		}},
		{"GetItemProjectionAndBadKey", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: bad, ProjectionExpression: opt("")})

			return err
		}},
		{"PutItemConditionAndBadItem", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: bad, ConditionExpression: opt("")})

			return err
		}},
		{"PutItemConditionAndUnusedValue", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: key, ConditionExpression: opt(""), ExpressionAttributeValues: unusedValues})

			return err
		}},
		{"PutItemConditionAndUnusedName", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: key, ConditionExpression: opt(""), ExpressionAttributeNames: unusedNames})

			return err
		}},
		{"UpdateItemEmptyUpdateAndBadConditionSyntax", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: key, UpdateExpression: opt(""), ConditionExpression: opt("= =")})

			return err
		}},
		{"UpdateItemBadUpdateSyntaxAndEmptyCondition", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: key, UpdateExpression: opt("SET ="), ConditionExpression: opt("")})

			return err
		}},
		{"UpdateItemEmptyUpdateAndBadKey", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: bad, UpdateExpression: opt("")})

			return err
		}},
		{"QueryEmptyFilterAndBadKeyConditionSyntax", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{TableName: &table, KeyConditionExpression: opt("= ="), FilterExpression: opt("")})

			return err
		}},
		{"QueryEmptyKeyConditionAndBadFilterSyntax", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{TableName: &table, KeyConditionExpression: opt(""), FilterExpression: opt("= =")})

			return err
		}},
		{"QueryEmptyProjectionAndBadFilterSyntax", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: opt("pk = :p"), FilterExpression: opt("= ="), ProjectionExpression: opt(""),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":p": fzS("a")},
			})

			return err
		}},
		{"QueryEmptyFilterAndSelectCount", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: opt("pk = :p"), FilterExpression: opt(""), Select: dynamodbtypes.SelectCount,
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":p": fzS("a")},
			})

			return err
		}},
		{"QueryEmptyProjectionAndSelectCount", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: opt("pk = :p"), ProjectionExpression: opt(""), Select: dynamodbtypes.SelectCount,
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":p": fzS("a")},
			})

			return err
		}},
		{"ScanEmptyProjectionAndSelectAllProjected", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: &table, ProjectionExpression: opt(""), Select: dynamodbtypes.SelectAllAttributes})

			return err
		}},
		{"ScanEmptyProjectionAndSelectSpecific", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: &table, ProjectionExpression: opt(""), Select: dynamodbtypes.SelectSpecificAttributes})

			return err
		}},
		{"ScanEmptyFilterAndBadSegment", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: &table, FilterExpression: opt(""), Segment: aws.Int32(5), TotalSegments: aws.Int32(2)})

			return err
		}},
		{"BatchGetEmptyProjection", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				table: {Keys: []map[string]dynamodbtypes.AttributeValue{key}, ProjectionExpression: opt("")},
			}})

			return err
		}},
		// What Local checks before the syntax stage of a Query or Scan (#242): the placeholder keys,
		// the numbers, ConsistentRead on a GSI; ReturnValues and the limits of an UpdateItem; and
		// the table itself.
		{"QueryEmptyKeyConditionAndBadPlaceholderKey", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{TableName: &table, KeyConditionExpression: opt(""), ExpressionAttributeNames: map[string]string{"bad": "x"}})

			return err
		}},
		{"QueryEmptyKeyConditionAndBadNumber", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{
				TableName: &table, KeyConditionExpression: opt(""),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":n": fzN("abc")},
			})

			return err
		}},
		{"ScanEmptyFilterAndConsistentGSI", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Scan(ctx, &dynamodb.ScanInput{TableName: &table, IndexName: opt(fuzzGSI), ConsistentRead: aws.Bool(true), FilterExpression: opt("")})

			return err
		}},
		{"UpdateItemEmptyUpdateAndBadReturnValues", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: key, UpdateExpression: opt(""), ReturnValues: dynamodbtypes.ReturnValue("BAD")})

			return err
		}},
		{"UpdateItemEmptyUpdateAndBigValues", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: &table, Key: key, UpdateExpression: opt(""),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":big": fzS(strings.Repeat("x", 2200000))},
			})

			return err
		}},
		{"GetItemEmptyProjectionMissingTable", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: opt("missing-table"), Key: key, ProjectionExpression: opt("")})

			return err
		}},
		{"PutItemEmptyConditionMissingTable", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: opt("missing-table"), Item: key, ConditionExpression: opt("")})

			return err
		}},
		{"QueryEmptyKeyConditionMissingTable", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.Query(ctx, &dynamodb.QueryInput{TableName: opt("missing-table"), KeyConditionExpression: opt("")})

			return err
		}},
		{"BatchGetEmptyProjectionAndBadKey", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				table: {Keys: []map[string]dynamodbtypes.AttributeValue{bad}, ProjectionExpression: opt("")},
			}})

			return err
		}},
		{"TransactSecondItemEmptyCondition", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			return tw(ctx, c,
				dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: &table, Item: key, ConditionExpression: opt("= =")}},
				dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: &table, Key: fuzzKey("b", "1"), ConditionExpression: opt("")}},
			)
		}},
		{"TransactFirstItemEmptyConditionSecondSyntax", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			return tw(ctx, c,
				dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: &table, Item: key, ConditionExpression: opt("")}},
				dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: &table, Key: fuzzKey("b", "1"), ConditionExpression: opt("= =")}},
			)
		}},
		{"TransactEmptyConditionAndDuplicateTarget", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			return tw(ctx, c,
				dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: &table, Item: key, ConditionExpression: opt("")}},
				dynamodbtypes.TransactWriteItem{Delete: &dynamodbtypes.Delete{TableName: &table, Key: key}},
			)
		}},
		{"TransactGetEmptyProjectionAndEmptyNames", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []dynamodbtypes.TransactGetItem{{
				Get: &dynamodbtypes.Get{TableName: &table, Key: key, ProjectionExpression: opt(""), ExpressionAttributeNames: emptyNames},
			}}})

			return err
		}},
		{"TransactUpdateEmptyUpdateAndEmptyValues", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			return tw(ctx, c, dynamodbtypes.TransactWriteItem{Update: &dynamodbtypes.Update{
				TableName: &table, Key: key, UpdateExpression: opt(""), ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{},
			}})
		}},
		{"PutItemConditionAndBadPlaceholderKey", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: key, ConditionExpression: opt(""), ExpressionAttributeNames: map[string]string{"bad": "x"}})

			return err
		}},
		{"GetItemProjectionAndBadPlaceholderKey", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: key, ProjectionExpression: opt(""), ExpressionAttributeNames: map[string]string{"bad": "x"}})

			return err
		}},
		{"UpdateItemEmptyUpdateAndBadPlaceholderKey", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			_, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: &table, Key: key, UpdateExpression: opt(""), ExpressionAttributeNames: map[string]string{"bad": "x"}})

			return err
		}},
		{"TransactPutEmptyConditionAndUnusedName", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			return tw(ctx, c, dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
				TableName: &table, Item: key, ConditionExpression: opt(""), ExpressionAttributeNames: unusedNames,
			}})
		}},
		{"TransactPutEmptyConditionAndBadPlaceholderKey", func(ctx context.Context, c *dynamodb.Client, _ string) error {
			return tw(ctx, c, dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
				TableName: &table, Item: key, ConditionExpression: opt(""), ExpressionAttributeNames: map[string]string{"bad": "x"},
			}})
		}},
	}
}

// emptyAfterKeyOrSyntax are the cases where Local reads an empty expression as part of the
// syntax stage: after the key or the item of the request is checked, after the table lookup of a
// GetItem and a PutItem, after the placeholder keys, the numbers, ConsistentRead on a GSI,
// ReturnValues and the size limits of a request, and after the syntax of the expressions parsed
// before it (an UpdateExpression before the condition, a filter before a key condition and a
// projection, the items of a transaction in order). The core reads "" at that step, from the
// request's EmptyExpressions (#336).
var emptyAfterKeyOrSyntax = map[string]bool{
	"QueryEmptyKeyConditionAndBadPlaceholderKey": true,
	"QueryEmptyKeyConditionAndBadNumber":         true,
	"ScanEmptyFilterAndConsistentGSI":            true,
	"UpdateItemEmptyUpdateAndBadReturnValues":    true,
	"UpdateItemEmptyUpdateAndBigValues":          true,
	"GetItemEmptyProjectionMissingTable":         true,
	"PutItemEmptyConditionMissingTable":          true,
	"PutItemConditionAndBadItem":                 true,
	"UpdateItemBadUpdateSyntaxAndEmptyCondition": true,
	"UpdateItemEmptyUpdateAndBadKey":             true,
	"QueryEmptyKeyConditionAndBadFilterSyntax":   true,
	"QueryEmptyProjectionAndBadFilterSyntax":     true,
	"BatchGetEmptyProjectionAndBadKey":           true,
	"TransactSecondItemEmptyCondition":           true,

	"PutItemConditionAndBadPlaceholderKey":          true,
	"GetItemProjectionAndBadPlaceholderKey":         true,
	"UpdateItemEmptyUpdateAndBadPlaceholderKey":     true,
	"TransactPutEmptyConditionAndBadPlaceholderKey": true,
}

func emptyOrderCases(afterKeyOrSyntax bool) []emptyExpressionCase {
	var cases []emptyExpressionCase

	for _, c := range emptyExpressionOrder() {
		if emptyAfterKeyOrSyntax[c.name] == afterKeyOrSyntax {
			cases = append(cases, c)
		}
	}

	return cases
}

// The "" of a request is reported ahead of unused names and values, the Select rules, the
// segment and a duplicate target, and after the empty maps. The legacy parameters are in
// TestE2E_LegacyParametersWithEmptyExpression.
func TestE2E_EmptyExpressionOrder(t *testing.T) {
	RunE2E(t, emptyExpressionRun(emptyOrderCases(false), []string{""}))
}

// Local reads "" at the syntax step of the expression, so the checks that come before it win.
func TestE2E_EmptyExpressionAfterKeyOrSyntax(t *testing.T) {
	RunE2E(t, recordedTexts(emptyExpressionRun(emptyOrderCases(true), []string{""})))
}

// dropFuzzTable deletes the fuzz table, so the next state starts clean.
func dropFuzzTable(ctx context.Context, t *testing.T, client *dynamodb.Client) {
	t.Helper()

	_, err := client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(fuzzTable)})
	require.NoError(t, err)
}
