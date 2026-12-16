package server

import (
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// DynamoDB rejects an expression that weighs over 1 MiB: its text, plus the attribute names and the
// values it names, each time it names them, with no placeholder keys (#468). Every operation that
// takes expressions answers it, on both front ends, with the label of its expression.
func TestBothFrontEndsRejectExpressionsOver1MiBOfEveryOperationWithAbsoluteValues(t *testing.T) {
	const (
		limit = 1024 * 1024
		size  = ": Expression size has exceeded the maximum allowed size;"
	)

	items := aws.String("items")
	key := map[string]ddbtypes.AttributeValue{"id": avS("001")}
	value := func(n int) map[string]ddbtypes.AttributeValue {
		return map[string]ddbtypes.AttributeValue{":v": avS(strings.Repeat("x", n))}
	}

	// 17 names of about 65535 bytes, which no path overlaps, for the projections
	names := map[string]string{}
	list := make([]string, 0, 17)

	for i := range 17 {
		k := "#a" + string(rune('a'+i))
		names[k] = strings.Repeat(string(rune('a'+i)), 65535)
		list = append(list, k)
	}

	projection := aws.String(strings.Join(list, ","))
	transact := func(f dfFront, item ddbtypes.TransactWriteItem) error {
		_, err := f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{item}})

		return err
	}

	// each runs with a value of n bytes named by its expression, or with the 17 names
	ops := []struct {
		name  string
		label string
		// atLimit is the size of the value that weighs the limit, -1 for the operations whose expression names no value
		atLimit int
		call    func(f dfFront, n int) error
	}{
		{"PutItem", "ConditionExpression", limit - 6, func(f dfFront, n int) error {
			_, err := f.PutItem(bg, &dynamodb.PutItemInput{TableName: items, Item: key, ConditionExpression: aws.String("a = :v"), ExpressionAttributeValues: value(n)})
			return err
		}},
		{"UpdateItem", "UpdateExpression", limit - 10, func(f dfFront, n int) error {
			_, err := f.UpdateItem(bg, &dynamodb.UpdateItemInput{TableName: items, Key: key, UpdateExpression: aws.String("SET b = :v"), ExpressionAttributeValues: value(n)})
			return err
		}},
		{"DeleteItem", "ConditionExpression", limit - 6, func(f dfFront, n int) error {
			_, err := f.DeleteItem(bg, &dynamodb.DeleteItemInput{TableName: items, Key: key, ConditionExpression: aws.String("a = :v"), ExpressionAttributeValues: value(n)})
			return err
		}},
		{"Query", "FilterExpression", limit - 6, func(f dfFront, n int) error {
			v := value(n)
			v[":id"] = avS("001")
			_, err := f.Query(bg, &dynamodb.QueryInput{TableName: items, KeyConditionExpression: aws.String("id = :id"), FilterExpression: aws.String("a = :v"), ExpressionAttributeValues: v})

			return err
		}},
		{"Scan", "FilterExpression", limit - 6, func(f dfFront, n int) error {
			_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: items, FilterExpression: aws.String("a = :v"), ExpressionAttributeValues: value(n)})
			return err
		}},
		{"TransactWriteItems Put", "ConditionExpression", limit - 6, func(f dfFront, n int) error {
			return transact(f, ddbtypes.TransactWriteItem{Put: &ddbtypes.Put{TableName: items, Item: key, ConditionExpression: aws.String("a = :v"), ExpressionAttributeValues: value(n)}})
		}},
		{"TransactWriteItems Update", "UpdateExpression", limit - 10, func(f dfFront, n int) error {
			return transact(f, ddbtypes.TransactWriteItem{Update: &ddbtypes.Update{TableName: items, Key: key, UpdateExpression: aws.String("SET b = :v"), ExpressionAttributeValues: value(n)}})
		}},
		{"TransactWriteItems Delete", "ConditionExpression", limit - 6, func(f dfFront, n int) error {
			return transact(f, ddbtypes.TransactWriteItem{Delete: &ddbtypes.Delete{TableName: items, Key: key, ConditionExpression: aws.String("a = :v"), ExpressionAttributeValues: value(n)}})
		}},
		{"TransactWriteItems ConditionCheck", "ConditionExpression", limit - 6, func(f dfFront, n int) error {
			return transact(f, ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{TableName: items, Key: key, ConditionExpression: aws.String("a = :v"), ExpressionAttributeValues: value(n)}})
		}},
		{"GetItem", "ProjectionExpression", -1, func(f dfFront, _ int) error {
			_, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: items, Key: key, ProjectionExpression: projection, ExpressionAttributeNames: names})
			return err
		}},
		{"BatchGetItem", "ProjectionExpression", -1, func(f dfFront, _ int) error {
			_, err := f.BatchGetItem(bg, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{"items": {
				Keys: []map[string]ddbtypes.AttributeValue{key}, ProjectionExpression: projection, ExpressionAttributeNames: names,
			}}})

			return err
		}},
		{"TransactGetItems", "ProjectionExpression", -1, func(f dfFront, _ int) error {
			_, err := f.TransactGetItems(bg, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{{Get: &ddbtypes.Get{
				TableName: items, Key: key, ProjectionExpression: projection, ExpressionAttributeNames: names,
			}}}})

			return err
		}},
	}

	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			for _, op := range ops {
				t.Run(op.name, func(t *testing.T) {
					f := build()
					seedItems(t, f)

					if op.atLimit < 0 {
						requireAPIErrorStarting(t, op.call(f, 0), "ValidationException", "Invalid "+op.label+size)

						return
					}

					// one byte over the limit is rejected, the limit is not (and gets another answer)
					requireAPIErrorStarting(t, op.call(f, op.atLimit+1), "ValidationException", "Invalid "+op.label+size)

					if err := op.call(f, op.atLimit); err != nil && strings.Contains(err.Error(), "Expression size has exceeded") {
						t.Fatalf("a request that weighs the limit was rejected: %v", err)
					}
				})
			}
		})
	}
}
