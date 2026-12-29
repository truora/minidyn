package e2e

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// answer is what a call answered, in a form both engines compare: "OK" or the normalized error.
func answer(err error) string {
	if err == nil {
		return "OK"
	}

	return normalizeSDKErrorString(err.Error())
}

func tableNameItemKey() map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "a"}}
}

// tableNameCreate is a CreateTable request of a table with only a hash key.
func tableNameCreate(name *string) *dynamodb.CreateTableInput {
	return &dynamodb.CreateTableInput{
		TableName:            name,
		BillingMode:          dynamodbtypes.BillingModePayPerRequest,
		KeySchema:            []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: dynamodbtypes.KeyTypeHash}},
		AttributeDefinitions: []dynamodbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: dynamodbtypes.ScalarAttributeTypeS}},
	}
}

// tableNameOperations calls every operation that takes the name of a table with it, on a database
// with no table, and answers what each one said. CreateTable goes last, so a name that is fine
// creates its table after the others looked for it.
func tableNameOperations(ctx context.Context, client *dynamodb.Client, name string) map[string]string {
	table, key := aws.String(name), tableNameItemKey()
	results := map[string]string{}

	_, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: table}, skipClientValidation)
	results["DescribeTable"] = answer(err)

	_, err = client.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: table}, skipClientValidation)
	results["DeleteTable"] = answer(err)

	_, err = client.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: table, DeletionProtectionEnabled: aws.Bool(true)}, skipClientValidation)
	results["UpdateTable"] = answer(err)

	_, err = client.ListTables(ctx, &dynamodb.ListTablesInput{ExclusiveStartTableName: table})
	results["ListTables"] = answer(err)

	_, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: table, Item: key}, skipClientValidation)
	results["PutItem"] = answer(err)

	_, err = client.GetItem(ctx, &dynamodb.GetItemInput{TableName: table, Key: key}, skipClientValidation)
	results["GetItem"] = answer(err)

	_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: table, Key: key}, skipClientValidation)
	results["DeleteItem"] = answer(err)

	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: table, Key: key}, skipClientValidation)
	results["UpdateItem"] = answer(err)

	_, err = client.Query(ctx, &dynamodb.QueryInput{
		TableName:                 table,
		KeyConditionExpression:    aws.String("id = :a"),
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":a": &dynamodbtypes.AttributeValueMemberS{Value: "a"}},
	}, skipClientValidation)
	results["Query"] = answer(err)

	_, err = client.Scan(ctx, &dynamodb.ScanInput{TableName: table}, skipClientValidation)
	results["Scan"] = answer(err)

	_, err = client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
		RequestItems: map[string]dynamodbtypes.KeysAndAttributes{name: {Keys: []map[string]dynamodbtypes.AttributeValue{key}}},
	}, skipClientValidation)
	results["BatchGetItem"] = answer(err)

	_, err = client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
		RequestItems: map[string][]dynamodbtypes.WriteRequest{name: {{PutRequest: &dynamodbtypes.PutRequest{Item: key}}}},
	}, skipClientValidation)
	results["BatchWriteItem"] = answer(err)

	_, err = client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []dynamodbtypes.TransactWriteItem{{Put: &dynamodbtypes.Put{TableName: table, Item: key}}},
	}, skipClientValidation)
	results["TransactWriteItems"] = answer(err)

	_, err = client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{
		TransactItems: []dynamodbtypes.TransactGetItem{{Get: &dynamodbtypes.Get{TableName: table, Key: key}}},
	}, skipClientValidation)
	results["TransactGetItems"] = answer(err)

	_, err = client.CreateTable(ctx, tableNameCreate(table), skipClientValidation)
	results["CreateTable"] = answer(err)

	return results
}

// TestE2E_TableNameValidation pins the format of a table name (#356, #342): 3 to 255 characters
// among a-z, A-Z, 0-9, '_', '-' and '.', checked in CreateTable, in ListTables (the start name)
// and in every operation that takes a table but TransactGetItems, which answers a missing table.
func TestE2E_TableNameValidation(t *testing.T) {
	names := map[string]string{
		"OneCharacter":      "x",
		"TwoCharacters":     "ab",
		"Space":             "a b",
		"Slash":             "a/b",
		"Colon":             "a:b",
		"Hash":              "ab#",
		"Accent":            "nén",
		"Empty":             "",
		"TooLong":           strings.Repeat("a", 256),
		"ThreeCharacters":   "abc",
		"Punctuation":       "a-_.",
		"LongestAllowed":    strings.Repeat("a", 255),
		"UpperAndDigits":    "A_b-c.9",
		"OnlyDots":          "...",
		"NotAnARN":          "arnx",
		"ARNLookingInvalid": "ARN:aws:dynamodb:us-east-1:123456789012:table/orders",
	}

	for label, name := range names {
		t.Run(label, func(t *testing.T) {
			RunE2E(t, func(t *testing.T, client *dynamodb.Client) map[string]string {
				t.Helper()

				return tableNameOperations(context.Background(), client, name)
			})
		})
	}
}

// TestE2E_TableARNNames pins that a table ARN is no table name for CreateTable and ListTables,
// and that every other operation takes it for the table it names, which here does not exist
// (the lookup of a table by ARN is #348).
func TestE2E_TableARNNames(t *testing.T) {
	RunE2E(t, func(t *testing.T, client *dynamodb.Client) map[string]string {
		t.Helper()

		return tableNameOperations(context.Background(), client, "arn:aws:dynamodb:us-east-1:123456789012:table/orders")
	})
}

// TestE2E_TableNameValidationOrder pins where the name of the table is checked.
func TestE2E_TableNameValidationOrder(t *testing.T) {
	key := tableNameItemKey()
	put := func(name string) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: aws.String(name), Item: key}}
	}
	writes := func(names ...string) map[string][]dynamodbtypes.WriteRequest {
		out := map[string][]dynamodbtypes.WriteRequest{}
		for _, name := range names {
			out[name] = []dynamodbtypes.WriteRequest{{PutRequest: &dynamodbtypes.PutRequest{Item: key}}}
		}

		return out
	}
	reads := func(names ...string) map[string]dynamodbtypes.KeysAndAttributes {
		out := map[string]dynamodbtypes.KeysAndAttributes{}
		for _, name := range names {
			out[name] = dynamodbtypes.KeysAndAttributes{Keys: []map[string]dynamodbtypes.AttributeValue{key}}
		}

		return out
	}

	tests := []struct {
		name string
		fn   func(ctx context.Context, client *dynamodb.Client) error
	}{
		{"CreateTableBeforeKeySchema", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{TableName: aws.String("x")}, skipClientValidation)

			return err
		}},
		{"CreateTableBeforeAttributeDefinitions", func(ctx context.Context, client *dynamodb.Client) error {
			in := tableNameCreate(aws.String("x"))
			in.AttributeDefinitions = nil
			_, err := client.CreateTable(ctx, in, skipClientValidation)

			return err
		}},
		{"CreateTableBeforeIndexes", func(ctx context.Context, client *dynamodb.Client) error {
			in := tableNameCreate(aws.String("x"))
			in.GlobalSecondaryIndexes = []dynamodbtypes.GlobalSecondaryIndex{{IndexName: aws.String("a")}}
			_, err := client.CreateTable(ctx, in, skipClientValidation)

			return err
		}},
		{"UpdateTableBeforeNothingToUpdate", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: aws.String("x")}, skipClientValidation)

			return err
		}},
		{"PutItemBeforeItem", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("x"), Item: map[string]dynamodbtypes.AttributeValue{}}, skipClientValidation)

			return err
		}},
		{"PutItemBeforeNumbers", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: aws.String("x"),
				Item:      map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberN{Value: "abc"}},
			}, skipClientValidation)

			return err
		}},
		{"GetItemBeforeUnusedNames", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.GetItem(ctx, &dynamodb.GetItemInput{
				TableName: aws.String("x"), Key: key, ExpressionAttributeNames: map[string]string{"#a": "b"},
			}, skipClientValidation)

			return err
		}},
		{"GetItemBeforeExpression", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.GetItem(ctx, &dynamodb.GetItemInput{
				TableName: aws.String("x"), Key: key, ProjectionExpression: aws.String("("),
			}, skipClientValidation)

			return err
		}},
		{"UpdateItemBeforeExpression", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String("x"), Key: key, UpdateExpression: aws.String("("),
			}, skipClientValidation)

			return err
		}},
		{"QueryBeforeLimit", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.Query(ctx, &dynamodb.QueryInput{TableName: aws.String("x"), Limit: aws.Int32(0)}, skipClientValidation)

			return err
		}},
		{"ScanBeforeLimit", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("x"), Limit: aws.Int32(0)}, skipClientValidation)

			return err
		}},
		{"ListTablesAfterLimit", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.ListTables(ctx, &dynamodb.ListTablesInput{ExclusiveStartTableName: aws.String("x"), Limit: aws.Int32(0)})

			return err
		}},
		{"BatchGetBeforeMissingTable", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: reads("zzz", "x")}, skipClientValidation)

			return err
		}},
		{"BatchGetAfterNumbers", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: map[string]dynamodbtypes.KeysAndAttributes{
				"x": {Keys: []map[string]dynamodbtypes.AttributeValue{{"id": &dynamodbtypes.AttributeValueMemberN{Value: "abc"}}}},
			}}, skipClientValidation)

			return err
		}},
		{"BatchGetAfterEmptyKeys", func(ctx context.Context, client *dynamodb.Client) error {
			in := &dynamodb.BatchGetItemInput{RequestItems: reads("x")}
			in.RequestItems["zzz"] = dynamodbtypes.KeysAndAttributes{Keys: []map[string]dynamodbtypes.AttributeValue{}}
			_, err := client.BatchGetItem(ctx, in, skipClientValidation)

			return err
		}},
		{"BatchWriteBeforeMissingTable", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: writes("zzz", "x")}, skipClientValidation)

			return err
		}},
		{"BatchWriteBeforeItsRequests", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				"x": {{PutRequest: &dynamodbtypes.PutRequest{Item: map[string]dynamodbtypes.AttributeValue{}}}},
			}}, skipClientValidation)

			return err
		}},
		{"BatchWriteAfterNumbers", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				"x": {{PutRequest: &dynamodbtypes.PutRequest{Item: map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberN{Value: "abc"}}}}},
			}}, skipClientValidation)

			return err
		}},
		{"BatchWriteAfterEmptyList", func(ctx context.Context, client *dynamodb.Client) error {
			in := &dynamodb.BatchWriteItemInput{RequestItems: writes("x")}
			in.RequestItems["zzz"] = []dynamodbtypes.WriteRequest{}
			_, err := client.BatchWriteItem(ctx, in, skipClientValidation)

			return err
		}},
		{"TransactWriteInItemOrderMissingFirst", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				TransactItems: []dynamodbtypes.TransactWriteItem{put("zzz"), put("x")},
			}, skipClientValidation)

			return err
		}},
		{"TransactWriteInItemOrderBadNameFirst", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				TransactItems: []dynamodbtypes.TransactWriteItem{put("x"), put("zzz")},
			}, skipClientValidation)

			return err
		}},
		{"TransactWriteBeforeDuplicateItems", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				TransactItems: []dynamodbtypes.TransactWriteItem{put("x"), put("x")},
			}, skipClientValidation)

			return err
		}},
		{"TransactWriteAfterNumbers", func(ctx context.Context, client *dynamodb.Client) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				TransactItems: []dynamodbtypes.TransactWriteItem{{Put: &dynamodbtypes.Put{
					TableName: aws.String("x"),
					Item:      map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberN{Value: "abc"}},
				}}},
			}, skipClientValidation)

			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			RunE2E(t, recordedTexts(func(t *testing.T, client *dynamodb.Client) string {
				t.Helper()

				err := tt.fn(context.Background(), client)
				require.Error(t, err)

				return answer(err)
			}))
		})
	}
}
