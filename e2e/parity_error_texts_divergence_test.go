package e2e

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

const errorTextsTable = "error-texts"

// TestE2E_ErrorTextsDivergence pins an intentional divergence from DynamoDB Local (#472): the error
// texts recorded on real DynamoDB, where only the text differs. It asserts each engine's own.
func TestE2E_ErrorTextsDivergence(t *testing.T) {
	const (
		detected = "1 validation error detected: "
		wrapper  = "ExpressionAttributeValues contains invalid value: "
		invalid  = "One or more parameter values were invalid: "
		overflow = "Number overflow. Attempting to store a number with magnitude larger than supported range"
		badLocal = "A value provided cannot be converted into a number"
		badReal  = "The parameter cannot be converted to a numeric value: abc"
	)

	ctx := context.Background()
	table := aws.String(errorTextsTable)
	str := func(s string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberS{Value: s} }
	num := func(n string) dynamodbtypes.AttributeValue { return &dynamodbtypes.AttributeValueMemberN{Value: n} }
	key := map[string]dynamodbtypes.AttributeValue{"pk": str("a")}

	put := func(attr string, value dynamodbtypes.AttributeValue) func(*dynamodb.Client) error {
		return func(client *dynamodb.Client) error {
			_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
				TableName: table, Item: map[string]dynamodbtypes.AttributeValue{"pk": str("b"), attr: value},
			})

			return err
		}
	}
	update := func(value dynamodbtypes.AttributeValue) func(*dynamodb.Client) error {
		return func(client *dynamodb.Client) error {
			_, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: table, Key: key, UpdateExpression: aws.String("SET y = :v"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": value},
			})

			return err
		}
	}
	token := func(value string) func(*dynamodb.Client) error {
		return func(client *dynamodb.Client) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				ClientRequestToken: aws.String(value),
				TransactItems: []dynamodbtypes.TransactWriteItem{{Put: &dynamodbtypes.Put{
					TableName: table, Item: map[string]dynamodbtypes.AttributeValue{"pk": str("t")},
				}}},
			})

			return err
		}
	}
	batch := func(value dynamodbtypes.AttributeValue) func(*dynamodb.Client) error {
		return func(client *dynamodb.Client) error {
			_, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
				errorTextsTable: {{PutRequest: &dynamodbtypes.PutRequest{
					Item: map[string]dynamodbtypes.AttributeValue{"pk": str("b"), "n": value},
				}}},
			}})

			return err
		}
	}
	transact := func(value dynamodbtypes.AttributeValue) func(*dynamodb.Client) error {
		return func(client *dynamodb.Client) error {
			_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				TransactItems: []dynamodbtypes.TransactWriteItem{{Put: &dynamodbtypes.Put{
					TableName: table, Item: map[string]dynamodbtypes.AttributeValue{"pk": str("b"), "n": value},
				}}},
			})

			return err
		}
	}
	scan := func(value dynamodbtypes.AttributeValue) func(*dynamodb.Client) error {
		return func(client *dynamodb.Client) error {
			_, err := client.Scan(ctx, &dynamodb.ScanInput{
				TableName: table, FilterExpression: aws.String("n = :v"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": value},
			})

			return err
		}
	}
	cases := []struct {
		name           string
		call           func(*dynamodb.Client) error
		minidyn, local string
	}{
		{"bad number in PutItem", put("n", num("abc")), detected + badReal, badLocal},
		{
			"bad number in UpdateItem", update(num("abc")), detected + badReal,
			wrapper + badLocal + " for key :v",
		},
		{"bad number in BatchWriteItem", batch(num("abc")), badReal, badLocal},
		{"bad number in TransactWriteItems", transact(num("abc")), badReal, badLocal},
		{"bad number in Scan", scan(num("abc")), badReal, wrapper + badLocal + " for key :v"},
		{"overflow in PutItem", put("n", num("1e126")), detected + overflow, overflow},
		{"overflow in UpdateItem", update(num("1e126")), detected + overflow, wrapper + overflow + " for key :v"},
		{"overflow in BatchWriteItem", batch(num("1e126")), overflow, overflow},
		{"overflow in TransactWriteItems", transact(num("1e126")), overflow, overflow},
		{"overflow in Scan", scan(num("1e126")), wrapper + overflow + " for key :v", wrapper + overflow + " for key :v"},
		{"exponent past 32 bits in PutItem", put("n", num("1e2147483648")), badLocal, badLocal},
		{
			"index key of another type", put("g", num("1")),
			invalid + "Type mismatch for Index Key g Expected: S Actual: N IndexName: by-g",
			invalid + "Type mismatch for Index Key",
		},
		{
			"index key over its limit", put("g", str(strings.Repeat("x", 2049))),
			invalid + "Size limit exceeded for Index Key g Actual Size: 2049 bytes Max Size: 2048 bytes IndexName: by-g",
			invalid + "Size limit exceeded",
		},
		{
			"long ClientRequestToken", token(strings.Repeat("x", 37)),
			detected + "Value at 'ClientRequestToken' failed to satisfy constraint: Member must have length less than or equal to 36",
			"Value " + strings.Repeat("x", 37) + " at 'clientRequestToken' failed to satisfy constraint: Member must have length less than or equal to 36",
		},
	}

	run := func(t *testing.T, client *dynamodb.Client, want func(i int) string) {
		t.Helper()
		createErrorTextsTable(ctx, t, client)

		for i, tc := range cases {
			var apiErr smithy.APIError

			err := tc.call(client)
			require.True(t, errors.As(err, &apiErr), "%s: %v", tc.name, err)
			require.Equal(t, "ValidationException", apiErr.ErrorCode(), tc.name)

			got, _, _ := strings.Cut(apiErr.ErrorMessage(), " | ")
			require.Equal(t, want(i), got, tc.name)
		}
	}

	t.Run("minidyn", func(t *testing.T) {
		run(t, newTracedSDKClient(t, setupMinidynEndpoint(t), &traceRecorder{}), func(i int) string { return cases[i].minidyn })
	})

	t.Run("dynamodb-local", func(t *testing.T) {
		run(t, newTracedSDKClient(t, setupDynamoDBLocalEndpoint(t), &traceRecorder{}), func(i int) string { return cases[i].local })
	})
}

// createErrorTextsTable creates a provisioned table with a global index "by-g" on g.
func createErrorTextsTable(ctx context.Context, t *testing.T, client *dynamodb.Client) {
	t.Helper()

	attribute := func(name string) dynamodbtypes.AttributeDefinition {
		return dynamodbtypes.AttributeDefinition{AttributeName: aws.String(name), AttributeType: dynamodbtypes.ScalarAttributeTypeS}
	}
	hash := func(name string) []dynamodbtypes.KeySchemaElement {
		return []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String(name), KeyType: dynamodbtypes.KeyTypeHash}}
	}
	capacity := &dynamodbtypes.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(1)}

	_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:             aws.String(errorTextsTable),
		AttributeDefinitions:  []dynamodbtypes.AttributeDefinition{attribute("pk"), attribute("g")},
		KeySchema:             hash("pk"),
		ProvisionedThroughput: capacity,
		GlobalSecondaryIndexes: []dynamodbtypes.GlobalSecondaryIndex{{
			IndexName: aws.String("by-g"), KeySchema: hash("g"), ProvisionedThroughput: capacity,
			Projection: &dynamodbtypes.Projection{ProjectionType: dynamodbtypes.ProjectionTypeAll},
		}},
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		out, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(errorTextsTable)})

		return err == nil && out.Table.TableStatus == dynamodbtypes.TableStatusActive &&
			out.Table.GlobalSecondaryIndexes[0].IndexStatus == dynamodbtypes.IndexStatusActive
	}, time.Minute, 10*time.Millisecond)
}
