package server

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/aws-v2/client"
)

// These cases run the same requests on both front ends and assert absolute answers, for the lines
// of the adapters that a slip made the same way in both would leave unseen by the differential
// test, which only compares the two with each other.

// bothFronts are the two front ends, each on a fresh engine.
func bothFronts() map[string]func() dfFront {
	return map[string]func() dfFront{
		"aws-v2": func() dfFront { return dfAWS{client.NewClient()} },
		"server": func() dfFront { return dfServer{NewClient()} },
	}
}

func createWritesReadsTable(t *testing.T, f dfFront, name string) {
	t.Helper()

	_, err := f.CreateTable(bg, &dynamodb.CreateTableInput{
		TableName:            aws.String(name),
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		BillingMode:          ddbtypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)
}

func TestBothFrontEndsListTablesPageWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()

			for _, table := range []string{"alpha", "beta", "gamma"} {
				createWritesReadsTable(t, f, table)
			}

			out, err := f.ListTables(bg, &dynamodb.ListTablesInput{Limit: aws.Int32(2)})
			require.NoError(t, err)
			require.Equal(t, []string{"alpha", "beta"}, out.TableNames)
			require.Equal(t, "beta", aws.ToString(out.LastEvaluatedTableName))

			out, err = f.ListTables(bg, &dynamodb.ListTablesInput{ExclusiveStartTableName: aws.String("beta")})
			require.NoError(t, err)
			require.Equal(t, []string{"gamma"}, out.TableNames)
			require.Nil(t, out.LastEvaluatedTableName)

			out, err = f.ListTables(bg, &dynamodb.ListTablesInput{ExclusiveStartTableName: aws.String("alpha"), Limit: aws.Int32(1)})
			require.NoError(t, err)
			require.Equal(t, []string{"beta"}, out.TableNames)
			require.Equal(t, "beta", aws.ToString(out.LastEvaluatedTableName))
		})
	}
}

func TestBothFrontEndsPutItemReturnsTheOldItemWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			createWritesReadsTable(t, f, "things")

			first, err := f.PutItem(bg, &dynamodb.PutItemInput{
				TableName:    aws.String("things"),
				Item:         map[string]ddbtypes.AttributeValue{"id": avS("a"), "note": avS("old")},
				ReturnValues: ddbtypes.ReturnValueAllOld,
			})
			require.NoError(t, err)
			require.Empty(t, first.Attributes, "a new item has no old item")

			second, err := f.PutItem(bg, &dynamodb.PutItemInput{
				TableName:    aws.String("things"),
				Item:         map[string]ddbtypes.AttributeValue{"id": avS("a"), "note": avS("new")},
				ReturnValues: ddbtypes.ReturnValueAllOld,
			})
			require.NoError(t, err)
			require.Equal(t, map[string]ddbtypes.AttributeValue{"id": avS("a"), "note": avS("old")}, second.Attributes)
		})
	}
}

func TestBothFrontEndsRejectLegacyReadParametersWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			createWritesReadsTable(t, f, "things")

			_, err := f.PutItem(bg, &dynamodb.PutItemInput{
				TableName: aws.String("things"), Item: map[string]ddbtypes.AttributeValue{"id": avS("a"), "note": avS("x")},
			})
			require.NoError(t, err)

			table := aws.String("things")
			condition := ddbtypes.Condition{
				ComparisonOperator: ddbtypes.ComparisonOperatorEq,
				AttributeValueList: []ddbtypes.AttributeValue{avS("x")},
			}

			t.Run("GetItem AttributesToGet", func(t *testing.T) {
				_, err := f.GetItem(bg, &dynamodb.GetItemInput{
					TableName: table, Key: map[string]ddbtypes.AttributeValue{"id": avS("a")}, AttributesToGet: []string{"note"},
				})
				requireServerAPIError(t, err, "ValidationException", legacyMessage+"AttributesToGet; use ProjectionExpression")
			})

			t.Run("Scan ConditionalOperator", func(t *testing.T) {
				_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: table, ConditionalOperator: ddbtypes.ConditionalOperatorOr})
				requireServerAPIError(t, err, "ValidationException", legacyMessage+"ConditionalOperator; use FilterExpression")
			})

			t.Run("Scan ScanFilter", func(t *testing.T) {
				_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: table, ScanFilter: map[string]ddbtypes.Condition{"note": condition}})
				requireServerAPIError(t, err, "ValidationException", legacyMessage+"ScanFilter; use FilterExpression")
			})

			t.Run("Scan AttributesToGet", func(t *testing.T) {
				_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: table, AttributesToGet: []string{"note"}})
				requireServerAPIError(t, err, "ValidationException", legacyMessage+"AttributesToGet; use ProjectionExpression")
			})
		})
	}
}

// A Scan walks the keys in ascending order, whatever the front end: dropping ScanIndexForward from
// its request would walk them in reverse.
func TestBothFrontEndsScanWalksTheKeysAscendingWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			createWritesReadsTable(t, f, "things")

			for _, id := range []string{"c", "a", "b"} {
				_, err := f.PutItem(bg, &dynamodb.PutItemInput{
					TableName: aws.String("things"), Item: map[string]ddbtypes.AttributeValue{"id": avS(id)},
				})
				require.NoError(t, err)
			}

			all, err := f.Scan(bg, &dynamodb.ScanInput{TableName: aws.String("things")})
			require.NoError(t, err)
			require.Equal(t, []map[string]ddbtypes.AttributeValue{
				{"id": avS("a")}, {"id": avS("b")}, {"id": avS("c")},
			}, all.Items)

			page, err := f.Scan(bg, &dynamodb.ScanInput{TableName: aws.String("things"), Limit: aws.Int32(2)})
			require.NoError(t, err)
			require.Equal(t, []map[string]ddbtypes.AttributeValue{{"id": avS("a")}, {"id": avS("b")}}, page.Items)
			require.Equal(t, map[string]ddbtypes.AttributeValue{"id": avS("b")}, page.LastEvaluatedKey)

			rest, err := f.Scan(bg, &dynamodb.ScanInput{TableName: aws.String("things"), ExclusiveStartKey: page.LastEvaluatedKey})
			require.NoError(t, err)
			require.Equal(t, []map[string]ddbtypes.AttributeValue{{"id": avS("c")}}, rest.Items)
		})
	}
}
