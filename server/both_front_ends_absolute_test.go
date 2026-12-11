package server

import (
	"fmt"
	"slices"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The differential test compares the two front ends with each other, so a slip made the same way in
// both is invisible to it. These cases run the same requests on both and assert absolute answers:
// the texts and the numbers are written out, as DynamoDB Local says them, and are not read from
// either front end.

const (
	gsiConsistentReadText = "Consistent reads are not supported on global secondary indexes | index: by-status"
	scanLimitText         = "Limit must be greater than or equal to 1 | limit: 0"
	selectText            = "Select must be ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES, COUNT, or SPECIFIC_ATTRIBUTES"
	segmentAloneText      = "If segment is specified, total segment must also be specified | segment: 0"
	totalAloneText        = "If total segments is specified, a particular segment must also be specified for this request | total segments: 2"
	segmentRangeText      = "1 validation error detected: Value '2' at 'segment' failed to satisfy constraint: Member must have value less than or equal to 1"
	totalSegmentsText     = "1 validation error detected: Value '1000001' at 'totalSegments' failed to satisfy constraint: Member must have value less than or equal to 1000000"
)

// bogusModeText is the answer to a ReturnValuesOnConditionCheckFailure outside ALL_OLD and NONE on
// the item of a transaction: its position is the 1-based index of the item, and its kind.
func bogusModeText(kind string) string {
	return "1 validation error detected: Value 'BOGUS' at 'transactItems.1.member." + kind +
		".returnValuesOnConditionCheckFailure' failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, NONE]"
}

// seedOrders creates the table orders, with a global secondary index by-status, and four items of
// alice: two shipped and two pending.
func seedOrders(t *testing.T, f dfFront) {
	t.Helper()

	_, err := f.CreateTable(bg, &dynamodb.CreateTableInput{
		TableName: aws.String("orders"),
		KeySchema: []ddbtypes.KeySchemaElement{
			{AttributeName: aws.String("customer"), KeyType: ddbtypes.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: ddbtypes.KeyTypeRange},
		},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{
			{AttributeName: aws.String("customer"), AttributeType: ddbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: ddbtypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("status"), AttributeType: ddbtypes.ScalarAttributeTypeS},
		},
		BillingMode: ddbtypes.BillingModePayPerRequest,
		GlobalSecondaryIndexes: []ddbtypes.GlobalSecondaryIndex{{
			IndexName:  aws.String("by-status"),
			KeySchema:  []ddbtypes.KeySchemaElement{{AttributeName: aws.String("status"), KeyType: ddbtypes.KeyTypeHash}},
			Projection: &ddbtypes.Projection{ProjectionType: ddbtypes.ProjectionTypeAll},
		}},
	})
	require.NoError(t, err)

	for i, status := range []string{"shipped", "pending", "shipped", "pending"} {
		_, err = f.PutItem(bg, &dynamodb.PutItemInput{
			TableName: aws.String("orders"),
			Item: map[string]ddbtypes.AttributeValue{
				"customer": avS("alice"), "sk": avS(fmt.Sprintf("order#%d", i+1)), "status": avS(status),
			},
		})
		require.NoError(t, err)
	}
}

func TestBothFrontEndsAnswerTheSameOnASearchWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			seedOrders(t, f)

			t.Run("a Scan of a global secondary index with ConsistentRead", func(t *testing.T) {
				_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: aws.String("orders"), IndexName: aws.String("by-status"), ConsistentRead: aws.Bool(true)})
				requireServerAPIError(t, err, "ValidationException", gsiConsistentReadText)

				_, err = f.Scan(bg, &dynamodb.ScanInput{TableName: aws.String("orders"), IndexName: aws.String("by-status"), ConsistentRead: aws.Bool(false)})
				require.NoError(t, err)

				_, err = f.Scan(bg, &dynamodb.ScanInput{TableName: aws.String("orders"), ConsistentRead: aws.Bool(true)})
				require.NoError(t, err)
			})

			t.Run("a Scan with Limit 0", func(t *testing.T) {
				_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: aws.String("orders"), Limit: aws.Int32(0)})
				requireServerAPIError(t, err, "ValidationException", scanLimitText)
			})

			t.Run("a Scan with an invalid Select", func(t *testing.T) {
				_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: aws.String("orders"), Select: "BOGUS"})
				requireServerAPIError(t, err, "ValidationException", selectText)
			})

			t.Run("two segments hold the whole table between them", func(t *testing.T) {
				var all []string

				for segment := range int32(2) {
					out, err := f.Scan(bg, &dynamodb.ScanInput{
						TableName: aws.String("orders"), Segment: aws.Int32(segment), TotalSegments: aws.Int32(2),
					})
					require.NoError(t, err)

					for _, item := range out.Items {
						all = append(all, item["sk"].(*ddbtypes.AttributeValueMemberS).Value)
					}
				}

				slices.Sort(all)
				require.Equal(t, []string{"order#1", "order#2", "order#3", "order#4"}, all, "each item is in exactly one segment")
			})

			t.Run("an invalid Segment or TotalSegments", func(t *testing.T) {
				for _, tt := range []struct {
					name           string
					segment, total *int32
					want           string
				}{
					{"segment alone", aws.Int32(0), nil, segmentAloneText},
					{"total alone", nil, aws.Int32(2), totalAloneText},
					{"out of range", aws.Int32(2), aws.Int32(2), segmentRangeText},
					{"too many", aws.Int32(0), aws.Int32(1000001), totalSegmentsText},
				} {
					t.Run(tt.name, func(t *testing.T) {
						_, err := f.Scan(bg, &dynamodb.ScanInput{TableName: aws.String("orders"), Segment: tt.segment, TotalSegments: tt.total})
						requireServerAPIError(t, err, "ValidationException", tt.want)
					})
				}
			})

			t.Run("Count and ScannedCount of a filter", func(t *testing.T) {
				names := map[string]string{"#s": "status"}

				query, err := f.Query(bg, &dynamodb.QueryInput{
					TableName:                aws.String("orders"),
					KeyConditionExpression:   aws.String("customer = :c"),
					FilterExpression:         aws.String("#s = :s"),
					ExpressionAttributeNames: names,
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
						":c": avS("alice"), ":s": avS("shipped"),
					},
				})
				require.NoError(t, err)
				require.Equal(t, []int32{2, 4}, []int32{query.Count, query.ScannedCount})
				require.Len(t, query.Items, 2)

				scan, err := f.Scan(bg, &dynamodb.ScanInput{
					TableName:                 aws.String("orders"),
					FilterExpression:          aws.String("#s = :s"),
					ExpressionAttributeNames:  names,
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":s": avS("shipped")},
				})
				require.NoError(t, err)
				require.Equal(t, []int32{2, 4}, []int32{scan.Count, scan.ScannedCount})
				require.Len(t, scan.Items, 2)
			})
		})
	}
}

func TestBothFrontEndsAnswerTheSameOnABatchGetWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			seedOrders(t, f)

			_, err := f.BatchGetItem(bg, &dynamodb.BatchGetItemInput{RequestItems: map[string]ddbtypes.KeysAndAttributes{
				"orders": {
					Keys:            []map[string]ddbtypes.AttributeValue{{"customer": avS("alice"), "sk": avS("order#1")}},
					AttributesToGet: []string{"status"},
				},
			}})
			requireServerAPIError(t, err, "ValidationException", legacyMessage+"AttributesToGet; use ProjectionExpression")
		})
	}
}

// requireFailedConditionItem runs a one-item transaction whose condition fails, and checks that the one
// cancellation reason carries the item that was stored (want), or none when want is nil.
func requireFailedConditionItem(t *testing.T, f dfFront, item ddbtypes.TransactWriteItem, want map[string]ddbtypes.AttributeValue, label string) {
	t.Helper()

	_, err := f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{item}})

	var canceled *ddbtypes.TransactionCanceledException

	require.ErrorAs(t, err, &canceled, label)
	require.Len(t, canceled.CancellationReasons, 1, label)
	require.Equal(t, "ConditionalCheckFailed", aws.ToString(canceled.CancellationReasons[0].Code), label)

	if want == nil {
		require.Empty(t, canceled.CancellationReasons[0].Item, label)

		return
	}

	require.Equal(t, want, canceled.CancellationReasons[0].Item, label)
}

func TestBothFrontEndsAnswerTheSameOnATransactionWithAbsoluteValues(t *testing.T) {
	stored := map[string]ddbtypes.AttributeValue{"id": avS("001"), "name": avS("Bulbasaur")}
	key := map[string]ddbtypes.AttributeValue{"id": avS("001")}
	failing := aws.String("attribute_not_exists(id)")

	update := func(mode ddbtypes.ReturnValuesOnConditionCheckFailure) ddbtypes.TransactWriteItem {
		return ddbtypes.TransactWriteItem{Update: &ddbtypes.Update{
			TableName: aws.String("pokemons"), Key: key, ConditionExpression: failing, ReturnValuesOnConditionCheckFailure: mode,
			UpdateExpression:          aws.String("SET #n = :v"),
			ExpressionAttributeNames:  map[string]string{"#n": "name"},
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": avS("x")},
		}}
	}
	remove := func(mode ddbtypes.ReturnValuesOnConditionCheckFailure) ddbtypes.TransactWriteItem {
		return ddbtypes.TransactWriteItem{Delete: &ddbtypes.Delete{
			TableName: aws.String("pokemons"), Key: key, ConditionExpression: failing, ReturnValuesOnConditionCheckFailure: mode,
		}}
	}
	check := func(mode ddbtypes.ReturnValuesOnConditionCheckFailure) ddbtypes.TransactWriteItem {
		return ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{
			TableName: aws.String("pokemons"), Key: key, ConditionExpression: failing, ReturnValuesOnConditionCheckFailure: mode,
		}}
	}

	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()

			createWritesReadsTable(t, f, "pokemons")

			_, err := f.PutItem(bg, &dynamodb.PutItemInput{TableName: aws.String("pokemons"), Item: stored})
			require.NoError(t, err)

			t.Run("a ReturnValuesOnConditionCheckFailure outside ALL_OLD and NONE is rejected", func(t *testing.T) {
				for kind, item := range map[string]ddbtypes.TransactWriteItem{"update": update("BOGUS"), "delete": remove("BOGUS")} {
					_, err := f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{item}})
					requireServerAPIError(t, err, "ValidationException", bogusModeText(kind))
				}
			})

			t.Run("a failed condition returns the item only with ALL_OLD", func(t *testing.T) {
				items := map[string]func(ddbtypes.ReturnValuesOnConditionCheckFailure) ddbtypes.TransactWriteItem{
					"Update": update, "Delete": remove, "ConditionCheck": check,
				}

				for kind, makeItem := range items {
					for mode, want := range map[ddbtypes.ReturnValuesOnConditionCheckFailure]map[string]ddbtypes.AttributeValue{
						ddbtypes.ReturnValuesOnConditionCheckFailureAllOld: stored,
						ddbtypes.ReturnValuesOnConditionCheckFailureNone:   nil,
						"": nil,
					} {
						requireFailedConditionItem(t, f, makeItem(mode), want, fmt.Sprintf("%s %q", kind, mode))
					}
				}
			})
		})
	}
}
