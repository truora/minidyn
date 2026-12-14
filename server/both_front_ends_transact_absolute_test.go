package server

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The differential test compares the two front ends with each other, so a slip made the same way in
// both is invisible to it. The cases below run a transaction on both and assert absolute answers: the
// position of the item that fails, and the names and values each kind of item declares.

// requireCanceledReasons checks the codes of the reasons of a canceled transaction, one for each item
// of the request, in the order of the request.
func requireCanceledReasons(t *testing.T, err error, codes ...string) {
	t.Helper()

	var canceled *ddbtypes.TransactionCanceledException

	require.True(t, errors.As(err, &canceled), "%T: %v", err, err)
	require.Len(t, canceled.CancellationReasons, len(codes))

	for i, code := range codes {
		require.Equal(t, code, aws.ToString(canceled.CancellationReasons[i].Code), "the reason of the item %d", i)
	}
}

func TestBothFrontEndsReportTheItemThatFailsAtItsPositionInATransactionWithAbsoluteValues(t *testing.T) {
	// order#2 is pending and order#1 is shipped (seedOrders).
	fails := map[string]ddbtypes.TransactWriteItem{
		"Put": {Put: &ddbtypes.Put{
			TableName: aws.String("orders"), Item: map[string]ddbtypes.AttributeValue{"customer": avS("alice"), "sk": avS("order#1")},
			ConditionExpression: aws.String("attribute_not_exists(customer)"),
		}},
		"Update": {Update: &ddbtypes.Update{
			TableName: aws.String("orders"), Key: orderKey("order#1"), UpdateExpression: aws.String("SET note = :n"),
			ConditionExpression:       aws.String("attribute_not_exists(customer)"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":n": avS("x")},
		}},
		"Delete": {Delete: &ddbtypes.Delete{
			TableName: aws.String("orders"), Key: orderKey("order#1"), ConditionExpression: aws.String("attribute_not_exists(customer)"),
		}},
		"ConditionCheck": {ConditionCheck: &ddbtypes.ConditionCheck{
			TableName: aws.String("orders"), Key: orderKey("order#1"), ConditionExpression: aws.String("attribute_not_exists(customer)"),
		}},
	}
	passes := ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{
		TableName: aws.String("orders"), Key: orderKey("order#2"), ConditionExpression: aws.String("attribute_exists(customer)"),
	}}
	alsoPasses := ddbtypes.TransactWriteItem{ConditionCheck: &ddbtypes.ConditionCheck{
		TableName: aws.String("orders"), Key: orderKey("order#3"), ConditionExpression: aws.String("attribute_exists(customer)"),
	}}

	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			for kind, item := range fails {
				t.Run(kind+" at the second and the third position", func(t *testing.T) {
					f := build()
					seedOrders(t, f)

					_, err := f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{passes, item}})
					requireCanceledReasons(t, err, "None", "ConditionalCheckFailed")

					_, err = f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{passes, alsoPasses, item}})
					requireCanceledReasons(t, err, "None", "None", "ConditionalCheckFailed")
				})
			}
		})
	}
}

func TestBothFrontEndsReadTheNamesAndValuesOfEveryKindOfTransactionItemWithAbsoluteValues(t *testing.T) {
	names := map[string]string{"#s": "status", "#n": "note"}

	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			seedOrders(t, f)

			// Every item reads the names, and the values, it declares: the transaction goes through.
			_, err := f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{
				{ConditionCheck: &ddbtypes.ConditionCheck{
					TableName: aws.String("orders"), Key: orderKey("order#1"), ConditionExpression: aws.String("#s = :shipped"),
					ExpressionAttributeNames:  map[string]string{"#s": "status"},
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":shipped": avS("shipped")},
				}},
				{Update: &ddbtypes.Update{
					TableName: aws.String("orders"), Key: orderKey("order#2"), UpdateExpression: aws.String("SET #n = :v"),
					ConditionExpression:       aws.String("#s = :pending"),
					ExpressionAttributeNames:  names,
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": avS("v"), ":pending": avS("pending")},
				}},
				{Delete: &ddbtypes.Delete{
					TableName: aws.String("orders"), Key: orderKey("order#3"), ConditionExpression: aws.String("#s = :shipped"),
					ExpressionAttributeNames:  map[string]string{"#s": "status"},
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":shipped": avS("shipped")},
				}},
				{Put: &ddbtypes.Put{
					TableName: aws.String("orders"), ConditionExpression: aws.String("attribute_not_exists(#s)"),
					Item:                     map[string]ddbtypes.AttributeValue{"customer": avS("alice"), "sk": avS("order#9"), "note": avS("new")},
					ExpressionAttributeNames: map[string]string{"#s": "status"},
				}},
			}})
			require.NoError(t, err)

			got, err := f.GetItem(bg, &dynamodb.GetItemInput{TableName: aws.String("orders"), Key: orderKey("order#2")})
			require.NoError(t, err)
			require.Equal(t, avS("v"), got.Item["note"], "the Update wrote the value it declared under the name it declared")

			got, err = f.GetItem(bg, &dynamodb.GetItemInput{TableName: aws.String("orders"), Key: orderKey("order#3")})
			require.NoError(t, err)
			require.Empty(t, got.Item, "the Delete removed the item its condition matched")

			got, err = f.GetItem(bg, &dynamodb.GetItemInput{TableName: aws.String("orders"), Key: orderKey("order#9")})
			require.NoError(t, err)
			require.Equal(t, avS("new"), got.Item["note"])

			// A condition that reads a name the item does not declare is rejected, in each kind of item.
			for kind, item := range map[string]ddbtypes.TransactWriteItem{
				"ConditionCheck": {ConditionCheck: &ddbtypes.ConditionCheck{
					TableName: aws.String("orders"), Key: orderKey("order#1"), ConditionExpression: aws.String("#s = :shipped"),
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":shipped": avS("shipped")},
				}},
				"Put": {Put: &ddbtypes.Put{
					TableName: aws.String("orders"), Item: orderKey("order#8"), ConditionExpression: aws.String("attribute_not_exists(#s)"),
				}},
				"Delete": {Delete: &ddbtypes.Delete{
					TableName: aws.String("orders"), Key: orderKey("order#1"), ConditionExpression: aws.String("attribute_exists(#s)"),
				}},
				"Update": {Update: &ddbtypes.Update{
					TableName: aws.String("orders"), Key: orderKey("order#1"), UpdateExpression: aws.String("SET note = :v"),
					ConditionExpression:       aws.String("attribute_exists(#s)"),
					ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": avS("v")},
				}},
			} {
				t.Run(kind, func(t *testing.T) {
					_, err := f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{item}})
					requireServerAPIError(t, err, "ValidationException", "Invalid ConditionExpression: An expression attribute name used in the document path is not defined; attribute name: #s")
				})
			}
		})
	}
}

// A member of TransactItems that sets two operations is rejected: each front end maps every
// operation the member sets, and the engine answers how many there are.
func TestBothFrontEndsRejectATransactionItemWithTwoOperationsWithAbsoluteValues(t *testing.T) {
	for name, build := range bothFronts() {
		t.Run(name, func(t *testing.T) {
			f := build()
			seedOrders(t, f)

			_, err := f.TransactWriteItems(bg, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{{
				Put:    &ddbtypes.Put{TableName: aws.String("orders"), Item: orderItem("order#9", "new")},
				Delete: &ddbtypes.Delete{TableName: aws.String("orders"), Key: orderKey("order#1")},
			}}})
			requireAPIErrorStarting(t, err, "ValidationException", "TransactItems can only contain one of Check, Put, Update or Delete")
		})
	}
}
