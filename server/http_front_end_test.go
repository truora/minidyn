package server

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/types"
)

// A projection whose names do not line up with the raw ones is left as it was mapped.
func TestApplyProjectionLeavesAMismatchedProjectionAlone(t *testing.T) {
	name := "a"
	projection := &types.Projection{NonKeyAttributes: []*string{&name}}

	applyProjection(projection, &rawProjection{NonKeyAttributes: []*string{nil, nil}})
	require.Equal(t, []*string{&name}, projection.NonKeyAttributes)

	applyProjection(projection, nil)
	applyProjection(nil, &rawProjection{})
	require.Equal(t, []*string{&name}, projection.NonKeyAttributes)
}

// The handler answers the table and item calls of the SDK over HTTP, from the client it was built
// with. The tests of the two front ends answer the same calls in process, so this is the one that
// stands for the HTTP path of tables and single items.
func TestTheHandlerServesTablesAndItemsOverHTTP(t *testing.T) {
	ctx := context.Background()

	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)

	created, err := cli.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("httptable"),
		BillingMode:          ddbtypes.BillingModePayPerRequest,
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
	})
	require.NoError(t, err)
	require.Equal(t, "httptable", aws.ToString(created.TableDescription.TableName))
	require.Equal(t, ddbtypes.TableStatusActive, created.TableDescription.TableStatus)

	listed, err := cli.ListTables(ctx, &dynamodb.ListTablesInput{})
	require.NoError(t, err)
	require.Equal(t, []string{"httptable"}, listed.TableNames)

	key := map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "a"}}

	_, err = cli.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String("httptable"),
		Item:      map[string]ddbtypes.AttributeValue{"pk": key["pk"], "n": &ddbtypes.AttributeValueMemberN{Value: "1"}},
	})
	require.NoError(t, err)

	updated, err := cli.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String("httptable"), Key: key, UpdateExpression: aws.String("SET n = n + :one"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":one": &ddbtypes.AttributeValueMemberN{Value: "1"}},
		ReturnValues:              ddbtypes.ReturnValueAllNew,
	})
	require.NoError(t, err)
	require.Equal(t, map[string]ddbtypes.AttributeValue{
		"pk": &ddbtypes.AttributeValueMemberS{Value: "a"}, "n": &ddbtypes.AttributeValueMemberN{Value: "2"},
	}, updated.Attributes)

	// a failed condition is a ConditionalCheckFailedException with its message and the item
	_, err = cli.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String("httptable"), Item: key, ConditionExpression: aws.String("attribute_not_exists(pk)"),
		ReturnValuesOnConditionCheckFailure: ddbtypes.ReturnValuesOnConditionCheckFailureAllOld,
	})

	var failed *ddbtypes.ConditionalCheckFailedException

	require.ErrorAs(t, err, &failed)
	require.Equal(t, "The conditional request failed | table: httptable; condition: attribute_not_exists(pk)", aws.ToString(failed.Message))
	require.Equal(t, updated.Attributes, failed.Item)

	got, err := cli.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("httptable"), Key: key})
	require.NoError(t, err)
	require.Equal(t, updated.Attributes, got.Item)

	deleted, err := cli.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String("httptable"), Key: key, ReturnValues: ddbtypes.ReturnValueAllOld,
	})
	require.NoError(t, err)
	require.Equal(t, updated.Attributes, deleted.Attributes)

	_, err = cli.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("httptable")})
	require.NoError(t, err)

	_, err = cli.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String("httptable")})
	require.Error(t, err)
}

// A cancelled transaction is a TransactionCanceledException over HTTP, with the reason of each
// item: its code, its message and, for an item that asked for it, the item that failed the
// condition. The tests of the two front ends read the reasons from the error in process, so this is
// the one that stands for the wire shape of a cancellation.
func TestTheHandlerAnswersACancelledTransactionOverHTTP(t *testing.T) {
	ctx := context.Background()

	ts := httptest.NewServer(NewServer())
	defer ts.Close()

	cli := newTestDynamoClient(t, ts.URL)

	_, err := cli.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:            aws.String("httptx"),
		BillingMode:          ddbtypes.BillingModePayPerRequest,
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
	})
	require.NoError(t, err)

	stored := map[string]ddbtypes.AttributeValue{
		"pk": &ddbtypes.AttributeValueMemberS{Value: "a"}, "n": &ddbtypes.AttributeValueMemberN{Value: "1"},
	}

	_, err = cli.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("httptx"), Item: stored})
	require.NoError(t, err)

	_, err = cli.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddbtypes.TransactWriteItem{
		{Put: &ddbtypes.Put{
			TableName: aws.String("httptx"), Item: map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "b"}},
		}},
		{Put: &ddbtypes.Put{
			TableName: aws.String("httptx"), Item: map[string]ddbtypes.AttributeValue{"pk": stored["pk"]},
			ConditionExpression:                 aws.String("attribute_not_exists(pk)"),
			ReturnValuesOnConditionCheckFailure: ddbtypes.ReturnValuesOnConditionCheckFailureAllOld,
		}},
	}})

	var canceled *ddbtypes.TransactionCanceledException

	require.ErrorAs(t, err, &canceled)
	require.Equal(t, "Transaction cancelled, please refer cancellation reasons for specific reasons [None, ConditionalCheckFailed]", aws.ToString(canceled.Message))
	require.Len(t, canceled.CancellationReasons, 2)
	require.Equal(t, "None", aws.ToString(canceled.CancellationReasons[0].Code))
	require.Empty(t, canceled.CancellationReasons[0].Item)
	require.Equal(t, "ConditionalCheckFailed", aws.ToString(canceled.CancellationReasons[1].Code))
	require.Equal(t, "The conditional request failed", aws.ToString(canceled.CancellationReasons[1].Message))
	require.Equal(t, stored, canceled.CancellationReasons[1].Item)

	got, err := cli.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String("httptx"), Key: map[string]ddbtypes.AttributeValue{"pk": &ddbtypes.AttributeValueMemberS{Value: "b"}},
	})
	require.NoError(t, err)
	require.Empty(t, got.Item, "the transaction was rolled back")

	// A TransactGetItems key of the wrong name cancels the transaction with no reasons: the
	// response leaves CancellationReasons out, as DynamoDB does (#181, #367).
	_, err = cli.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: []ddbtypes.TransactGetItem{{Get: &ddbtypes.Get{
		TableName: aws.String("httptx"), Key: map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: "a"}},
	}}}})
	require.ErrorAs(t, err, &canceled)
	require.Contains(t, aws.ToString(canceled.Message), "One of the required keys was not given a value")
	require.Nil(t, canceled.CancellationReasons)
}
