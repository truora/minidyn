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
