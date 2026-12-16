package client

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// These tests pin what this client answers for a single-item operation that the engine of
// internal/frontend, which both front ends share (#456), does not decide: the shape of the output
// next to an error and of an empty item. server answers these differently, and users observe both.

func pokemonKey(id string) map[string]dynamodbtypes.AttributeValue {
	return map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: id}}
}

// Every error of a single-item operation comes with a nil output, as the AWS SDK answers (#509).
func TestSingleItemOperationsAnswerAnErrorWithNoOutput(t *testing.T) {
	ctx := context.Background()
	client := NewClient()

	require.NoError(t, ensurePokemonTable(client))

	// the table rejects the item: it has no key
	out, err := client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(tableName),
		Item:      map[string]dynamodbtypes.AttributeValue{"name": &dynamodbtypes.AttributeValueMemberS{Value: "x"}},
	})
	require.Error(t, err)
	require.Nil(t, out, "an error of the table comes with no output")

	// and so does a failed condition
	_, err = client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(tableName), Item: pokemonKey("1"),
	})
	require.NoError(t, err)

	out, err = client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(tableName), Item: pokemonKey("1"),
		ConditionExpression:                 aws.String("attribute_not_exists(id)"),
		ReturnValuesOnConditionCheckFailure: dynamodbtypes.ReturnValuesOnConditionCheckFailureAllOld,
	})
	require.ErrorContains(t, err, "ConditionalCheckFailedException")
	require.Nil(t, out)

	// so does an error found before the table
	out, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("missing"), Item: pokemonKey("1")})
	require.ErrorContains(t, err, "ResourceNotFoundException")
	require.Nil(t, out)

	out, err = client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("x"), Item: pokemonKey("1")})
	require.ErrorContains(t, err, "Invalid table/index name")
	require.Nil(t, out)

	fd := NewClient()
	require.NoError(t, ensurePokemonTable(fd))
	fd.setFailureCondition(FailureConditionInternalServerError)

	out, err = fd.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(tableName), Item: pokemonKey("1")})
	require.Error(t, err)
	require.Nil(t, out, "an emulated failure comes before the table")

	// an expression map sent as {} next to an expression is rejected before the table, with no output
	out, err = client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(tableName), Item: pokemonKey("1"),
		ConditionExpression:      aws.String("attribute_not_exists(id)"),
		ExpressionAttributeNames: map[string]string{},
	})
	require.ErrorContains(t, err, "ExpressionAttributeNames must not be empty")
	require.Nil(t, out, "an empty-map error comes before the table")

	// an invalid ReturnConsumedCapacity is reported by the table, after the request was mapped
	out, err = client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(tableName), Item: pokemonKey("2"),
		ReturnConsumedCapacity: dynamodbtypes.ReturnConsumedCapacity("BOGUS"),
	})
	require.ErrorContains(t, err, "returnConsumedCapacity")
	require.Nil(t, out)

	// the other operations answer every error with a nil output
	delOut, err := client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(tableName), Key: map[string]dynamodbtypes.AttributeValue{"name": &dynamodbtypes.AttributeValueMemberS{Value: "x"}}})
	require.Error(t, err)
	require.Nil(t, delOut)

	updOut, err := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String(tableName), Key: map[string]dynamodbtypes.AttributeValue{"name": &dynamodbtypes.AttributeValueMemberS{Value: "x"}}})
	require.Error(t, err)
	require.Nil(t, updOut)

	getOut, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(tableName), Key: map[string]dynamodbtypes.AttributeValue{"name": &dynamodbtypes.AttributeValueMemberS{Value: "x"}}})
	require.Error(t, err)
	require.Nil(t, getOut)
}

// A request without a table name is rejected as the SDK client rejects it, before the engine
// (#508); server answers a null one with the wire's ValidationException (#417).
func TestSingleItemOperationsRejectAMissingTableName(t *testing.T) {
	ctx := context.Background()
	client := NewClient()

	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{Item: pokemonKey("1")})
	require.ErrorContains(t, err, "missing required field, PutItemInput.TableName")

	_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{Key: pokemonKey("1")})
	require.ErrorContains(t, err, "missing required field, DeleteItemInput.TableName")

	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{Key: pokemonKey("1")})
	require.ErrorContains(t, err, "missing required field, UpdateItemInput.TableName")

	_, err = client.GetItem(ctx, &dynamodb.GetItemInput{Key: pokemonKey("1")})
	require.ErrorContains(t, err, "missing required field, GetItemInput.TableName")
}

// An item that is not there is an empty, non-nil map in the output of GetItem, and a nil one for a
// write that returns nothing. The cause is itemOrEmpty, which GetItem and TransactGetItems map
// their item through: it turns a nil map into an empty one.
func TestItemOutputsKeepAnEmptyMap(t *testing.T) {
	ctx := context.Background()
	client := NewClient()

	require.NoError(t, ensurePokemonTable(client))

	got, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(tableName), Key: pokemonKey("404")})
	require.NoError(t, err)
	require.NotNil(t, got.Item, "a missing item is an empty map")
	require.Empty(t, got.Item)

	put, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(tableName), Item: pokemonKey("1")})
	require.NoError(t, err)
	require.Nil(t, put.Attributes)
}
