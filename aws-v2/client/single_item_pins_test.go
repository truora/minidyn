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

// PutItem answers an error that the table found with a non-nil, empty output; an error found before
// the table, and the errors of the other operations, come with a nil output.
func TestPutItemAnswersATableErrorWithAnEmptyOutput(t *testing.T) {
	ctx := context.Background()
	client := NewClient()

	require.NoError(t, ensurePokemonTable(client))

	// the table rejects the item: it has no key
	out, err := client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(tableName),
		Item:      map[string]dynamodbtypes.AttributeValue{"name": &dynamodbtypes.AttributeValueMemberS{Value: "x"}},
	})
	require.Error(t, err)
	require.NotNil(t, out, "an error of the table comes with an output")
	require.Empty(t, out.Attributes)
	require.Nil(t, out.ConsumedCapacity)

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
	require.NotNil(t, out)

	// an error found before the table has no output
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

	// an invalid ReturnConsumedCapacity is reported by the table, after the request was mapped: the
	// output is the empty one of an error of the table
	out, err = client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(tableName), Item: pokemonKey("2"),
		ReturnConsumedCapacity: dynamodbtypes.ReturnConsumedCapacity("BOGUS"),
	})
	require.ErrorContains(t, err, "returnConsumedCapacity")
	require.NotNil(t, out, "an invalid ReturnConsumedCapacity is found after the request is loaded")
	require.Empty(t, out.Attributes)
	require.Nil(t, out.ConsumedCapacity)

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

// A request without a table name is read as one with an empty name, as the engine of server reads a
// null one differently (#417): both are ValidationExceptions, with another text.
func TestSingleItemOperationsReadAMissingTableNameAsEmpty(t *testing.T) {
	ctx := context.Background()
	client := NewClient()

	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{Item: pokemonKey("1")})
	require.ErrorContains(t, err, "Invalid table/index name")

	_, err = client.DeleteItem(ctx, &dynamodb.DeleteItemInput{Key: pokemonKey("1")})
	require.ErrorContains(t, err, "Invalid table/index name")

	_, err = client.UpdateItem(ctx, &dynamodb.UpdateItemInput{Key: pokemonKey("1")})
	require.ErrorContains(t, err, "Invalid table/index name")

	_, err = client.GetItem(ctx, &dynamodb.GetItemInput{Key: pokemonKey("1")})
	require.ErrorContains(t, err, "Invalid table/index name")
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
