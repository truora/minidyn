package client

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
	mtypes "github.com/truora/minidyn/types"
)

// requireDynamoDBText checks the code and DynamoDB's text of an answer, ignoring the minidyn detail
// after the last " | " (D4), as the parity normalizer does.
func requireDynamoDBText(t *testing.T, err error, code, text string) {
	t.Helper()

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, code, apiErr.ErrorCode())

	msg := apiErr.ErrorMessage()
	if i := strings.LastIndex(msg, mtypes.DetailSeparator); i >= 0 {
		msg = msg[:i]
	}

	require.Equal(t, text, msg)
}

// The errors that name no table or key in DynamoDB's text say which one after " | " (D4, #192).
func TestErrorDetail(t *testing.T) {
	ctx := context.Background()
	client := pokemonsClient(t)

	_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("pokemons"), Item: keyID("025")})
	if err != nil {
		t.Fatal(err)
	}

	put := func(id string) dynamodbtypes.TransactWriteItem {
		return dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{TableName: aws.String("pokemons"), Item: keyID(id)}}
	}

	get := func(id string) dynamodbtypes.TransactGetItem {
		return dynamodbtypes.TransactGetItem{Get: &dynamodbtypes.Get{TableName: aws.String("pokemons"), Key: keyID(id)}}
	}

	tests := []struct {
		name string
		run  func() error
		code string
		want string
	}{
		{
			"GetItemOfAMissingTable",
			func() error {
				_, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("ghosts"), Key: keyID("1")})

				return err
			},
			"ResourceNotFoundException", "Cannot do operations on a non-existent table | table: ghosts",
		},
		{
			"UpdateTableOfAMissingTable",
			func() error {
				_, err := client.UpdateTable(ctx, &dynamodb.UpdateTableInput{TableName: aws.String("ghosts")})

				return err
			},
			"ResourceNotFoundException", "Cannot do operations on a non-existent table | table: ghosts",
		},
		{
			"CreateTableThatExists",
			func() error {
				_, err := client.CreateTable(ctx, &dynamodb.CreateTableInput{
					TableName:            aws.String("pokemons"),
					KeySchema:            []dynamodbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: dynamodbtypes.KeyTypeHash}},
					AttributeDefinitions: []dynamodbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: dynamodbtypes.ScalarAttributeTypeS}},
					BillingMode:          dynamodbtypes.BillingModePayPerRequest,
				})

				return err
			},
			"ResourceInUseException", "Cannot create preexisting table | table: pokemons",
		},
		{
			"PutWithAFailedCondition",
			func() error {
				_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
					TableName: aws.String("pokemons"), Item: keyID("025"), ConditionExpression: aws.String("attribute_not_exists(id)"),
				})

				return err
			},
			"ConditionalCheckFailedException", "The conditional request failed | table: pokemons; condition: attribute_not_exists(id)",
		},
		{
			"TransactWriteWithTwoOperationsOnOneItem",
			func() error {
				_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
					TransactItems: []dynamodbtypes.TransactWriteItem{put("a"), put("b"), put("a")},
				})

				return err
			},
			"ValidationException", "Transaction request cannot include multiple operations on one item | table: pokemons; key: id=a",
		},
		{
			"TransactGetWithTwoOperationsOnOneItem",
			func() error {
				_, err := client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{
					TransactItems: []dynamodbtypes.TransactGetItem{get("a"), get("a")},
				})

				return err
			},
			"ValidationException", "Transaction request cannot include multiple operations on one item | table: pokemons; key: id=a",
		},
		{
			"BatchWriteWithARequestOfNoOperation",
			func() error {
				_, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: map[string][]dynamodbtypes.WriteRequest{
					"pokemons": {{PutRequest: &dynamodbtypes.PutRequest{Item: keyID("1")}}, {}},
				}})

				return err
			},
			"ValidationException",
			"Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes | table: pokemons; request: 1",
		},
		{
			"BatchGetOverTheLimit",
			func() error {
				keys := make([]map[string]dynamodbtypes.AttributeValue, 101)
				for i := range keys {
					keys[i] = keyID("k" + strconv.Itoa(i))
				}

				_, err := client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
					RequestItems: map[string]dynamodbtypes.KeysAndAttributes{"pokemons": {Keys: keys}},
				})

				return err
			},
			"ValidationException", "Too many items requested for the BatchGetItem call | count: 101; limit: 100",
		},
		{
			"BatchWriteOverTheLimit",
			func() error {
				reqs := make([]dynamodbtypes.WriteRequest, 26)
				for i := range reqs {
					reqs[i] = dynamodbtypes.WriteRequest{PutRequest: &dynamodbtypes.PutRequest{Item: keyID("x")}}
				}

				_, err := client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
					RequestItems: map[string][]dynamodbtypes.WriteRequest{"pokemons": reqs},
				})

				return err
			},
			"ValidationException", "Too many items requested for the BatchWriteItem call | count: 26; limit: 25",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireAPIError(t, tt.run(), tt.code, tt.want)
		})
	}
}

const msgShape = "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes"

// With malformed write requests in several tables, the one named is the first by table name and
// position, whatever order the map is read in.
func TestBatchWriteShapeErrorNamesTheFirstTable(t *testing.T) {
	client := pokemonsClient(t)
	ok := dynamodbtypes.WriteRequest{PutRequest: &dynamodbtypes.PutRequest{Item: keyID("1")}}

	for range 50 {
		_, err := client.BatchWriteItem(context.Background(), &dynamodb.BatchWriteItemInput{
			RequestItems: map[string][]dynamodbtypes.WriteRequest{
				"zebra": {ok, {}},
				"alpha": {ok, ok, {}, {}},
				"mid":   {{}},
			},
		})
		requireAPIError(t, err, "ValidationException", msgShape+" | table: alpha; request: 2")
	}
}
