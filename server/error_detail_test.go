package server

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/types"
)

// requireDynamoDBText checks the code and DynamoDB's text of an answer, ignoring the minidyn detail
// after the last " | " (D4), as the parity normalizer does.
func requireDynamoDBText(t *testing.T, err error, code, text string) {
	t.Helper()

	var apiErr smithy.APIError

	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, code, apiErr.ErrorCode())

	msg := apiErr.ErrorMessage()
	if i := strings.LastIndex(msg, types.DetailSeparator); i >= 0 {
		msg = msg[:i]
	}

	require.Equal(t, text, msg)
}

// The errors that name no table or key in DynamoDB's text say which one after " | " (D4, #192).
func TestServerErrorDetail(t *testing.T) {
	ctx := context.Background()
	client := newServerWithPokemonTable(t)

	_, err := client.PutItem(ctx, &PutItemInput{TableName: aws.String("pokemons"), Item: idKey("025")})
	require.NoError(t, err)

	put := func(id string) TransactWriteItem {
		return TransactWriteItem{Put: &Put{TableName: aws.String("pokemons"), Item: idKey(id)}}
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
				_, err := client.GetItem(ctx, &GetItemInput{TableName: aws.String("ghosts"), Key: idKey("1")})

				return err
			},
			"ResourceNotFoundException", "Cannot do operations on a non-existent table | table: ghosts",
		},
		{
			"UpdateTableOfAMissingTable",
			func() error {
				_, err := client.UpdateTable(ctx, &UpdateTableInput{TableName: aws.String("ghosts")})

				return err
			},
			"ResourceNotFoundException", "Cannot do operations on a non-existent table | table: ghosts",
		},
		{
			"CreateTableThatExists",
			func() error {
				_, err := client.CreateTable(ctx, &CreateTableInput{
					TableName:            aws.String("pokemons"),
					KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("id"), KeyType: ddbtypes.KeyTypeHash}},
					AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("id"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
					BillingMode:          ddbtypes.BillingModePayPerRequest,
				})

				return err
			},
			"ResourceInUseException", "Cannot create preexisting table | table: pokemons",
		},
		{
			"PutWithAFailedCondition",
			func() error {
				_, err := client.PutItem(ctx, &PutItemInput{
					TableName: aws.String("pokemons"), Item: idKey("025"), ConditionExpression: aws.String("attribute_not_exists(id)"),
				})

				return err
			},
			"ConditionalCheckFailedException", "The conditional request failed | table: pokemons; condition: attribute_not_exists(id)",
		},
		{
			"TransactWriteWithTwoOperationsOnOneItem",
			func() error {
				_, err := client.TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: []TransactWriteItem{put("a"), put("b"), put("a")}})

				return err
			},
			"ValidationException", "Transaction request cannot include multiple operations on one item | table: pokemons; key: id=a",
		},
		{
			"TransactGetWithTwoOperationsOnOneItem",
			func() error {
				get := func(id string) TransactGetItem {
					return TransactGetItem{Get: &Get{TableName: aws.String("pokemons"), Key: idKey(id)}}
				}

				_, err := client.TransactGetItems(ctx, &TransactGetItemsInput{TransactItems: []TransactGetItem{get("a"), get("a")}})

				return err
			},
			"ValidationException", "Transaction request cannot include multiple operations on one item | table: pokemons; key: id=a",
		},
		{
			"BatchWriteWithARequestOfNoOperation",
			func() error {
				_, err := client.BatchWriteItem(ctx, &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{
					"pokemons": {{PutRequest: &PutRequest{Item: idKey("1")}}, {}},
				}})

				return err
			},
			"ValidationException",
			"Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes | table: pokemons; request: 1",
		},
		{
			"BatchWriteOverTheLimit",
			func() error {
				reqs := make([]WriteRequest, 26)
				for i := range reqs {
					reqs[i] = WriteRequest{PutRequest: &PutRequest{Item: idKey("x")}}
				}

				_, err := client.BatchWriteItem(ctx, &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{"pokemons": reqs}})

				return err
			},
			"ValidationException", "Too many items requested for the BatchWriteItem call | count: 26; limit: 25",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireServerAPIError(t, tt.run(), tt.code, tt.want)
			require.True(t, strings.Contains(tt.want, " | "))
		})
	}
}

const msgShape = "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes"

// With malformed write requests in several tables, the one named is the first by table name and
// position, whatever order the map is read in.
func TestServerBatchWriteShapeErrorNamesTheFirstTable(t *testing.T) {
	client := newServerWithPokemonTable(t)
	ok := WriteRequest{PutRequest: &PutRequest{Item: idKey("1")}}

	for range 50 {
		_, err := client.BatchWriteItem(context.Background(), &BatchWriteItemInput{RequestItems: map[string][]WriteRequest{
			"zebra": {ok, {}},
			"alpha": {ok, ok, {}, {}},
			"mid":   {{}},
		}})
		requireServerAPIError(t, err, "ValidationException", msgShape+" | table: alpha; request: 2")
	}
}
