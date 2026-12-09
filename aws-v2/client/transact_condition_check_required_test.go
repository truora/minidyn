package client

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// A ConditionCheck with no ConditionExpression is the error of a required member, with or without
// names and values, as in DynamoDB Local (#449): it comes once the item's table and key are fine,
// and the item's number is the 1-based one in the message.
func TestTransactWriteConditionCheckWithoutExpression(t *testing.T) {
	ctx := context.Background()
	text := func(n string) string {
		return "Value null at 'transactItems." + n + ".member.conditionCheck.conditionExpression' failed to satisfy constraint: Member must not be null"
	}

	check := func(mod func(*dynamodbtypes.ConditionCheck)) dynamodbtypes.TransactWriteItem {
		c := &dynamodbtypes.ConditionCheck{TableName: aws.String("pokemons"), Key: keyID("1")}
		mod(c)

		return dynamodbtypes.TransactWriteItem{ConditionCheck: c}
	}

	run := func(items ...dynamodbtypes.TransactWriteItem) error {
		_, err := pokemonsClient(t).TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})

		return err
	}

	alone := check(func(*dynamodbtypes.ConditionCheck) {})
	withNames := check(func(c *dynamodbtypes.ConditionCheck) { c.ExpressionAttributeNames = map[string]string{"#a": "a"} })
	withValues := check(func(c *dynamodbtypes.ConditionCheck) {
		c.ExpressionAttributeValues = map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberS{Value: "x"}}
	})
	put := dynamodbtypes.TransactWriteItem{Put: &dynamodbtypes.Put{
		TableName: aws.String("pokemons"), Item: map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "2"}},
	}}

	require.ErrorContains(t, run(alone), text("1"))
	require.ErrorContains(t, run(withNames), text("1"))
	require.ErrorContains(t, run(withValues), text("1"))
	require.ErrorContains(t, run(put, alone), text("2"))

	// the Put of item 1 was rewound: the item is not there afterwards
	c := pokemonsClient(t)
	_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{put, alone}})
	require.ErrorContains(t, err, text("2"))

	got, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("pokemons"), Key: keyID("2")})
	require.NoError(t, err)
	require.Empty(t, got.Item)

	// the table and the key of the item come first
	missing := check(func(c *dynamodbtypes.ConditionCheck) { c.TableName = aws.String("no-such-table") })
	require.ErrorContains(t, run(missing), "non-existent table")
	require.ErrorContains(t, run(check(func(c *dynamodbtypes.ConditionCheck) { c.Key = nil })), "The number of conditions on the keys is invalid")

	// an expression sent as "" is still its own error
	require.ErrorContains(t, run(check(func(c *dynamodbtypes.ConditionCheck) { c.ConditionExpression = aws.String("") })), "The expression can not be empty")
}

// The text of a registered native matcher is a Go function's, with no 4096-byte limit: a
// TransactWriteItems that uses one over it succeeds (#449).
func TestTransactWriteNativeMatcherOverTheSizeLimit(t *testing.T) {
	ctx := context.Background()
	c := pokemonsClient(t)
	c.ActivateNativeInterpreter()

	text := strings.Repeat("x", interpreter.ExpressionSizeLimit+1)
	c.GetNativeInterpreter().AddMatcher("pokemons", interpreter.ExpressionTypeConditional, text, func(_, _ map[string]*types.Item) bool {
		return true
	})

	_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{Put: &dynamodbtypes.Put{
		TableName:           aws.String("pokemons"),
		Item:                map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "9"}},
		ConditionExpression: aws.String(text),
	}}}})
	require.NoError(t, err)
}

// The same goes for a native updater: its text is over the limit, and the operands of the SET that
// it parses to are over 400 KB, and neither is checked (#449).
func TestTransactWriteNativeUpdaterOverTheSizeLimit(t *testing.T) {
	ctx := context.Background()
	c := pokemonsClient(t)
	c.ActivateNativeInterpreter()

	text := "SET a = :v" + strings.Repeat(" ", interpreter.ExpressionSizeLimit)
	c.GetNativeInterpreter().AddUpdater("pokemons", text, func(_, _ map[string]*types.Item) {})

	_, err := c.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []dynamodbtypes.TransactWriteItem{{Update: &dynamodbtypes.Update{
		TableName:        aws.String("pokemons"),
		Key:              map[string]dynamodbtypes.AttributeValue{"id": &dynamodbtypes.AttributeValueMemberS{Value: "9"}},
		UpdateExpression: aws.String(text),
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{
			":v": &dynamodbtypes.AttributeValueMemberS{Value: strings.Repeat("x", 401*1024)},
		},
	}}}})
	require.NoError(t, err)
}
