package server

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// A ConditionCheck with no ConditionExpression, which a raw request can send, is the error of
// a required member, with or without names and values, as in DynamoDB Local (#449): it comes once
// the item's table and key are fine, and the item's number is the 1-based one in the message.
func TestServerTransactWriteConditionCheckWithoutExpression(t *testing.T) {
	ctx := context.Background()
	text := func(n string) string {
		return "Value null at 'transactItems." + n + ".member.conditionCheck.conditionExpression' failed to satisfy constraint: Member must not be null"
	}

	check := func(mod func(*ConditionCheck)) TransactWriteItem {
		c := &ConditionCheck{TableName: aws.String("pokemons"), Key: idKey("1")}
		mod(c)

		return TransactWriteItem{ConditionCheck: c}
	}

	run := func(items ...TransactWriteItem) error {
		_, err := newServerWithPokemonTable(t).TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: items})

		return err
	}

	alone := check(func(*ConditionCheck) {})
	withNames := check(func(c *ConditionCheck) { c.ExpressionAttributeNames = map[string]string{"#a": "a"} })
	withValues := check(func(c *ConditionCheck) {
		c.ExpressionAttributeValues = map[string]*AttributeValue{":v": {S: aws.String("x")}}
	})
	put := TransactWriteItem{Put: &Put{TableName: aws.String("pokemons"), Item: map[string]*AttributeValue{"id": {S: aws.String("2")}}}}

	require.ErrorContains(t, run(alone), text("1"))
	require.ErrorContains(t, run(withNames), text("1"))
	require.ErrorContains(t, run(withValues), text("1"))
	require.ErrorContains(t, run(put, alone), text("2"))

	// the Put of item 1 was rewound: the item is not there afterwards
	c := newServerWithPokemonTable(t)
	_, err := c.TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: []TransactWriteItem{put, alone}})
	require.ErrorContains(t, err, text("2"))

	got, err := c.GetItem(ctx, &GetItemInput{TableName: aws.String("pokemons"), Key: idKey("2")})
	require.NoError(t, err)
	require.Empty(t, got.Item)

	// the table and the key of the item come first
	missing := check(func(c *ConditionCheck) { c.TableName = aws.String("no-such-table") })
	require.ErrorContains(t, run(missing), "non-existent table")
	require.ErrorContains(t, run(check(func(c *ConditionCheck) { c.Key = nil })), "The number of conditions on the keys is invalid")

	// an expression sent as "" is still its own error
	require.ErrorContains(t, run(check(func(c *ConditionCheck) { c.ConditionExpression = aws.String("") })), "The expression can not be empty")
}

// The text of a registered native matcher is a Go function's, with no 4096-byte limit: a
// TransactWriteItems that uses one over it succeeds (#449).
func TestServerTransactWriteNativeMatcherOverTheSizeLimit(t *testing.T) {
	ctx := context.Background()
	c := NewClient()
	lockTestTable(t, c, "main")

	c.engine.Lock()
	c.engine.SetUseNativeInterpreter(true)
	c.engine.LockedTables()["main"].UseNativeInterpreter = true
	c.engine.Unlock()

	text := strings.Repeat("x", interpreter.ExpressionSizeLimit+1)
	c.engine.Native().AddMatcher("main", interpreter.ExpressionTypeConditional, text, func(_, _ map[string]*types.Item) bool {
		return true
	})

	_, err := c.TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: []TransactWriteItem{{Put: &Put{
		TableName:           aws.String("main"),
		Item:                lockTestItem("1"),
		ConditionExpression: aws.String(text),
	}}}})
	require.NoError(t, err)
}

// The same goes for a native updater: its text is over the limit, and the operands of the SET that
// it parses to are over 400 KB, and neither is checked (#449).
func TestServerTransactWriteNativeUpdaterOverTheSizeLimit(t *testing.T) {
	ctx := context.Background()
	c := NewClient()
	lockTestTable(t, c, "main")

	c.engine.Lock()
	c.engine.SetUseNativeInterpreter(true)
	c.engine.LockedTables()["main"].UseNativeInterpreter = true
	c.engine.Unlock()

	text := "SET a = :v" + strings.Repeat(" ", interpreter.ExpressionSizeLimit)
	c.engine.Native().AddUpdater("main", text, func(_, _ map[string]*types.Item) {})

	_, err := c.TransactWriteItems(ctx, &TransactWriteItemsInput{TransactItems: []TransactWriteItem{{Update: &Update{
		TableName:                 aws.String("main"),
		Key:                       map[string]*AttributeValue{"id": {S: aws.String("1")}},
		UpdateExpression:          aws.String(text),
		ExpressionAttributeValues: map[string]*AttributeValue{":v": {S: aws.String(strings.Repeat("x", 401*1024))}},
	}}}})
	require.NoError(t, err)
}
