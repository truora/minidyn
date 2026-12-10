package client

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// #250: the interpreter settings are shared with every table, so a setting changed after
// CreateTable reaches existing tables, and registering native expressions does not race.

func TestActivateDebugReachesExistingAndLaterTables(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	require.NoError(t, AddTable(ctx, c, "before", "id", ""))
	require.False(t, c.engine.LockedTables()["before"].LangInterpreter.Debug)

	c.ActivateDebug()

	require.NoError(t, AddTable(ctx, c, "after", "id", ""))
	require.True(t, c.engine.LockedTables()["before"].LangInterpreter.Debug, "table created before ActivateDebug")
	require.True(t, c.engine.LockedTables()["after"].LangInterpreter.Debug, "table created after ActivateDebug")
}

func TestNativeRegistrationAfterCreateTableTakesEffect(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	require.NoError(t, AddTable(ctx, c, "main", "id", ""))
	c.ActivateNativeInterpreter()

	native := c.GetNativeInterpreter()
	native.AddMatcher("main", interpreter.ExpressionTypeConditional, "always_false", func(_, _ map[string]*types.Item) bool {
		return false
	})
	native.AddUpdater("main", "SET x = :v", func(item, attrs map[string]*types.Item) {
		item["x"] = attrs[":v"]
	})

	_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           aws.String("main"),
		Item:                lockTestItem("1"),
		ConditionExpression: aws.String("always_false"),
	})
	require.Error(t, err)

	_, err = c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("main"), Item: lockTestItem("1")})
	require.NoError(t, err)

	_, err = c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                 aws.String("main"),
		Key:                       lockTestKey("1"),
		UpdateExpression:          aws.String("SET x = :v"),
		ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberS{Value: "native"}},
	})
	require.NoError(t, err)

	out, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("main"), Key: lockTestKey("1")})
	require.NoError(t, err)
	require.Equal(t, &dynamodbtypes.AttributeValueMemberS{Value: "native"}, out.Item["x"])
}

func TestNativeRegistrationRacesOperations(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	require.NoError(t, AddTable(ctx, c, "main", "id", ""))
	c.ActivateNativeInterpreter()

	native := c.GetNativeInterpreter()
	native.AddMatcher("main", interpreter.ExpressionTypeConditional, "ok", func(_, _ map[string]*types.Item) bool { return true })
	native.AddMatcher("main", interpreter.ExpressionTypeFilter, "ok", func(_, _ map[string]*types.Item) bool { return true })
	native.AddMatcher("main", interpreter.ExpressionTypeKey, "id = :id", func(_, _ map[string]*types.Item) bool { return true })
	native.AddUpdater("main", "SET x = :v", func(item, attrs map[string]*types.Item) { item["x"] = attrs[":v"] })

	const rounds = 100

	var wg sync.WaitGroup

	wg.Go(func() {
		for i := range rounds {
			expr := fmt.Sprintf("expr-%d", i)

			native.AddMatcher("main", interpreter.ExpressionTypeFilter, expr, func(_, _ map[string]*types.Item) bool { return true })
			native.AddMatcher("main", interpreter.ExpressionTypeConditional, expr, func(_, _ map[string]*types.Item) bool { return true })
			native.AddMatcher("main", interpreter.ExpressionTypeKey, expr, func(_, _ map[string]*types.Item) bool { return true })
			native.AddUpdater("main", expr, func(_, _ map[string]*types.Item) {})
		}
	})

	wg.Go(func() {
		for i := range rounds {
			id := fmt.Sprintf("p-%d", i)

			_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
				TableName:           aws.String("main"),
				Item:                lockTestItem(id),
				ConditionExpression: aws.String("ok"),
			})
			assert.NoError(t, err)

			_, err = c.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName:                 aws.String("main"),
				Key:                       lockTestKey(id),
				UpdateExpression:          aws.String("SET x = :v"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":v": &dynamodbtypes.AttributeValueMemberS{Value: "u"}},
			})
			assert.NoError(t, err)

			_, err = c.Query(ctx, &dynamodb.QueryInput{
				TableName:                 aws.String("main"),
				KeyConditionExpression:    aws.String("id = :id"),
				FilterExpression:          aws.String("ok"),
				ExpressionAttributeValues: map[string]dynamodbtypes.AttributeValue{":id": &dynamodbtypes.AttributeValueMemberS{Value: id}},
			})
			assert.NoError(t, err)
		}
	})

	wg.Wait()
}

// fakeInterpreter is an Interpreter that is not *interpreter.Native (#297).
type fakeInterpreter struct {
	matches int
	updates int
}

func (f *fakeInterpreter) Match(interpreter.MatchInput) (bool, error) {
	f.matches++

	return false, nil
}

func (f *fakeInterpreter) Update(interpreter.UpdateInput) error {
	f.updates++

	return nil
}

func TestSetInterpreterAcceptsAnyInterpreter(t *testing.T) {
	ctx := context.Background()
	c := NewClient()
	fake := &fakeInterpreter{}

	require.NoError(t, AddTable(ctx, c, "before", "id", ""))

	require.NotPanics(t, func() { c.SetInterpreter(fake) })

	require.NoError(t, AddTable(ctx, c, "after", "id", ""))
	c.ActivateNativeInterpreter()

	for _, name := range []string{"before", "after"} {
		_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
			TableName:           aws.String(name),
			Item:                lockTestItem("1"),
			ConditionExpression: aws.String("attribute_not_exists(id)"),
		})
		require.Error(t, err, "the custom interpreter rejects the condition in %q", name)
	}

	require.Equal(t, 2, fake.matches)
	require.Nil(t, c.GetNativeInterpreter(), "no *Native is in use")
}

func TestCustomInterpreterKeepsSyntaxChecks(t *testing.T) {
	ctx := context.Background()
	c := NewClient()
	fake := &fakeInterpreter{}

	require.NoError(t, AddTable(ctx, c, "main", "id", ""))
	c.SetInterpreter(fake)
	c.ActivateNativeInterpreter()

	_, err := c.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           aws.String("main"),
		Item:                lockTestItem("1"),
		ConditionExpression: aws.String("not valid ("),
	})

	require.ErrorContains(t, err, "ValidationException")
	require.ErrorContains(t, err, "Invalid ConditionExpression: Syntax error")
	require.Equal(t, 0, fake.matches, "the syntax check runs before the custom interpreter")
}

func TestSetInterpreterRejectsNilInterfaces(t *testing.T) {
	c := NewClient()

	require.PanicsWithValue(t, "invalid interpreter type", func() { c.SetInterpreter(nil) })
}

func TestSetInterpreterRejectsTypedNilPointers(t *testing.T) {
	c := NewClient()

	require.PanicsWithValue(t, "invalid interpreter type", func() { c.SetInterpreter((*interpreter.Language)(nil)) })
	require.PanicsWithValue(t, "invalid interpreter type", func() { c.SetInterpreter((*fakeInterpreter)(nil)) })
}

func TestSetInterpreterNativeAgainReturnsIt(t *testing.T) {
	c := NewClient()
	native := interpreter.NewNativeInterpreter()

	c.SetInterpreter(&fakeInterpreter{})
	c.SetInterpreter(native)

	require.Same(t, native, c.GetNativeInterpreter())
}

func registerNative(c *Client, table string) {
	native := c.GetNativeInterpreter()
	native.AddMatcher(table, interpreter.ExpressionTypeConditional, "always_false", func(_, _ map[string]*types.Item) bool { return false })
	native.AddMatcher(table, interpreter.ExpressionTypeFilter, "f", func(_, _ map[string]*types.Item) bool { return true })
	native.AddMatcher(table, interpreter.ExpressionTypeKey, "k", func(_, _ map[string]*types.Item) bool { return true })
	native.AddUpdater(table, "SET x = :v", func(_, _ map[string]*types.Item) {})
}

func hasNative(c *Client, table string) bool {
	native := c.GetNativeInterpreter()

	return native.HasMatcher(table, "always_false", interpreter.ExpressionTypeConditional) ||
		native.HasMatcher(table, "f", interpreter.ExpressionTypeFilter) ||
		native.HasMatcher(table, "k", interpreter.ExpressionTypeKey) ||
		native.HasUpdater(table, "SET x = :v")
}

// #298: the registrations live as long as the table.
func TestDeleteTableDropsNativeRegistrations(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	require.NoError(t, AddTable(ctx, c, "gone", "id", ""))
	require.NoError(t, AddTable(ctx, c, "kept", "id", ""))
	registerNative(c, "gone")
	registerNative(c, "kept")

	_, err := c.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("gone")})
	require.NoError(t, err)

	require.False(t, hasNative(c, "gone"))
	require.True(t, hasNative(c, "kept"))

	require.NoError(t, AddTable(ctx, c, "gone", "id", ""))
	c.ActivateNativeInterpreter()

	// the recreated table does not inherit the old matcher, so the condition is a syntax error
	_, err = c.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           aws.String("gone"),
		Item:                lockTestItem("1"),
		ConditionExpression: aws.String("always_false"),
	})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "ConditionalCheckFailed")
}

// A failed DeleteTable leaves the table and its registrations alone.
func TestFailedDeleteTableKeepsNativeRegistrations(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	require.NoError(t, AddTable(ctx, c, "main", "id", ""))
	registerNative(c, "main")

	_, err := c.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("nope")})
	require.Error(t, err)
	require.True(t, hasNative(c, "main"))
}

// A DeleteTable that fails on the registered table itself keeps its registrations.
func TestFailedDeleteOfRegisteredTableKeepsNativeRegistrations(t *testing.T) {
	ctx := context.Background()

	t.Run("deletion protection", func(t *testing.T) {
		c := NewClient()

		require.NoError(t, AddTable(ctx, c, "main", "id", ""))
		registerNative(c, "main")

		_, err := c.UpdateTable(ctx, &dynamodb.UpdateTableInput{
			TableName:                 aws.String("main"),
			DeletionProtectionEnabled: aws.Bool(true),
		})
		require.NoError(t, err)

		_, err = c.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("main")})
		require.Error(t, err)
		require.True(t, hasNative(c, "main"))
	})

	t.Run("emulated table failure", func(t *testing.T) {
		c := NewClient()

		require.NoError(t, AddTable(ctx, c, "main", "id", ""))
		registerNative(c, "main")
		EmulateFailureForTable(c, "main", FailureConditionInternalServerError)

		_, err := c.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String("main")})
		require.Error(t, err)
		require.True(t, hasNative(c, "main"))
	})
}

// ClearTable keeps the table, so it keeps its registrations.
func TestClearTableKeepsNativeRegistrations(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	require.NoError(t, AddTable(ctx, c, "main", "id", ""))
	registerNative(c, "main")

	require.NoError(t, ClearTable(c, "main"))
	require.True(t, hasNative(c, "main"))
}
