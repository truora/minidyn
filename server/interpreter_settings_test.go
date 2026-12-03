package server

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/truora/minidyn/interpreter"
	"github.com/truora/minidyn/types"
)

// #250: the interpreter settings are shared with every table, so a setting changed after
// CreateTable reaches existing tables, and registering native expressions does not race.
// The server has no public interpreter knobs, so these tests drive the Client's fields.

func TestSettingsChangedAfterCreateTableReachTable(t *testing.T) {
	c := NewClient()

	lockTestTable(t, c, "main")

	c.mu.Lock()
	c.langInterpreter.Debug = true
	c.mu.Unlock()

	require.True(t, c.tables["main"].LangInterpreter.Debug)
}

func TestNativeRegistrationAfterCreateTableTakesEffect(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	lockTestTable(t, c, "main")

	c.mu.Lock()
	c.useNativeInterpreter = true
	c.tables["main"].UseNativeInterpreter = true
	c.mu.Unlock()

	c.nativeInterpreter.AddMatcher("main", interpreter.ExpressionTypeConditional, "always_false", func(_, _ map[string]*types.Item) bool {
		return false
	})

	_, err := c.PutItem(ctx, &PutItemInput{
		TableName:           aws.String("main"),
		Item:                lockTestItem("1"),
		ConditionExpression: aws.String("always_false"),
	})
	require.Error(t, err)
}

func TestNativeRegistrationRacesOperations(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	lockTestTable(t, c, "main")

	c.mu.Lock()
	c.tables["main"].UseNativeInterpreter = true
	c.mu.Unlock()

	native := c.nativeInterpreter
	native.AddMatcher("main", interpreter.ExpressionTypeConditional, "ok", func(_, _ map[string]*types.Item) bool { return true })
	native.AddMatcher("main", interpreter.ExpressionTypeFilter, "ok", func(_, _ map[string]*types.Item) bool { return true })
	native.AddMatcher("main", interpreter.ExpressionTypeKey, "id = :id", func(_, _ map[string]*types.Item) bool { return true })
	native.AddUpdater("main", "SET x = :v", func(_, _ map[string]*types.Item) {})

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

			_, err := c.PutItem(ctx, &PutItemInput{
				TableName:           aws.String("main"),
				Item:                lockTestItem(id),
				ConditionExpression: aws.String("ok"),
			})
			assert.NoError(t, err)

			_, err = c.Query(ctx, &QueryInput{
				TableName:                 aws.String("main"),
				KeyConditionExpression:    aws.String("id = :id"),
				FilterExpression:          aws.String("ok"),
				ExpressionAttributeValues: map[string]*AttributeValue{":id": {S: aws.String(id)}},
			})
			assert.NoError(t, err)

			_, err = c.UpdateItem(ctx, &UpdateItemInput{
				TableName:                 aws.String("main"),
				Key:                       map[string]*AttributeValue{"id": {S: aws.String(id)}},
				UpdateExpression:          aws.String("SET x = :v"),
				ExpressionAttributeValues: map[string]*AttributeValue{":v": {S: aws.String("v")}},
			})
			assert.NoError(t, err)
		}
	})

	wg.Wait()
}

func registerNative(c *Client, table string) {
	native := c.nativeInterpreter
	native.AddMatcher(table, interpreter.ExpressionTypeConditional, "always_false", func(_, _ map[string]*types.Item) bool { return false })
	native.AddMatcher(table, interpreter.ExpressionTypeFilter, "f", func(_, _ map[string]*types.Item) bool { return true })
	native.AddMatcher(table, interpreter.ExpressionTypeKey, "k", func(_, _ map[string]*types.Item) bool { return true })
	native.AddUpdater(table, "SET x = :v", func(_, _ map[string]*types.Item) {})
}

func hasNative(c *Client, table string) bool {
	native := c.nativeInterpreter

	return native.HasMatcher(table, "always_false", interpreter.ExpressionTypeConditional) ||
		native.HasMatcher(table, "f", interpreter.ExpressionTypeFilter) ||
		native.HasMatcher(table, "k", interpreter.ExpressionTypeKey) ||
		native.HasUpdater(table, "SET x = :v")
}

// #298: the registrations live as long as the table.
func TestDeleteTableDropsNativeRegistrations(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	lockTestTable(t, c, "gone")
	lockTestTable(t, c, "kept")
	registerNative(c, "gone")
	registerNative(c, "kept")

	_, err := c.DeleteTable(ctx, &DeleteTableInput{TableName: aws.String("gone")})
	require.NoError(t, err)

	require.False(t, hasNative(c, "gone"))
	require.True(t, hasNative(c, "kept"))

	lockTestTable(t, c, "gone")
	c.mu.Lock()
	c.tables["gone"].UseNativeInterpreter = true
	c.mu.Unlock()

	_, err = c.PutItem(ctx, &PutItemInput{
		TableName:           aws.String("gone"),
		Item:                lockTestItem("1"),
		ConditionExpression: aws.String("always_false"),
	})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "ConditionalCheckFailed")
}

func TestFailedDeleteTableKeepsNativeRegistrations(t *testing.T) {
	ctx := context.Background()
	c := NewClient()

	lockTestTable(t, c, "main")
	registerNative(c, "main")

	_, err := c.DeleteTable(ctx, &DeleteTableInput{TableName: aws.String("nope")})
	require.Error(t, err)
	require.True(t, hasNative(c, "main"))
}

// A DeleteTable that fails on the registered table itself keeps its registrations.
func TestFailedDeleteOfRegisteredTableKeepsNativeRegistrations(t *testing.T) {
	ctx := context.Background()

	t.Run("deletion protection", func(t *testing.T) {
		c := NewClient()

		lockTestTable(t, c, "main")
		registerNative(c, "main")

		_, err := c.UpdateTable(ctx, &UpdateTableInput{
			TableName:                 aws.String("main"),
			DeletionProtectionEnabled: aws.Bool(true),
		})
		require.NoError(t, err)

		_, err = c.DeleteTable(ctx, &DeleteTableInput{TableName: aws.String("main")})
		require.Error(t, err)
		require.True(t, hasNative(c, "main"))
	})

	t.Run("emulated table failure", func(t *testing.T) {
		c := NewClient()

		lockTestTable(t, c, "main")
		registerNative(c, "main")
		c.setTableFailureCondition("main", "", emulatingErrors[FailureConditionInternalServerError])

		_, err := c.DeleteTable(ctx, &DeleteTableInput{TableName: aws.String("main")})
		require.Error(t, err)
		require.True(t, hasNative(c, "main"))
	})
}

func TestResetDropsNativeRegistrations(t *testing.T) {
	c := NewClient()

	lockTestTable(t, c, "tba")
	lockTestTable(t, c, "tbb")
	registerNative(c, "tba")
	registerNative(c, "tbb")

	c.Reset()

	require.False(t, hasNative(c, "tba"))
	require.False(t, hasNative(c, "tbb"))
}

func TestClearTableKeepsNativeRegistrations(t *testing.T) {
	c := NewClient()

	lockTestTable(t, c, "main")
	registerNative(c, "main")

	require.NoError(t, c.ClearTable("main"))
	c.ClearAllTables()
	require.True(t, hasNative(c, "main"))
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

// The server has no SetInterpreter, so the test assigns the table's interpreter directly.
func TestCustomInterpreterKeepsSyntaxChecks(t *testing.T) {
	ctx := context.Background()
	c := NewClient()
	fake := &fakeInterpreter{}

	lockTestTable(t, c, "main")

	c.mu.Lock()
	c.tables["main"].NativeInterpreter = fake
	c.tables["main"].UseNativeInterpreter = true
	c.mu.Unlock()

	_, err := c.PutItem(ctx, &PutItemInput{
		TableName:           aws.String("main"),
		Item:                lockTestItem("1"),
		ConditionExpression: aws.String("not valid ("),
	})

	require.ErrorContains(t, err, "ValidationException")
	require.ErrorContains(t, err, "Invalid ConditionExpression: Syntax error")
	require.Equal(t, 0, fake.matches, "the syntax check runs before the custom interpreter")
}
